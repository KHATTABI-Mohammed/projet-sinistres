"""Simule une « journée » d'activité de l'assureur : des INSERT, UPDATE et DELETE réalistes.

Chaque exécution = un jour de vie de l'entreprise. C'est ce qui produira les changements
que le CDC captera à l'étape 3.

    python simulateur/simuler_activite.py                 # une journée
    python simulateur/simuler_activite.py --invalides 3   # + 3 lignes volontairement fausses (étape 4)
"""
import argparse
import random
from datetime import date

from faker import Faker

from db import VILLE_PAR_AGENCE, connexion

fake = Faker("fr_FR")
AUJOURD_HUI = date.today()

# Volumes d'une journée (tableau du guide)
N_NOUVEAUX_CLIENTS = 20
N_NOUVEAUX_SINISTRES = 100
N_AVANCEMENTS = 80
N_DEMENAGEMENTS = 5
N_RESILIATIONS = 10
N_ERREURS_SAISIE = 2


def nouveaux_clients(cur, n):
    for _ in range(n):
        agence = random.choice(list(VILLE_PAR_AGENCE))
        cur.execute(
            "INSERT INTO dbo.client (nom, email, ville, agence_id) VALUES (?, ?, ?, ?)",
            fake.name(), fake.email(), VILLE_PAR_AGENCE[agence], agence)
    # chaque nouveau client prend un contrat tout de suite (sinon il n'aurait jamais de sinistre)
    cur.execute("SELECT TOP (?) client_id FROM dbo.client ORDER BY client_id DESC", n)
    for (cid,) in cur.fetchall():
        cur.execute(
            "INSERT INTO dbo.contrat (client_id, type_contrat, prime_annuelle, date_debut, statut) "
            "VALUES (?, ?, ?, ?, 'ACTIF')",
            cid, random.choice(["AUTO", "HABITATION", "SANTE"]),
            round(random.uniform(250, 1300), 2), AUJOURD_HUI)


def nouveaux_sinistres(cur, n):
    cur.execute("SELECT contrat_id FROM dbo.contrat WHERE statut = 'ACTIF'")
    contrats = [r[0] for r in cur.fetchall()]
    for _ in range(n):
        survenance = AUJOURD_HUI.fromordinal(AUJOURD_HUI.toordinal() - random.randint(0, 5))
        cur.execute(
            "INSERT INTO dbo.sinistre (contrat_id, date_survenance, date_declaration, statut, montant_estime) "
            "VALUES (?, ?, ?, 'DECLARE', ?)",
            random.choice(contrats), survenance, AUJOURD_HUI, round(random.uniform(200, 15000), 2))


def faire_avancer_sinistres(cur, n):
    """DECLARE -> EXPERTISE (60 %), puis EXPERTISE -> REGLE ou REFUSE (40 %)."""
    n_exp = int(n * 0.6)
    cur.execute("SELECT TOP (?) sinistre_id, date_declaration FROM dbo.sinistre "
                "WHERE statut = 'DECLARE' ORDER BY NEWID()", n_exp)
    for sid, decl in cur.fetchall():
        cur.execute(
            "UPDATE dbo.sinistre SET statut = 'EXPERTISE', date_expertise = ?, updated_at = SYSUTCDATETIME() "
            "WHERE sinistre_id = ?", max(AUJOURD_HUI, decl), sid)

    cur.execute("SELECT TOP (?) sinistre_id, date_expertise, montant_estime FROM dbo.sinistre "
                "WHERE statut = 'EXPERTISE' ORDER BY NEWID()", n - n_exp)
    for sid, expertise, montant in cur.fetchall():
        quand = max(AUJOURD_HUI, expertise)
        if random.random() < 0.85:                 # réglé : on enregistre aussi le paiement
            cur.execute(
                "UPDATE dbo.sinistre SET statut = 'REGLE', date_reglement = ?, updated_at = SYSUTCDATETIME() "
                "WHERE sinistre_id = ?", quand, sid)
            cur.execute(
                "INSERT INTO dbo.paiement (sinistre_id, date_paiement, montant) VALUES (?, ?, ?)",
                sid, quand, round(float(montant) * random.uniform(0.8, 1.0), 2))
        else:
            cur.execute(
                "UPDATE dbo.sinistre SET statut = 'REFUSE', updated_at = SYSUTCDATETIME() "
                "WHERE sinistre_id = ?", sid)


def demenagements(cur, conn, n):
    """Des clients changent de ville et d'agence : cela nourrira le SCD2 de dim_client."""
    cur.execute("SELECT TOP (?) client_id, agence_id FROM dbo.client ORDER BY NEWID()", n)
    clients = cur.fetchall()

    def deplacer(cid, ancienne_agence):
        nouvelle = random.choice([a for a in VILLE_PAR_AGENCE if a != ancienne_agence])
        cur.execute(
            "UPDATE dbo.client SET ville = ?, agence_id = ?, updated_at = SYSUTCDATETIME() WHERE client_id = ?",
            VILLE_PAR_AGENCE[nouvelle], nouvelle, cid)
        return nouvelle

    for cid, agence in clients:
        deplacer(cid, agence)

    # Cas difficile : un client qui déménage DEUX fois dans la même journée (deux transactions distinctes,
    # donc deux lignes dans le CDC : la déduplication de l'étape 4 devra garder la dernière).
    conn.commit()
    cid, agence = clients[0]
    agence = deplacer(cid, agence)
    conn.commit()                       # un commit entre les deux : deux LSN distincts dans le CDC
    deplacer(cid, agence)
    return cid


def resiliations(cur, n):
    cur.execute("SELECT TOP (?) contrat_id FROM dbo.contrat WHERE statut = 'ACTIF' ORDER BY NEWID()", n)
    for (cid,) in cur.fetchall():
        cur.execute("UPDATE dbo.contrat SET statut = 'RESILIE', updated_at = SYSUTCDATETIME() "
                    "WHERE contrat_id = ?", cid)


def erreurs_de_saisie(cur, conn, n):
    """DELETE de sinistres saisis par erreur (seulement ceux sans paiement : sinon la clé étrangère refuse)."""
    cur.execute("SELECT TOP (?) sinistre_id FROM dbo.sinistre "
                "WHERE statut = 'DECLARE' ORDER BY NEWID()", n)
    for (sid,) in cur.fetchall():
        cur.execute("DELETE FROM dbo.sinistre WHERE sinistre_id = ?", sid)

    # Cas difficile : un sinistre créé puis supprimé dans la même journée (un INSERT et un DELETE dans le CDC,
    # alors que l'état final ne le contient pas).
    cur.execute("SELECT TOP 1 contrat_id FROM dbo.contrat WHERE statut = 'ACTIF' ORDER BY NEWID()")
    contrat = cur.fetchone()[0]
    cur.execute("INSERT INTO dbo.sinistre (contrat_id, date_survenance, date_declaration, statut, montant_estime) "
                "OUTPUT INSERTED.sinistre_id VALUES (?, ?, ?, 'DECLARE', 500)", contrat, AUJOURD_HUI, AUJOURD_HUI)
    sid = cur.fetchone()[0]
    conn.commit()
    cur.execute("DELETE FROM dbo.sinistre WHERE sinistre_id = ?", sid)


def lignes_invalides(cur, n):
    """Lignes volontairement fausses pour tester la quarantaine de l'étape 4."""
    cur.execute("SELECT TOP 1 contrat_id FROM dbo.contrat WHERE statut = 'ACTIF' ORDER BY NEWID()")
    contrat = cur.fetchone()[0]
    for i in range(n):
        if i % 2 == 0:       # montant négatif
            cur.execute("INSERT INTO dbo.sinistre (contrat_id, date_survenance, date_declaration, statut, montant_estime) "
                        "VALUES (?, ?, ?, 'DECLARE', -100)", contrat, AUJOURD_HUI, AUJOURD_HUI)
        else:                # déclaré avant d'être survenu
            cur.execute("INSERT INTO dbo.sinistre (contrat_id, date_survenance, date_declaration, statut, montant_estime) "
                        "VALUES (?, ?, ?, 'DECLARE', 300)", contrat, AUJOURD_HUI, date(AUJOURD_HUI.year - 1, 1, 1))


def compter(cur):
    return {t: cur.execute(f"SELECT COUNT(*) FROM dbo.{t}").fetchval()
            for t in ("client", "contrat", "sinistre", "paiement")}


def main(invalides: int):
    conn = connexion()
    cur = conn.cursor()
    avant = compter(cur)

    # Une transaction par type de changement : plusieurs lignes distinctes apparaîtront dans le CDC
    nouveaux_clients(cur, N_NOUVEAUX_CLIENTS);              conn.commit()
    nouveaux_sinistres(cur, N_NOUVEAUX_SINISTRES);          conn.commit()
    faire_avancer_sinistres(cur, N_AVANCEMENTS);            conn.commit()
    double = demenagements(cur, conn, N_DEMENAGEMENTS);     conn.commit()
    resiliations(cur, N_RESILIATIONS);                      conn.commit()
    erreurs_de_saisie(cur, conn, N_ERREURS_SAISIE);         conn.commit()
    if invalides:
        lignes_invalides(cur, invalides);                   conn.commit()

    apres = compter(cur)
    print("Journée simulée. Variation des comptages :")
    for t in avant:
        print(f"  {t:9s} {avant[t]:>6} -> {apres[t]:>6}  ({apres[t] - avant[t]:+d})")
    print(f"Client {double} : déménagé deux fois dans la journée (cas difficile)")
    conn.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--invalides", type=int, default=0, help="nombre de lignes volontairement fausses")
    main(p.parse_args().invalides)
