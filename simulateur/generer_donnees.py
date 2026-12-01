"""Charge initiale : 5 000 clients, 8 000 contrats, 20 000 sinistres (+ leurs paiements).

À lancer UNE seule fois. Les données sont fictives (Faker, locale fr_FR).

    python simulateur/generer_donnees.py            # charge initiale
    python simulateur/generer_donnees.py --force    # ajoute quand même si la base est déjà remplie
"""
import argparse
import random
from datetime import date, timedelta

from faker import Faker

from db import VILLE_PAR_AGENCE, connexion

N_CLIENTS, N_CONTRATS, N_SINISTRES = 5000, 8000, 20000
AUJOURDHUI = date.today()

# Répartition réaliste des statuts d'un sinistre
STATUTS = ["DECLARE", "EXPERTISE", "REGLE", "REFUSE"]
POIDS_STATUTS = [15, 20, 55, 10]
TYPES_CONTRAT = ["AUTO", "HABITATION", "SANTE"]
PRIME_PAR_TYPE = {"AUTO": (400, 900), "HABITATION": (250, 600), "SANTE": (700, 1300)}


def generer_sinistre(contrat_id: int, date_debut: date):
    """Retourne les 6 valeurs d'un sinistre dont les dates sont cohérentes entre elles.

    Un sinistre est une suite : survenance <= déclaration <= expertise <= règlement.
    Si une étape tombait dans le futur, on rétrograde le statut (le sinistre n'y est pas encore).
    """
    statut = random.choices(STATUTS, POIDS_STATUTS)[0]
    marge = (AUJOURDHUI - date_debut).days
    surv = date_debut + timedelta(days=random.randint(0, max(marge, 0)))
    decl = min(surv + timedelta(days=random.randint(0, 10)), AUJOURDHUI)
    expertise = reglement = None

    if statut != "DECLARE":
        expertise = decl + timedelta(days=random.randint(3, 20))
        if expertise > AUJOURDHUI:
            statut, expertise = "DECLARE", None
    if statut in ("REGLE",):
        reglement = expertise + timedelta(days=random.randint(5, 45))
        if reglement > AUJOURDHUI:
            statut, reglement = "EXPERTISE", None

    montant = round(random.uniform(200, 15000), 2)
    return (contrat_id, surv, decl, expertise, reglement, statut, montant)


def main(force: bool):
    random.seed(42)                     # même jeu de données à chaque exécution
    fake = Faker("fr_FR")
    Faker.seed(42)

    conn = connexion()
    cur = conn.cursor()
    cur.fast_executemany = True         # insère par paquets au lieu de ligne par ligne

    deja = cur.execute("SELECT COUNT(*) FROM dbo.client").fetchval()
    if deja > 100 and not force:
        raise SystemExit(f"La base contient déjà {deja} clients : charge initiale déjà faite (--force pour passer outre).")

    # 1) Clients : chacun rattaché à une agence, avec la ville de l'agence
    agences = list(VILLE_PAR_AGENCE)
    max_client = cur.execute("SELECT ISNULL(MAX(client_id), 0) FROM dbo.client").fetchval()
    lignes = []
    for _ in range(N_CLIENTS):
        agence = random.choice(agences)
        lignes.append((fake.name(), fake.email(), VILLE_PAR_AGENCE[agence], agence))
    cur.executemany("INSERT INTO dbo.client (nom, email, ville, agence_id) VALUES (?, ?, ?, ?)", lignes)
    conn.commit()
    clients = [r[0] for r in cur.execute("SELECT client_id FROM dbo.client WHERE client_id > ?", max_client)]
    print(f"{len(clients)} clients créés")

    # 2) Contrats : 8 % résiliés
    max_contrat = cur.execute("SELECT ISNULL(MAX(contrat_id), 0) FROM dbo.contrat").fetchval()
    lignes = []
    for _ in range(N_CONTRATS):
        type_contrat = random.choice(TYPES_CONTRAT)
        prime = round(random.uniform(*PRIME_PAR_TYPE[type_contrat]), 2)
        debut = date(2023, 1, 1) + timedelta(days=random.randint(0, (AUJOURDHUI - date(2023, 1, 1)).days - 60))
        statut = "RESILIE" if random.random() < 0.08 else "ACTIF"
        lignes.append((random.choice(clients), type_contrat, prime, debut, statut))
    cur.executemany(
        "INSERT INTO dbo.contrat (client_id, type_contrat, prime_annuelle, date_debut, statut) VALUES (?, ?, ?, ?, ?)",
        lignes)
    conn.commit()
    contrats = cur.execute("SELECT contrat_id, date_debut FROM dbo.contrat WHERE contrat_id > ?", max_contrat).fetchall()
    print(f"{len(contrats)} contrats créés")

    # 3) Sinistres
    max_sin = cur.execute("SELECT ISNULL(MAX(sinistre_id), 0) FROM dbo.sinistre").fetchval()
    lignes = [generer_sinistre(*random.choice(contrats)) for _ in range(N_SINISTRES)]
    cur.executemany(
        "INSERT INTO dbo.sinistre (contrat_id, date_survenance, date_declaration, date_expertise, "
        "date_reglement, statut, montant_estime) VALUES (?, ?, ?, ?, ?, ?, ?)", lignes)
    conn.commit()
    print(f"{len(lignes)} sinistres créés")

    # 4) Paiements : un règlement (ou deux versements) pour chaque sinistre REGLE.
    # Une toute petite part reste volontairement sans paiement : anomalie à détecter à l'étape 8.
    reglés = cur.execute(
        "SELECT sinistre_id, date_reglement, montant_estime FROM dbo.sinistre "
        "WHERE statut = 'REGLE' AND sinistre_id > ?", max_sin).fetchall()
    paiements = []
    for sid, date_regl, montant in reglés:
        if random.random() < 0.005:
            continue
        total = round(float(montant) * random.uniform(0.8, 1.0), 2)
        if random.random() < 0.2:                      # règlement en deux versements
            premier = round(total * 0.6, 2)
            paiements.append((sid, date_regl, premier))
            paiements.append((sid, date_regl, round(total - premier, 2)))
        else:
            paiements.append((sid, date_regl, total))
    cur.executemany("INSERT INTO dbo.paiement (sinistre_id, date_paiement, montant) VALUES (?, ?, ?)", paiements)
    conn.commit()
    print(f"{len(paiements)} paiements créés")

    for table in ("client", "contrat", "sinistre", "paiement"):
        print(f"  dbo.{table}: {cur.execute(f'SELECT COUNT(*) FROM dbo.{table}').fetchval()} lignes")
    conn.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--force", action="store_true")
    main(p.parse_args().force)
