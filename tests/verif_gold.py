"""Contrôles d'intégrité du modèle en étoile (Gold). S'arrête avec une erreur si un contrôle échoue.

    docker compose --profile spark run --rm spark python tests/verif_gold.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pipelines"))
from pyspark.sql import functions as F  # noqa: E402
from spark_session import chemin, get_spark  # noqa: E402

spark = get_spark("verif-gold")
lire = lambda couche, t: spark.read.format("delta").load(chemin(couche, t))  # noqa: E731

silver_sinistre, silver_client, silver_paiement = lire("silver", "sinistre"), lire("silver", "client"), lire("silver", "paiement")
fait, dim_client, dim_date = lire("gold", "fait_sinistre"), lire("gold", "dim_client"), lire("gold", "dim_date")
echecs = []


def controle(nom, ok, detail=""):
    print(f"  [{'OK' if ok else 'ECHEC'}] {nom} {detail}")
    if not ok:
        echecs.append(nom)


print("Contrôles Gold")
n_fait, n_silver = fait.count(), silver_sinistre.count()
controle("fait_sinistre = silver.sinistre", n_fait == n_silver, f"({n_fait} / {n_silver})")
controle("un seul sinistre par ligne (grain)", fait.select("sinistre_id").distinct().count() == n_fait)

actuels = dim_client.filter("est_actuel = 1")
controle("dim_client : une version actuelle par client",
         actuels.count() == actuels.select("client_id").distinct().count() == silver_client.count(),
         f"({actuels.count()} actuelles, {silver_client.count()} clients Silver)")
plusieurs = dim_client.groupBy("client_id").count().filter("count > 1")
controle("dim_client : aucune version ouverte en double", dim_client.filter("est_actuel = 1").groupBy("client_id").count().filter("count > 1").count() == 0)
print(f"       {plusieurs.count()} clients ont plusieurs versions (SCD2), {dim_client.count()} lignes au total")

sans_client = fait.filter("client_sk = -1").count()
controle("tout sinistre pointe vers une version de client", sans_client == 0, f"({sans_client} sans client)")
for cle in ("date_survenance_key", "date_declaration_key", "date_expertise_key", "date_reglement_key"):
    orphelins = fait.join(dim_date, fait[cle] == dim_date.date_key, "left_anti").count()
    controle(f"{cle} existe dans dim_date", orphelins == 0, f"({orphelins} orphelins)")
controle("sinistre REGLE => date de règlement renseignée",
         fait.filter("statut = 'REGLE' AND date_reglement_key = -1").count() == 0)

paye = (silver_paiement.groupBy("sinistre_id").agg(F.sum("montant").alias("attendu"))
        .join(fait.select("sinistre_id", "montant_paye"), "sinistre_id"))
controle("montant_paye = somme des paiements Silver", paye.filter("attendu <> montant_paye").count() == 0)

if echecs:
    raise SystemExit(f"{len(echecs)} contrôle(s) en échec : {echecs}")
print("Tous les contrôles Gold sont OK")
spark.stop()
