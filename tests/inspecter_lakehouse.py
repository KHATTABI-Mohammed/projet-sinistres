"""Affiche l'état du lakehouse : quarantaine, rapport de qualité et time travel de Silver.

    docker compose --profile spark run --rm spark python tests/inspecter_lakehouse.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pipelines"))
from delta.tables import DeltaTable  # noqa: E402
from spark_session import chemin, get_spark  # noqa: E402

spark = get_spark("inspection")

print("\n=== Quarantaine : sinistres rejetés")
(spark.read.format("delta").load(chemin("quarantaine", "sinistre"))
    .select("sinistre_id", "date_survenance", "date_declaration", "montant_estime", "motif_rejet")
    .show(truncate=False))

print("=== Rapport de qualité (dernier lot sinistre)")
(spark.read.format("delta").load(chemin("qualite", "rapport"))
    .filter("table = 'sinistre'").orderBy("run_ts", "indicateur").show(30, truncate=False))

print("=== Historique de silver.sinistre (time travel)")
historique = DeltaTable.forPath(spark, chemin("silver", "sinistre")).history()
historique.select("version", "timestamp", "operation").show(truncate=False)
v0 = spark.read.format("delta").option("versionAsOf", 0).load(chemin("silver", "sinistre")).count()
v1 = spark.read.format("delta").option("versionAsOf", 1).load(chemin("silver", "sinistre")).count()
now = spark.read.format("delta").load(chemin("silver", "sinistre")).count()
print(f"silver.sinistre : version 0 = {v0} lignes | version 1 = {v1} lignes | actuelle = {now} lignes")
spark.stop()
