"""Démonstration du SCD2 : les clients qui ont déménagé et les sinistres rattachés à chaque version.

    docker compose --profile spark run --rm spark python tests/demo_scd2.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pipelines"))
from pyspark.sql import functions as F  # noqa: E402
from spark_session import chemin, get_spark  # noqa: E402

spark = get_spark("demo-scd2")
dim = spark.read.format("delta").load(chemin("gold", "dim_client"))
fait = spark.read.format("delta").load(chemin("gold", "fait_sinistre"))

multi = dim.groupBy("client_id").count().filter("count > 1").orderBy("client_id")
print(f"\n=== {multi.count()} clients avec plusieurs versions")
exemples = [r["client_id"] for r in multi.limit(3).collect()]
(dim.filter(F.col("client_id").isin(exemples))
    .select("client_sk", "client_id", "ville", "agence_id", "date_debut", "date_fin", "est_actuel")
    .orderBy("client_id", "date_debut").show(truncate=False))

if exemples:
    print(f"=== Sinistres du client {exemples[0]} et version de client à laquelle chacun est rattaché")
    (fait.join(dim.select("client_sk", "ville", "date_debut", "date_fin"), "client_sk")
        .join(spark.read.format("delta").load(chemin("gold", "dim_contrat")).filter(F.col("client_id") == exemples[0])
              .select("contrat_sk"), "contrat_sk")
        .select("sinistre_id", "date_declaration_key", "client_sk", "ville", "date_debut", "date_fin")
        .orderBy("date_declaration_key").show(10, truncate=False))
spark.stop()
