"""Empreinte du lakehouse : nombre de lignes + somme de hachages du contenu, par table (Silver et Gold).

Deux empreintes identiques = mêmes données (peu importe l'ordre des lignes). Sert aux tests d'idempotence.
La colonne technique _silver_ts (heure de traitement) est exclue. client_sk est déterministe (client_id*100 + n° de version),
donc il est comparé aussi.

    docker compose --profile spark run --rm spark python tests/empreinte.py <fichier_sortie.json>
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pipelines"))
from pyspark.sql import functions as F  # noqa: E402
from spark_session import chemin, get_spark  # noqa: E402

spark = get_spark("empreinte")
lire = lambda c, t: spark.read.format("delta").load(chemin(c, t))  # noqa: E731


def resume(df, exclure=()):
    cols = sorted(c for c in df.columns if c not in exclure and c != "_silver_ts")
    ligne = df.select(F.xxhash64(*[F.col(c).cast("string") for c in cols]).alias("h"))
    r = ligne.agg(F.count("*").alias("n"), F.sum(F.col("h").cast("decimal(38,0)")).alias("s")).first()
    return {"lignes": r["n"], "hash": str(r["s"])}


sortie = {}
for t in ("client", "contrat", "sinistre", "paiement"):
    sortie[f"silver.{t}"] = resume(lire("silver", t))
for t in ("dim_date", "dim_agence", "dim_contrat"):
    sortie[f"gold.{t}"] = resume(lire("gold", t))
for t in ("dim_client", "fait_sinistre"):
    sortie[f"gold.{t}"] = resume(lire("gold", t))

Path(sys.argv[1]).write_text(json.dumps(sortie, indent=1))
for k, v in sortie.items():
    print(f"  {k:20s} {v['lignes']:>7} lignes  hash={v['hash']}")
spark.stop()
