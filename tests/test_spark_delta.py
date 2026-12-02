"""Test de fumée : Spark et Delta fonctionnent-ils dans le conteneur ?
Vérifie les 4 capacités dont le projet a besoin : écriture, MERGE, time travel, Change Data Feed.

    docker compose run --rm spark python tests/test_spark_delta.py
"""
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pipelines"))
from delta.tables import DeltaTable  # noqa: E402
from spark_session import LAKEHOUSE, get_spark  # noqa: E402

spark = get_spark("test-fumee")
chemin = str(LAKEHOUSE / "_test" / "demo")
shutil.rmtree(LAKEHOUSE / "_test", ignore_errors=True)

# 1) Écriture (version 0) avec le Change Data Feed activé
spark.createDataFrame([(1, "DECLARE"), (2, "DECLARE")], "id INT, statut STRING") \
    .write.format("delta").option("delta.enableChangeDataFeed", "true").save(chemin)

# 2) MERGE (version 1) : mise à jour de 1, insertion de 3
maj = spark.createDataFrame([(1, "REGLE"), (3, "DECLARE")], "id INT, statut STRING")
(DeltaTable.forPath(spark, chemin).alias("t").merge(maj.alias("s"), "t.id = s.id")
    .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

# 3) Time travel : l'état avant le MERGE
avant = spark.read.format("delta").option("versionAsOf", 0).load(chemin).count()
apres = spark.read.format("delta").load(chemin).count()
print(f"time travel : version 0 = {avant} lignes, version actuelle = {apres} lignes")
assert (avant, apres) == (2, 3)

# 4) Change Data Feed : ce qui a changé depuis la version 1
cdf = (spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 1).load(chemin))
types = sorted(r["_change_type"] for r in cdf.collect())
print("CDF :", types)
assert types == ["insert", "update_postimage", "update_preimage"]

shutil.rmtree(LAKEHOUSE / "_test", ignore_errors=True)
print("OK : Spark + Delta (écriture, MERGE, time travel, CDF) fonctionnent")
