"""Bronze -> Silver : l'état actuel de chaque table, dédupliqué et validé.

Pour chaque lot de changements lu dans Bronze :
  1. écarter les lignes sans clé (quarantaine) ;
  2. dédupliquer : un seul changement par clé, le dernier (lsn puis seqval) ;
  3. contrôler la qualité : les lignes invalides vont en quarantaine avec leur motif ;
  4. MERGE dans Silver : D supprime, U met à jour, I insère, sans jamais appliquer un changement plus ancien ;
  5. écrire le rapport de qualité.

    docker compose --profile spark run --rm spark python pipelines/02_bronze_vers_silver.py
"""
from delta.tables import DeltaTable
from pyspark.sql import Window, functions as F

from qualite import REGLES, compter_regles, separer_valides_rejetees
from spark_session import CHECKPOINTS, chemin, get_spark

CLES = {"client": "client_id", "contrat": "contrat_id", "sinistre": "sinistre_id", "paiement": "paiement_id"}
COLONNES_TECHNIQUES = {"change_ts", "lsn", "seqval", "operation", "op", "_ingestion_ts", "_source"}


def creer_silver_si_absente(spark, table):
    """Crée la table Silver vide : colonnes de la source + lsn + _silver_ts. Le CDF est activé pour l'étape 5."""
    schema_bronze = spark.read.format("delta").load(chemin("bronze", f"{table}_cdc")).schema
    metier = [f for f in schema_bronze.fields if f.name not in COLONNES_TECHNIQUES]
    (DeltaTable.createIfNotExists(spark).location(chemin("silver", table))
        .addColumns(metier).addColumn("lsn", "STRING").addColumn("_silver_ts", "TIMESTAMP")
        .property("delta.enableChangeDataFeed", "true").execute())
    return [f.name for f in metier]


def traiter_table(spark, table):
    cle = CLES[table]
    colonnes_metier = creer_silver_si_absente(spark, table)

    def appliquer_silver(lot, batch_id):
        if lot.isEmpty():
            return
        lues = lot.count()

        # 1) lignes sans clé : impossibles à dédupliquer, rejetées tout de suite
        sans_cle = lot.filter(F.col(cle).isNull()).withColumn("motif_rejet", F.lit("id_nul"))
        avec_cle = lot.filter(F.col(cle).isNotNull())

        # 2) déduplication : le dernier changement par clé (sans cela le MERGE échoue : plusieurs sources pour une cible)
        w = Window.partitionBy(cle).orderBy(F.col("lsn").desc(), F.col("seqval").desc())
        dernier = avec_cle.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

        # 3) qualité
        valides, rejetees = separer_valides_rejetees(table, dernier)
        compteurs = compter_regles(table, dernier)
        rejetees = rejetees.unionByName(sans_cle, allowMissingColumns=True)
        nb_rejetees = rejetees.count()
        if nb_rejetees:
            (rejetees.withColumn("_rejet_ts", F.current_timestamp())
                .write.format("delta").mode("append").option("mergeSchema", "true")
                .save(chemin("quarantaine", table)))

        # 4) MERGE : les valides, avec la colonne technique lsn et l'horodatage Silver
        source = (valides.select(*colonnes_metier, "op", "lsn")
                  .withColumn("_silver_ts", F.current_timestamp()))
        (DeltaTable.forPath(spark, chemin("silver", table)).alias("t")
            .merge(source.alias("s"), f"t.{cle} = s.{cle}")
            .whenMatchedDelete(condition="s.op = 'D' AND s.lsn > t.lsn")
            .whenMatchedUpdate(condition="s.op <> 'D' AND s.lsn > t.lsn",
                               set={c: f"s.{c}" for c in colonnes_metier + ["lsn", "_silver_ts"]})
            .whenNotMatchedInsert(condition="s.op <> 'D'",
                                  values={c: f"s.{c}" for c in colonnes_metier + ["lsn", "_silver_ts"]})
            .execute())

        # 5) rapport de qualité : lues / chargées / rejetées, et lignes enfreignant chaque règle
        lignes = [("lues", lues), ("dedupliquees", dernier.count()), ("rejetees", nb_rejetees)]
        lignes += [(f"regle:{nom}", n) for nom, n in compteurs.items()]
        (spark.createDataFrame([(table, int(batch_id), r, n) for r, n in lignes],
                               "table STRING, batch_id INT, indicateur STRING, nombre INT")
            .withColumn("run_ts", F.current_timestamp())
            .write.format("delta").mode("append").save(chemin("qualite", "rapport")))
        detail = ", ".join(f"{r}={n}" for r, n in lignes[:3])
        regles = ", ".join(f"{nom}={n}" for nom, n in compteurs.items() if n)
        print(f"  silver.{table:9s} lot {batch_id}: {detail}" + (f" | règles enfreintes: {regles}" if regles else ""))

    flux = (spark.readStream.format("delta").load(chemin("bronze", f"{table}_cdc"))
            .writeStream.foreachBatch(appliquer_silver)
            .option("checkpointLocation", str(CHECKPOINTS / f"silver_{table}"))
            .trigger(availableNow=True).start())
    flux.awaitTermination()


def main():
    spark = get_spark("bronze-vers-silver")
    print("Bronze -> Silver")
    for table in CLES:
        traiter_table(spark, table)
    print("Comptages Silver :")
    for table in CLES:
        n = spark.read.format("delta").load(chemin("silver", table)).count()
        try:
            q = spark.read.format("delta").load(chemin("quarantaine", table)).count()
        except Exception:
            q = 0
        print(f"  silver.{table:9s} {n:>7} lignes | quarantaine: {q}")
    spark.stop()


if __name__ == "__main__":
    main()
