"""Charge les fichiers Parquet déposés dans landing/ vers les tables Delta Bronze (append uniquement).

Bronze = l'historique brut des changements : on n'y modifie ni ne supprime jamais rien, doublons compris.
Le checkpoint (streaming en mode availableNow) retient les fichiers déjà lus : relancer le script
ne recharge pas deux fois le même fichier.

    docker compose --profile spark run --rm spark python pipelines/01b_landing_vers_bronze.py
"""
from spark_session import CHECKPOINTS, LANDING, chemin, get_spark

TABLES = ["client", "contrat", "sinistre", "paiement"]


def main():
    spark = get_spark("landing-vers-bronze")
    print("Landing -> Bronze")
    for table in TABLES:
        source = str(LANDING / table)
        schema = spark.read.parquet(source).schema           # schéma des fichiers déjà présents
        cible = chemin("bronze", f"{table}_cdc")

        flux = (spark.readStream.schema(schema).parquet(source)
                .writeStream.format("delta").outputMode("append")
                .option("checkpointLocation", str(CHECKPOINTS / f"bronze_{table}"))
                .trigger(availableNow=True)                    # traite le nouveau puis s'arrête
                .start(cible))
        flux.awaitTermination()

        lues = sum(p["numInputRows"] for p in flux.recentProgress)
        total = spark.read.format("delta").load(cible).count()
        print(f"  bronze.{table}_cdc  +{lues} lignes  (total {total})")
    spark.stop()


if __name__ == "__main__":
    main()
