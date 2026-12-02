"""Session Spark + Delta Lake locale, et emplacement des tables du lakehouse.

Sur Databricks, les tables s'appellent bronze.sinistre_cdc, silver.sinistre... (catalogue Unity).
En local, une table Delta est un dossier : lakehouse/<couche>/<table>. `chemin("silver", "sinistre")`
donne ce dossier, et tout le reste du code (MERGE, CDF, time travel) est identique à Databricks.
"""
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

RACINE = Path(__file__).resolve().parent.parent
LANDING = RACINE / "landing"            # fichiers Parquet déposés par l'extraction CDC
LAKEHOUSE = RACINE / "lakehouse"        # tables Delta (Bronze, Silver, Gold, quarantaine)
CHECKPOINTS = LAKEHOUSE / "_checkpoints"


def chemin(couche: str, table: str) -> str:
    return str(LAKEHOUSE / couche / table)


def get_spark(nom: str = "projet-sinistres") -> SparkSession:
    builder = (
        SparkSession.builder.appName(nom)
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")      # petits volumes : 200 partitions par défaut seraient du gaspillage
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
