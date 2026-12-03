"""Gold -> fichiers Parquet pour Power BI (Power BI Desktop ne lit pas les tables Delta d'un dossier local).

Un fichier par table dans powerbi/data/ : dim_date.parquet, dim_client.parquet, ..., fait_sinistre.parquet.
Le dossier est ignoré par Git (données régénérables).

    docker compose --profile spark run --rm spark python pipelines/04_export_powerbi.py
"""
import shutil

from spark_session import LAKEHOUSE, chemin, get_spark

SORTIE = LAKEHOUSE.parent / "powerbi" / "data"
TABLES = ["dim_date", "dim_agence", "dim_client", "dim_contrat", "fait_sinistre"]


def main():
    spark = get_spark("export-powerbi")
    print("Export Gold -> Parquet (Power BI)")
    SORTIE.mkdir(parents=True, exist_ok=True)
    for t in TABLES:
        temp = SORTIE / f"_{t}"
        shutil.rmtree(temp, ignore_errors=True)
        df = spark.read.format("delta").load(chemin("gold", t))
        df.coalesce(1).write.mode("overwrite").parquet(str(temp))        # un seul fichier part-*.parquet
        part = next(temp.glob("part-*.parquet"))
        cible = SORTIE / f"{t}.parquet"
        cible.unlink(missing_ok=True)
        shutil.move(str(part), str(cible))
        shutil.rmtree(temp, ignore_errors=True)
        print(f"  {t:14s} {df.count():>7} lignes -> powerbi/data/{t}.parquet")
    spark.stop()


if __name__ == "__main__":
    main()
