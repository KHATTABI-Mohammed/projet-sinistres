"""Extraction CDC : SQL Server -> fichiers Parquet (la couche Bronze, en append uniquement).

Pour chaque table, en 5 temps :
  1. lire l'ancien watermark (dernier LSN déjà extrait) dans dbo.etl_watermark ;
  2. figer le nouveau LSN (sys.fn_cdc_get_max_lsn) AVANT d'extraire ;
  3. lire les changements entre les deux ;
  4. écrire un fichier Parquet (puis l'envoyer dans le volume Databricks si configuré) ;
  5. mettre à jour le watermark SEULEMENT si l'écriture a réussi.

Premier passage d'une table (watermark vide) : le CDC ne connaît que les changements postérieurs à son
activation, donc on commence par un INSTANTANÉ complet de la table (op = 'I', lsn = LSN figé), puis le CDC
prend le relais. Les passages suivants ne lisent que les changements.

    python pipelines/01_extraction_cdc_bronze.py
"""
import sys
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.append(str(Path(__file__).resolve().parent.parent / "simulateur"))
from db import RACINE, connexion  # noqa: E402  (module partagé avec le simulateur)

import os  # noqa: E402

TABLES = ["client", "contrat", "sinistre", "paiement"]
LANDING = RACINE / "landing"            # dossier local (ignoré par Git) : copie des fichiers Bronze
SOURCE = "sqlserver.assurance_src"
OP_PAR_CODE = {1: "D", 2: "I", 4: "U"}  # 3 (valeur avant modification) n'est pas renvoyée avec l'option 'all'


def hexa(lsn: bytes) -> str:
    """LSN binaire -> texte hexadécimal de largeur fixe : l'ordre alphabétique = l'ordre chronologique."""
    return lsn.hex().upper()


def lire_watermark(cur, table):
    return cur.execute("SELECT last_lsn FROM dbo.etl_watermark WHERE table_name = ?", table).fetchval()


def maj_watermark(cur, table, lsn):
    cur.execute("UPDATE dbo.etl_watermark SET last_lsn = ? WHERE table_name = ?", lsn, table)


def instantane(cur, table, lsn_fige: bytes) -> pd.DataFrame:
    """État complet de la table, estampillé avec le LSN figé. Les changements postérieurs viendront du CDC."""
    cur.execute(f"SELECT * FROM dbo.{table}")
    colonnes = [c[0] for c in cur.description]
    df = pd.DataFrame.from_records(cur.fetchall(), columns=colonnes)
    df.insert(0, "operation", 2)
    df.insert(0, "seqval", "0" * 20)
    df.insert(0, "lsn", hexa(lsn_fige))
    df.insert(0, "change_ts", pd.Timestamp.now())
    return df


def changements(cur, table, debut: bytes, fin: bytes) -> pd.DataFrame:
    cur.execute(f"""
        SELECT sys.fn_cdc_map_lsn_to_time(t.__$start_lsn) AS change_ts,
               t.__$start_lsn AS lsn, t.__$seqval AS seqval, t.__$operation AS operation, t.*
        FROM cdc.fn_cdc_get_all_changes_dbo_{table}(?, ?, N'all') AS t
        ORDER BY t.__$start_lsn, t.__$seqval
        """, debut, fin)
    colonnes = [c[0] for c in cur.description]
    df = pd.DataFrame.from_records(cur.fetchall(), columns=colonnes)
    df = df[[c for c in df.columns if not c.startswith("__$")]]      # colonnes techniques du CDC
    df["lsn"] = df["lsn"].map(hexa)
    df["seqval"] = df["seqval"].map(hexa)
    return df


def types_decimaux(cur, table) -> dict:
    """Précision et échelle des colonnes DECIMAL déclarées dans SQL Server : {colonne: (précision, échelle)}."""
    cur.execute("SELECT COLUMN_NAME, NUMERIC_PRECISION, NUMERIC_SCALE FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = ? AND DATA_TYPE = 'decimal'", table)
    return {nom: (int(p), int(e)) for nom, p, e in cur.fetchall()}


def ecrire_parquet(df: pd.DataFrame, chemin: Path, decimaux: dict):
    """Écrit le Parquet avec les types EXACTS de la source. Sans cela pandas déduit la précision des montants
    d'après les valeurs vues (decimal(7,2)) : un montant plus grand plus tard casserait le chargement."""
    schema = pa.Schema.from_pandas(df, preserve_index=False)
    champs = [pa.field(f.name, pa.decimal128(*decimaux[f.name])) if f.name in decimaux else f for f in schema]
    table = pa.Table.from_pandas(df, schema=pa.schema(champs), preserve_index=False)
    # Spark ne lit pas les horodatages en nanosecondes (défaut de pandas) : on écrit en microsecondes
    pq.write_table(table, chemin, coerce_timestamps="us", allow_truncated_timestamps=True)


def ecrire_bronze(df: pd.DataFrame, table: str, debut_hex: str, decimaux: dict) -> str:
    """Écrit le Parquet. Nom du fichier = LSN de début : relancer la même plage ÉCRASE le fichier (pas de doublon)."""
    df["op"] = df["operation"].map({2: "I", 4: "U", 1: "D"})
    df["_ingestion_ts"] = datetime.now(timezone.utc).replace(tzinfo=None)
    df["_source"] = SOURCE
    dossier = LANDING / table
    dossier.mkdir(parents=True, exist_ok=True)
    nom = f"{table}_{debut_hex}.parquet"
    ecrire_parquet(df, dossier / nom, decimaux)
    envoyer_vers_databricks(dossier / nom, table, nom)
    return nom


def envoyer_vers_databricks(chemin: Path, table: str, nom: str):
    """Dépose le fichier dans le volume Databricks (option A). Sans configuration : copie locale seulement."""
    if not os.getenv("DATABRICKS_HOST") or not os.getenv("DATABRICKS_TOKEN"):
        return
    from databricks.sdk import WorkspaceClient
    volume = os.environ["DATABRICKS_VOLUME"].rstrip("/")
    with open(chemin, "rb") as f:
        WorkspaceClient().files.upload(f"{volume}/{table}/{nom}", BytesIO(f.read()), overwrite=True)


def extraire_vers_bronze(conn, table) -> int:
    cur = conn.cursor()
    ancien = lire_watermark(cur, table)
    nouveau = cur.execute("SELECT sys.fn_cdc_get_max_lsn()").fetchval()   # figé AVANT l'extraction
    if nouveau is None:
        print(f"  {table:9s} le CDC n'a encore rien capturé")
        return 0

    if ancien is None:                                   # premier passage : instantané
        df = instantane(cur, table, nouveau)
        debut_hex = hexa(nouveau) + "_snapshot"
        genre = "instantané"
    else:
        minimum = cur.execute("SELECT sys.fn_cdc_get_min_lsn(?)", f"dbo_{table}").fetchval()
        if ancien < minimum:
            raise RuntimeError(f"{table} : le watermark est plus ancien que ce que le CDC conserve "
                               "(nettoyage après 3 jours) : des changements sont perdus, refaire un instantané.")
        debut = cur.execute("SELECT sys.fn_cdc_increment_lsn(?)", ancien).fetchval()
        if debut > nouveau:                              # rien de neuf depuis la dernière extraction
            print(f"  {table:9s} rien de nouveau")
            return 0
        df = changements(cur, table, debut, nouveau)
        debut_hex = hexa(debut)
        genre = "changements"

    if len(df):
        nom = ecrire_bronze(df, table, debut_hex, types_decimaux(cur, table))
        print(f"  {table:9s} {len(df):>6} lignes ({genre}) -> {nom}")
    else:
        print(f"  {table:9s} aucun changement")

    maj_watermark(cur, table, nouveau)                   # SEULEMENT après l'écriture réussie
    conn.commit()
    return len(df)


def extraire_reference(conn, table):
    """Table de référence non suivie par le CDC (ex. agence : 5 lignes quasi fixes) : copie complète à chaque passage.
    Le fichier porte toujours le même nom, donc la copie remplace la précédente (idempotent)."""
    cur = conn.cursor()
    cur.execute(f"SELECT * FROM dbo.{table}")
    colonnes = [c[0] for c in cur.description]
    df = pd.DataFrame.from_records(cur.fetchall(), columns=colonnes)
    df["_ingestion_ts"] = datetime.now(timezone.utc).replace(tzinfo=None)
    dossier = LANDING / table
    dossier.mkdir(parents=True, exist_ok=True)
    ecrire_parquet(df, dossier / f"{table}.parquet", types_decimaux(cur, table))
    print(f"  {table:9s} {len(df):>6} lignes (référence, copie complète)")


def main():
    conn = connexion()
    print("Extraction CDC vers Bronze")
    total = sum(extraire_vers_bronze(conn, t) for t in TABLES)
    print(f"Total : {total} lignes écrites")
    extraire_reference(conn, "agence")
    conn.close()


if __name__ == "__main__":
    main()
