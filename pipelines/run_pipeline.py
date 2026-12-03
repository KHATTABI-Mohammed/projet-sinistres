"""Orchestrateur : enchaîne toute la chaîne, s'arrête à la première erreur et trace chaque étape.

    python pipelines/run_pipeline.py                 # chaîne complète
    python pipelines/run_pipeline.py --simuler       # + une journée d'activité simulée avant l'extraction
    python pipelines/run_pipeline.py --sans-controles
    python pipelines/run_pipeline.py --export-powerbi   # + export de Gold en Parquet pour Power BI

Chaque étape est enregistrée dans la table dbo.pipeline_runs (SQL Server) : qui, quand, durée, statut, erreur.
"""
import argparse
import subprocess
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent / "simulateur"))
from db import RACINE, connexion  # noqa: E402

PY = sys.executable
SPARK = ["docker", "compose", "--profile", "spark", "run", "--rm", "spark", "python"]

ETAPES = {
    "simulation":   [PY, "simulateur/simuler_activite.py"],
    "extraction":   [PY, "pipelines/01_extraction_cdc_bronze.py"],
    "bronze":       SPARK + ["pipelines/01b_landing_vers_bronze.py"],
    "silver":       SPARK + ["pipelines/02_bronze_vers_silver.py"],
    "gold":         SPARK + ["pipelines/03_silver_vers_gold.py"],
    "controles":    SPARK + ["tests/verif_gold.py"],
    "export":       SPARK + ["pipelines/04_export_powerbi.py"],
}

DDL = """
IF OBJECT_ID('dbo.pipeline_runs') IS NULL
CREATE TABLE dbo.pipeline_runs (
    id          INT IDENTITY PRIMARY KEY,
    run_id      CHAR(8)       NOT NULL,   -- identifiant d'une exécution complète
    etape       VARCHAR(20)   NOT NULL,
    debut       DATETIME2     NOT NULL,
    fin         DATETIME2     NULL,
    duree_s     DECIMAL(8,1)  NULL,
    statut      VARCHAR(10)   NOT NULL,   -- EN_COURS / OK / ECHEC
    detail      NVARCHAR(MAX) NULL        -- fin de la sortie (ou de l'erreur) de l'étape
);
"""


def tracer_debut(conn, run_id, etape) -> int:
    cur = conn.cursor()
    cur.execute("INSERT INTO dbo.pipeline_runs (run_id, etape, debut, statut) OUTPUT INSERTED.id "
                "VALUES (?, ?, SYSUTCDATETIME(), 'EN_COURS')", run_id, etape)
    ident = cur.fetchval()
    conn.commit()
    return ident


def tracer_fin(conn, ident, statut, duree, detail):
    conn.cursor().execute("UPDATE dbo.pipeline_runs SET fin = SYSUTCDATETIME(), duree_s = ?, statut = ?, detail = ? "
                          "WHERE id = ?", round(duree, 1), statut, detail[-4000:], ident)
    conn.commit()


def lancer(conn, run_id, etape) -> bool:
    print(f"\n=== {etape}")
    ident = tracer_debut(conn, run_id, etape)
    t0 = time.time()
    res = subprocess.run(ETAPES[etape], cwd=RACINE, capture_output=True, text=True, encoding="utf-8", errors="replace")
    sortie = (res.stdout or "") + (res.stderr or "")
    duree = time.time() - t0
    ok = res.returncode == 0
    # on affiche uniquement les lignes utiles (Spark est très bavard)
    utiles = [l for l in sortie.splitlines() if not l.startswith(("WARNING", "Setting default", "To adjust", "Ivy Default",
              ":: ", "\t", "org.", "Welcome", "Using Scala")) and l.strip()]
    print("\n".join(utiles[-12:]))
    tracer_fin(conn, ident, "OK" if ok else "ECHEC", duree, "\n".join(utiles[-40:]))
    print(f"--> {'OK' if ok else 'ECHEC'} en {duree:.0f} s")
    return ok


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--simuler", action="store_true", help="simule d'abord de l'activité dans la source")
    parser.add_argument("--sans-controles", action="store_true")
    parser.add_argument("--export-powerbi", action="store_true", help="exporte Gold en Parquet (dossier powerbi/data)")
    args = parser.parse_args()

    conn = connexion()
    conn.cursor().execute(DDL)
    conn.commit()

    plan = (["simulation"] if args.simuler else []) + ["extraction", "bronze", "silver", "gold"]
    if not args.sans_controles:
        plan.append("controles")
    if args.export_powerbi:
        plan.append("export")

    run_id = uuid.uuid4().hex[:8]
    print(f"Exécution {run_id} démarrée à {datetime.now():%H:%M:%S} : {' -> '.join(plan)}")
    for etape in plan:
        if not lancer(conn, run_id, etape):
            print(f"\nArrêt : l'étape '{etape}' a échoué. Les étapes suivantes n'ont pas été lancées.")
            print("Corriger puis relancer : chaque étape reprend là où elle s'était arrêtée (idempotence).")
            conn.close()
            sys.exit(1)
        if etape == "simulation":
            time.sleep(12)   # le job de capture CDC (SQL Server Agent) a un léger délai
    print(f"\nExécution {run_id} terminée avec succès.")
    conn.close()


if __name__ == "__main__":
    main()
