"""Trois tests d'idempotence de la chaîne. À lancer depuis la racine du projet :

    .venv/Scripts/python.exe tests/test_idempotence.py

  Test 1  rerun à vide          : relancer sans nouvelle donnée ne change rien.
  Test 2  rerun après une panne : Gold plante en plein milieu (panne simulée), on relance, le résultat est correct.
  Test 3  reconstruction        : on supprime Silver et Gold, on les reconstruit depuis Bronze seul : résultat identique.

Le test 3 sert aussi de référence au test 2 : « reprise après panne » doit donner exactement la même chose
qu'une reconstruction propre. Les empreintes (nombre de lignes + hachage du contenu) viennent de tests/empreinte.py.
"""
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent / "simulateur"))
from db import RACINE  # noqa: E402

PY = sys.executable
SPARK = ["docker", "compose", "--profile", "spark", "run", "--rm"]
TMP = RACINE / "tests" / "_empreintes"
LAKE = RACINE / "lakehouse"


def executer(cmd, env=None, attendu_ok=True):
    res = subprocess.run(cmd, cwd=RACINE, capture_output=True, text=True, encoding="utf-8", errors="replace",
                         env={**os.environ, **(env or {})})
    if (res.returncode == 0) != attendu_ok:
        print((res.stdout + res.stderr)[-3000:])
        raise SystemExit(f"Commande inattendue (code {res.returncode}) : {' '.join(map(str, cmd))}")
    return res.stdout + res.stderr


def spark(script, env=None, attendu_ok=True):
    pre = [a for k in (env or {}) for a in ("-e", k)]          # transmet les variables d'environnement au conteneur
    return executer(SPARK + pre + ["spark", "python", *script.split()], env=env, attendu_ok=attendu_ok)


def empreinte(nom) -> dict:
    TMP.mkdir(exist_ok=True)
    fichier = TMP / f"{nom}.json"
    spark(f"tests/empreinte.py {fichier.relative_to(RACINE).as_posix()}")
    return json.loads(fichier.read_text())


def comparer(nom, a, b):
    diff = [k for k in a if a[k] != b[k]]
    print(f"  {'OK   ' if not diff else 'ECHEC'} {nom}" + (f" : différences sur {diff}" if diff else ""))
    for k in diff:
        print(f"         {k}: {a[k]} != {b[k]}")
    return not diff


def chaine(sans_extraction=False):
    if not sans_extraction:
        executer([PY, "pipelines/01_extraction_cdc_bronze.py"])
        spark("pipelines/01b_landing_vers_bronze.py")
    spark("pipelines/02_bronze_vers_silver.py")
    spark("pipelines/03_silver_vers_gold.py")


def main():
    resultats = []

    print("\n=== Test 1 : rerun à vide")
    avant = empreinte("t1_avant")
    chaine()
    resultats.append(comparer("rien n'a changé après un rerun sans nouvelle donnée", avant, empreinte("t1_apres")))

    print("\n=== Test 2 : rerun après une panne dans Gold")
    executer([PY, "simulateur/simuler_activite.py"])
    time.sleep(12)                                           # délai du job de capture CDC
    executer([PY, "pipelines/01_extraction_cdc_bronze.py"])
    spark("pipelines/01b_landing_vers_bronze.py")
    spark("pipelines/02_bronze_vers_silver.py")
    sortie = spark("pipelines/03_silver_vers_gold.py", env={"PANNE_GOLD": "apres_merge"}, attendu_ok=False)
    print("  Gold a bien planté :", "Panne simulée" in sortie)
    spark("pipelines/03_silver_vers_gold.py")                # relance normale : reprend là où on s'était arrêté
    spark("tests/verif_gold.py")
    apres_panne = empreinte("t2_apres_panne")
    print("  Relance OK, contrôles d'intégrité Gold OK")

    print("\n=== Test 3 : reconstruction de Silver et Gold depuis Bronze seul")
    for dossier in ("silver", "gold", "quarantaine", "qualite"):
        shutil.rmtree(LAKE / dossier, ignore_errors=True)
    for cp in (LAKE / "_checkpoints").glob("silver_*"):
        shutil.rmtree(cp, ignore_errors=True)
    chaine(sans_extraction=True)
    spark("tests/verif_gold.py")
    reconstruit = empreinte("t3_reconstruit")
    resultats.append(comparer("reprise après panne (test 2) = reconstruction propre depuis Bronze (test 3)", apres_panne, reconstruit))

    print("\n" + ("Tous les tests d'idempotence sont OK" if all(resultats) else "AU MOINS UN TEST EN ÉCHEC"))
    shutil.rmtree(TMP, ignore_errors=True)
    sys.exit(0 if all(resultats) else 1)


if __name__ == "__main__":
    main()
