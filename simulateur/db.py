"""Connexion à la base source, partagée par les scripts du projet.

Les paramètres viennent du fichier .env à la racine du dépôt (jamais de mot de passe dans le code).
"""
from pathlib import Path
import os
import sys

# Les terminaux Windows sont en cp1252 par défaut : on force UTF-8 pour les accents
sys.stdout.reconfigure(encoding="utf-8")

import pyodbc
from dotenv import load_dotenv

RACINE = Path(__file__).resolve().parent.parent
load_dotenv(RACINE / ".env")

# Agences "feuilles" (les régions 1 et 2 n'ont pas de clients) et leur ville
VILLE_PAR_AGENCE = {3: "Paris", 12: "Lyon", 13: "Grenoble"}


def connexion() -> pyodbc.Connection:
    chaine = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.getenv('SQL_SERVER', 'localhost,1433')};"
        f"DATABASE={os.getenv('SQL_DATABASE', 'assurance_src')};"
        f"UID={os.getenv('SQL_USER', 'sa')};"
        f"PWD={{{os.environ['MSSQL_SA_PASSWORD']}}};"   # accolades : le mot de passe peut contenir ; ou !
        "TrustServerCertificate=yes"
    )
    return pyodbc.connect(chaine)
