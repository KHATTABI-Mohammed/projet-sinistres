"""Règles de qualité des données (couche Silver).

Deux gravités :
  - critique : la ligne est REJETÉE vers la table de quarantaine, avec le motif ;
  - toléré   : la ligne est chargée normalement, mais on la compte dans le rapport.

Chaque règle est une fonction qui renvoie une condition Spark « la ligne enfreint la règle ».
Les suppressions (op = 'D') ne sont jamais contrôlées : on veut seulement retirer la ligne de Silver.
Ce module est appelé par 02_bronze_vers_silver.py, pour chaque lot de changements, après la déduplication.
"""
from pyspark.sql import Column, DataFrame, functions as F

REGEX_EMAIL = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"


def _vrai(cond: Column) -> Column:
    """Une comparaison avec NULL vaut NULL : on la traite comme « règle respectée »."""
    return F.coalesce(cond, F.lit(False))


REGLES = {
    "client": {
        "critiques": {
            "nom_vide": lambda: _vrai(F.trim(F.col("nom")) == "") | F.col("nom").isNull(),
            "agence_nulle": lambda: F.col("agence_id").isNull(),
        },
        "toleres": {
            "email_mal_forme": lambda: F.col("email").isNotNull() & ~F.col("email").rlike(REGEX_EMAIL),
        },
    },
    "contrat": {
        "critiques": {
            "client_nul": lambda: F.col("client_id").isNull(),
            "prime_invalide": lambda: _vrai(F.col("prime_annuelle") <= 0),
            "type_invalide": lambda: ~F.col("type_contrat").isin("AUTO", "HABITATION", "SANTE"),
            "statut_invalide": lambda: ~F.col("statut").isin("ACTIF", "RESILIE"),
        },
        "toleres": {},
    },
    "sinistre": {
        "critiques": {
            "contrat_nul": lambda: F.col("contrat_id").isNull(),
            "date_incoherente": lambda: _vrai(F.col("date_declaration") < F.col("date_survenance")),
            "montant_negatif": lambda: _vrai(F.col("montant_estime") < 0),
            "statut_invalide": lambda: ~F.col("statut").isin("DECLARE", "EXPERTISE", "REGLE", "REFUSE"),
        },
        "toleres": {},
    },
    "paiement": {
        "critiques": {
            "sinistre_nul": lambda: F.col("sinistre_id").isNull(),
            "montant_invalide": lambda: _vrai(F.col("montant") <= 0),
        },
        "toleres": {},
    },
}


def separer_valides_rejetees(table: str, df: DataFrame):
    """Retourne (valides, rejetees). `rejetees` porte une colonne motif_rejet (1re règle critique enfreinte)."""
    critiques = REGLES[table]["critiques"]
    motif = F.coalesce(*[F.when(f(), F.lit(nom)) for nom, f in critiques.items()])
    marque = df.withColumn("motif_rejet", F.when(F.col("op") != "D", motif))   # pas de contrôle sur les D
    valides = marque.filter("motif_rejet IS NULL").drop("motif_rejet")
    rejetees = marque.filter("motif_rejet IS NOT NULL")
    return valides, rejetees


def compter_regles(table: str, df: DataFrame) -> dict:
    """Nombre de lignes qui enfreignent chaque règle (critique ou tolérée), hors suppressions."""
    regles = {**REGLES[table]["critiques"], **REGLES[table]["toleres"]}
    if not regles:
        return {}
    non_supprimees = df.filter(F.col("op") != "D")
    ligne = non_supprimees.agg(*[
        F.sum(F.when(f(), 1).otherwise(0)).alias(nom) for nom, f in regles.items()
    ]).first()
    return {nom: int(ligne[nom] or 0) for nom in regles}
