"""Génère le projet Power BI (format PBIP : modèle sémantique en TMDL + rapport en PBIR) à partir des Parquet de Gold.

    .venv/Scripts/python.exe powerbi/generer_projet.py      # après pipelines/04_export_powerbi.py
    puis ouvrir powerbi/Sinistres.pbip dans Power BI Desktop

Le chemin du dossier de données est écrit dans le paramètre DossierDonnees (modifiable ensuite dans Power BI :
Accueil > Transformer les données > Gérer les paramètres). Le projet généré (powerbi/Sinistres.*) n'est pas versionné :
ce script suffit à le recréer.
"""
import hashlib
import json
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

RACINE = Path(__file__).resolve().parent
DONNEES = RACINE / "data"
MODELE = RACINE / "Sinistres.SemanticModel"
RAPPORT = RACINE / "Sinistres.Report"
S = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition"

# ------------------------------------------------------------------ modèle sémantique
TABLES = ["dim_date", "dim_agence", "dim_client", "dim_contrat", "fait_sinistre"]
CLES_MASQUEES = {"date_key", "agence_sk", "client_sk", "contrat_sk", "sinistre_id", "agence_id", "region_id", "contrat_id",
                 "date_survenance_key", "date_declaration_key", "date_expertise_key", "date_reglement_key", "hash_diff"}
TRI = {("dim_date", "nom_mois"): "mois"}
MESURES = [  # (nom, DAX, format)
    ("Nb sinistres", "DISTINCTCOUNT(fait_sinistre[sinistre_id])", "#,0"),
    ("Montant estimé", "SUM(fait_sinistre[montant_estime])", '#,0 "€"'),
    ("Montant payé", "SUM(fait_sinistre[montant_paye])", '#,0 "€"'),
    ("Taux de règlement", 'DIVIDE(CALCULATE([Nb sinistres], fait_sinistre[statut] = "REGLE"), [Nb sinistres])', "0.0%"),
    ("Délai moyen de règlement (j)", "AVERAGE(fait_sinistre[delai_reglement_j])", "0.0"),
    ("Délai moyen de déclaration (j)", "AVERAGE(fait_sinistre[delai_declaration_j])", "0.0"),
    ("Coût moyen estimé", "DIVIDE([Montant estimé], [Nb sinistres])", '#,0 "€"'),
    ("Nb sinistres réglés (par date de règlement)",
     "CALCULATE([Nb sinistres], USERELATIONSHIP(fait_sinistre[date_reglement_key], dim_date[date_key]), dim_date[date_key] <> -1)", "#,0"),
    ("Nb sinistres survenus (par date de survenance)",
     "CALCULATE([Nb sinistres], USERELATIONSHIP(fait_sinistre[date_survenance_key], dim_date[date_key]), dim_date[date_key] <> -1)", "#,0"),
    ("Nb clients ayant déménagé",
     "COUNTROWS(FILTER(VALUES(dim_client[client_id]), CALCULATE(COUNTROWS(dim_client)) > 1))", "#,0"),
]
RELATIONS = [  # (nom, colonne du fait, colonne de la dimension, active)
    ("fait_client", "fait_sinistre.client_sk", "dim_client.client_sk", True),
    ("fait_contrat", "fait_sinistre.contrat_sk", "dim_contrat.contrat_sk", True),
    ("fait_agence", "fait_sinistre.agence_sk", "dim_agence.agence_sk", True),
    ("fait_date_declaration", "fait_sinistre.date_declaration_key", "dim_date.date_key", True),
    ("fait_date_survenance", "fait_sinistre.date_survenance_key", "dim_date.date_key", False),   # rôles : activés par USERELATIONSHIP
    ("fait_date_expertise", "fait_sinistre.date_expertise_key", "dim_date.date_key", False),
    ("fait_date_reglement", "fait_sinistre.date_reglement_key", "dim_date.date_key", False),
]


def guid(texte: str) -> str:
    h = hashlib.md5(texte.encode()).hexdigest()
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"


def type_tmdl(t: pa.DataType):
    if pa.types.is_integer(t):
        return "int64", None
    if pa.types.is_decimal(t):
        return "decimal", "#,0.00"
    if pa.types.is_floating(t):
        return "double", None
    if pa.types.is_boolean(t):
        return "boolean", None
    if pa.types.is_date(t) or pa.types.is_timestamp(t):
        return "dateTime", "dd/mm/yyyy"
    return "string", None


def ecrire(chemin: Path, contenu: str):
    chemin.parent.mkdir(parents=True, exist_ok=True)
    chemin.write_text(contenu, encoding="utf-8", newline="\n")


def m_source(nom: str) -> list:
    """Requête Power Query de la table. dim_date : on garde seulement la période couverte par les sinistres
    (le calendrier de Gold va de 2020 à 2030) et le membre -1 « Non encore »."""
    lecture = f'Source = Parquet.Document(File.Contents(DossierDonnees & "\\{nom}.parquet")),'
    if nom != "dim_date":
        return [lecture.rstrip(",")]
    return [lecture,
            'Fait = Parquet.Document(File.Contents(DossierDonnees & "\\fait_sinistre.parquet")),',
            "Cles = List.Select(List.Combine({Fait[date_survenance_key], Fait[date_declaration_key], "
            "Fait[date_expertise_key], Fait[date_reglement_key]}), each _ <> null and _ <> -1),",
            "Debut = List.Min(Cles),",
            "Fin = List.Max(Cles),",
            "Periode = Table.SelectRows(Source, each [date_key] = -1 or ([date_key] >= Debut and [date_key] <= Fin)),",
            'Colonne = Table.AddColumn(Periode, "annee_mois", each if [annee] = null then null else '
            'Text.From([annee]) & "-" & Text.PadStart(Text.From([mois]), 2, "0"), type text)']


def tmdl_table(nom: str) -> str:
    schema = pq.read_schema(DONNEES / f"{nom}.parquet")
    l = [f"table {nom}", f"\tlineageTag: {guid('table' + nom)}", ""]
    if nom == "fait_sinistre":
        for m, dax, fmt in MESURES:
            l += [f"\tmeasure '{m}' = {dax}", f"\t\tformatString: {fmt}", f"\t\tlineageTag: {guid('mesure' + m)}", ""]
    for champ in schema:
        t, fmt = type_tmdl(champ.type)
        l.append(f"\tcolumn {champ.name}")
        l.append(f"\t\tdataType: {t}")
        if fmt:
            l.append(f"\t\tformatString: {fmt}")
        if champ.name in CLES_MASQUEES:
            l.append("\t\tisHidden")
        l.append(f"\t\tlineageTag: {guid(nom + champ.name)}")
        l.append("\t\tsummarizeBy: none")
        l.append(f"\t\tsourceColumn: {champ.name}")
        if (nom, champ.name) in TRI:
            l.append(f"\t\tsortByColumn: {TRI[(nom, champ.name)]}")
        l.append("")
    if nom == "dim_date":   # colonne « 2026-03 » : trie correctement les mois dans les graphiques
        l += ["\tcolumn annee_mois", "\t\tdataType: string", f"\t\tlineageTag: {guid('annee_mois')}",
              "\t\tsummarizeBy: none", "\t\tsourceColumn: annee_mois", ""]
    l += [f"\tpartition {nom} = m", "\t\tmode: import", "\t\tsource =", "\t\t\t\tlet"]
    l += [f"\t\t\t\t\t{ligne}" for ligne in m_source(nom)]
    l += ["\t\t\t\tin", f"\t\t\t\t\t{'Colonne' if nom == 'dim_date' else 'Source'}", ""]
    return "\n".join(l)


def generer_modele():
    shutil.rmtree(MODELE, ignore_errors=True)
    ecrire(MODELE / "definition.pbism", json.dumps({"version": "4.1", "settings": {}}, indent=2))
    ecrire(MODELE / "definition" / "database.tmdl", "database\n\tcompatibilityLevel: 1567\n")
    refs = "\n".join(f"ref table {t}" for t in TABLES)
    ecrire(MODELE / "definition" / "model.tmdl",
           "model Model\n\tculture: fr-FR\n\tdefaultPowerBIDataSourceVersion: powerBI_V3\n\tdiscourageImplicitMeasures\n\n" + refs + "\n")
    ecrire(MODELE / "definition" / "expressions.tmdl",
           f'expression DossierDonnees = "{DONNEES}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]\n'
           f"\tlineageTag: {guid('param')}\n")
    rel = []
    for nom, de, vers, active in RELATIONS:
        rel += [f"relationship {guid('rel' + nom)}", f"\tfromColumn: {de}", f"\ttoColumn: {vers}"]
        if not active:
            rel.append("\tisActive: false")
        rel.append("")
    ecrire(MODELE / "definition" / "relationships.tmdl", "\n".join(rel))
    for t in TABLES:
        ecrire(MODELE / "definition" / "tables" / f"{t}.tmdl", tmdl_table(t))


# ------------------------------------------------------------------ rapport (PBIR)
def col(table, champ):
    return {"field": {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": champ}},
            "queryRef": f"{table}.{champ}", "nativeQueryRef": champ}


def mes(nom, table="fait_sinistre"):
    return {"field": {"Measure": {"Expression": {"SourceRef": {"Entity": table}}, "Property": nom}},
            "queryRef": f"{table}.{nom}", "nativeQueryRef": nom}


def visuel(page, i, type_, x, y, w, h, titre, tri=None, **roles):
    nom = guid(f"{page}{i}").replace("-", "")[:20]
    corps = {
        "$schema": f"{S}/visualContainer/1.5.0/schema.json",
        "name": nom,
        "position": {"x": x, "y": y, "z": i * 1000, "height": h, "width": w, "tabOrder": i * 1000},
        "visual": {
            "visualType": type_,
            "query": {"queryState": {r: {"projections": p} for r, p in roles.items()}},
            "visualContainerObjects": {"title": [{"properties": {
                "text": {"expr": {"Literal": {"Value": f"'{titre}'"}}},
                "fontSize": {"expr": {"Literal": {"Value": "12D"}}}}}]},
            "drillFilterOtherVisuals": True,
        },
    }
    if type_ == "slicer":     # liste déroulante : tient dans un petit rectangle
        corps["visual"]["objects"] = {"data": [{"properties": {"mode": {"expr": {"Literal": {"Value": "'Dropdown'"}}}}}]}
    if tri:                   # tri par défaut : (colonne ou mesure, sens)
        corps["visual"]["query"]["sortDefinition"] = {"sort": [{"field": tri[0]["field"], "direction": tri[1]}],
                                                       "isDefaultSort": True}
    return nom, corps


PAGES = {
    "Vue d'ensemble": [
        ("card", 24, 16, 240, 100, "Sinistres", dict(Values=[mes("Nb sinistres")])),
        ("card", 280, 16, 240, 100, "Montant estimé", dict(Values=[mes("Montant estimé")])),
        ("card", 536, 16, 240, 100, "Montant payé", dict(Values=[mes("Montant payé")])),
        ("card", 792, 16, 240, 100, "Taux de règlement", dict(Values=[mes("Taux de règlement")])),
        ("slicer", 1048, 16, 208, 100, "Année", dict(Values=[col("dim_date", "annee")])),
        ("columnChart", 24, 136, 740, 280, "Sinistres déclarés par mois",
         dict(Category=[col("dim_date", "annee_mois")], Y=[mes("Nb sinistres")])),
        ("barChart", 780, 136, 476, 280, "Sinistres par statut",
         dict(Category=[col("fait_sinistre", "statut")], Y=[mes("Nb sinistres")])),
        ("barChart", 24, 432, 600, 270, "Sinistres par type de contrat",
         dict(Category=[col("dim_contrat", "type_contrat")], Y=[mes("Nb sinistres")])),
        ("barChart", 640, 432, 616, 270, "Montant payé par type de contrat",
         dict(Category=[col("dim_contrat", "type_contrat")], Y=[mes("Montant payé")])),
    ],
    "Agences et régions": [
        ("slicer", 24, 16, 300, 80, "Région", dict(Values=[col("dim_agence", "region_nom")])),
        ("slicer", 340, 16, 300, 80, "Année", dict(Values=[col("dim_date", "annee")])),
        ("barChart", 24, 112, 610, 290, "Sinistres par agence",
         dict(Category=[col("dim_agence", "agence_nom")], Y=[mes("Nb sinistres")])),
        ("barChart", 650, 112, 606, 290, "Montant estimé par agence",
         dict(Category=[col("dim_agence", "agence_nom")], Y=[mes("Montant estimé")])),
        ("tableEx", 24, 418, 1232, 284, "Détail par région et agence",
         dict(Values=[col("dim_agence", "region_nom"), col("dim_agence", "agence_nom"), mes("Nb sinistres"),
                      mes("Montant estimé"), mes("Montant payé"), mes("Taux de règlement")])),
    ],
    "Délais": [
        ("card", 24, 16, 300, 100, "Délai moyen de règlement (j)", dict(Values=[mes("Délai moyen de règlement (j)")])),
        ("card", 340, 16, 300, 100, "Délai moyen de déclaration (j)", dict(Values=[mes("Délai moyen de déclaration (j)")])),
        ("slicer", 656, 16, 300, 100, "Type de contrat", dict(Values=[col("dim_contrat", "type_contrat")])),
        ("barChart", 24, 136, 610, 280, "Délai de règlement par type de contrat",
         dict(Category=[col("dim_contrat", "type_contrat")], Y=[mes("Délai moyen de règlement (j)")])),
        ("barChart", 650, 136, 606, 280, "Délai de règlement par agence",
         dict(Category=[col("dim_agence", "agence_nom")], Y=[mes("Délai moyen de règlement (j)")])),
        ("lineChart", 24, 432, 1232, 270, "Sinistres réglés par mois (date de règlement)",
         dict(Category=[col("dim_date", "annee_mois")],
              Y=[mes("Nb sinistres réglés (par date de règlement)")])),
    ],
    "Clients et historique": [
        ("card", 24, 16, 300, 100, "Clients ayant déménagé", dict(Values=[mes("Nb clients ayant déménagé")])),
        ("barChart", 24, 136, 610, 300, "Sinistres par ville du client (à la date de déclaration)",
         dict(Category=[col("dim_client", "ville")], Y=[mes("Nb sinistres")])),
        ("barChart", 650, 136, 606, 300, "Coût moyen estimé par ville",
         dict(Category=[col("dim_client", "ville")], Y=[mes("Coût moyen estimé")])),
        ("tableEx", 24, 452, 1232, 250, "Versions de clients (SCD2), anciennes versions en premier",
         dict(Values=[col("dim_client", "client_id"), col("dim_client", "ville"), col("dim_client", "date_debut"),
                      col("dim_client", "date_fin"), col("dim_client", "est_actuel")],
              tri=(col("dim_client", "date_fin"), "Ascending"))),
    ],
}


def generer_rapport():
    shutil.rmtree(RAPPORT, ignore_errors=True)
    ecrire(RACINE / "Sinistres.pbip", json.dumps(
        {"version": "1.0", "artifacts": [{"report": {"path": "Sinistres.Report"}}], "settings": {"enableAutoRecovery": True}}, indent=2))
    ecrire(RAPPORT / "definition.pbir", json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
        "version": "4.0", "datasetReference": {"byPath": {"path": "../Sinistres.SemanticModel"}}}, indent=2))
    d = RAPPORT / "definition"
    ecrire(d / "version.json", json.dumps({"$schema": f"{S}/versionMetadata/1.0.0/schema.json", "version": "2.0.0"}, indent=2))
    ecrire(d / "report.json", json.dumps({
        "$schema": f"{S}/report/1.2.0/schema.json",
        "themeCollection": {"baseTheme": {"name": "CY24SU10", "reportVersionAtImport": "5.61", "type": "SharedResources"}},
        "layoutOptimization": "None",
        "resourcePackages": [{"name": "SharedResources", "type": "SharedResources",
                              "items": [{"name": "CY24SU10", "path": "BaseThemes/CY24SU10.json", "type": "BaseTheme"}]}],
        "settings": {"useStylableVisualContainerHeader": True, "defaultDrillFilterOtherVisuals": True,
                     "useDefaultAggregateDisplayName": True}}, indent=2))
    ids = []
    for nom_page, visuels in PAGES.items():
        pid = guid("page" + nom_page).replace("-", "")[:20]
        ids.append(pid)
        ecrire(d / "pages" / pid / "page.json", json.dumps({
            "$schema": f"{S}/page/1.3.0/schema.json", "name": pid, "displayName": nom_page,
            "displayOption": "FitToPage", "height": 720, "width": 1280}, indent=2, ensure_ascii=False))
        for i, (type_, x, y, w, h, titre, roles) in enumerate(visuels, 1):
            tri = roles.pop("tri", None)
            vid, corps = visuel(pid, i, type_, x, y, w, h, titre, tri=tri, **roles)
            ecrire(d / "pages" / pid / "visuals" / vid / "visual.json", json.dumps(corps, indent=2, ensure_ascii=False))
    ecrire(d / "pages" / "pages.json", json.dumps({
        "$schema": f"{S}/pagesMetadata/1.0.0/schema.json", "pageOrder": ids, "activePageName": ids[0]}, indent=2))


if __name__ == "__main__":
    if not (DONNEES / "fait_sinistre.parquet").exists():
        raise SystemExit("Lancer d'abord : docker compose --profile spark run --rm spark python pipelines/04_export_powerbi.py")
    generer_modele()
    generer_rapport()
    print("Projet généré : powerbi/Sinistres.pbip (modèle : 5 tables, 7 relations, "
          f"{len(MESURES)} mesures ; rapport : {len(PAGES)} pages)")
