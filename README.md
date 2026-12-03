# Suivi des sinistres d'assurance : de la base OLTP au modèle d'analyse

> Mini-plateforme data d'assureur de bout en bout : **SQL Server (OLTP + CDC)** → **lakehouse Delta Lake (Bronze / Silver / Gold)** en local avec Spark → Power BI.
> **Toutes les données sont fictives, générées par un simulateur.**

Le projet répond à une question simple : *comment faire passer les changements d'une base de gestion (sinistres, clients, paiements) vers une couche d'analyse fiable, sans tout recopier à chaque fois, sans doublons, et en gardant l'historique ?*

## Architecture

```mermaid
flowchart LR
    SIM[Simulateur<br/>Python + Faker] --> SRC[(SQL Server 2022<br/>assurance_src)]
    SRC -- "CDC (journal des changements)" --> EXT[Extraction<br/>watermark LSN]
    EXT -- Parquet --> LND[landing/]
    LND -- "Spark Structured Streaming<br/>(checkpoint)" --> BRZ[(Bronze<br/>Delta, append-only)]
    BRZ -- "MERGE + qualité<br/>(lsn le plus récent gagne)" --> SLV[(Silver<br/>Delta, CDF activé)]
    BRZ -. "lignes invalides" .-> QRT[(Quarantaine)]
    SLV -- "Change Data Feed" --> GLD[(Gold<br/>schéma en étoile, SCD2)]
    GLD --> PBI[Power BI]
    ORC{{run_pipeline.py<br/>trace dans dbo.pipeline_runs}} -.-> EXT
    ORC -.-> BRZ
    ORC -.-> SLV
    ORC -.-> GLD
```

| Couche | Rôle | Techniques |
|---|---|---|
| **Source** | Base transactionnelle : agence, client, contrat, sinistre, paiement | SQL Server, contraintes, données avec anomalies volontaires |
| **CDC** | Journal automatique des insertions, modifications et suppressions | `sp_cdc_enable_table`, LSN |
| **Bronze** | Copie brute de tous les changements, jamais modifiée | Parquet → Delta, append-only |
| **Silver** | État courant propre : 1 ligne par clé | MERGE idempotent, règles de qualité, quarantaine |
| **Gold** | Modèle en étoile prêt pour l'analyse | SCD2, clés de substitution, lecture du CDF |

### Le schéma en étoile (Gold)

```
                  dim_date (4 rôles : survenance, déclaration, expertise, règlement)
                       │
dim_client ─────── fait_sinistre ─────── dim_contrat
 (SCD2)                │
                  dim_agence (région + agence aplaties)
```

- **Grain** : une ligne par sinistre, mise à jour au fil de sa vie (snapshot cumulatif).
- **`dim_client` en SCD2** : si un client déménage, on ferme sa version (`date_fin`) et on en ouvre une nouvelle. Un sinistre déclaré avant le déménagement reste rattaché à l'ancienne ville.
- **`dim_date`** contient un membre `-1` « Non encore » : un sinistre non réglé ne perd aucune ligne dans les jointures.
- Schéma de la source : [docs/schema_relationnel.svg](docs/schema_relationnel.svg).

## Les décisions importantes (et pourquoi)

| Décision | Pourquoi |
|---|---|
| **Watermark = LSN**, mis à jour *après* l'écriture réussie | Si l'extraction plante, on relit la même plage au lieu de perdre des changements. |
| **LSN figé avant l'extraction** | Les changements qui arrivent pendant la lecture sont pris au tour suivant, jamais à moitié. |
| **Fichier nommé d'après le LSN de début** | Relancer la même plage écrase le fichier : pas de doublon. |
| **Instantané au premier passage** | Le CDC ne connaît que les changements postérieurs à son activation. |
| **MERGE avec `s.lsn > t.lsn`** dans Silver | Rejouer un vieux changement n'écrase jamais une version plus récente. |
| **Quarantaine plutôt que suppression** | Une ligne invalide est conservée avec son motif de rejet, pas perdue silencieusement. |
| **CDF seulement de Silver vers Gold** | Silver est modifiée et supprimée, donc il faut savoir *quelles lignes* ont changé. Bronze est en append-only : un simple flux suffit. |
| **`dim_client` recalculé depuis Bronze pour les clients touchés** | Le CDF de Silver dit *quels* clients ont changé ; Bronze, qui garde chaque changement, dit *comment*. Gold (SCD2 compris) se reconstruit ainsi à l'identique, avec une clé `client_sk` déterministe (`client_id × 100 + n° de version`). Un premier essai basé sur le seul CDF de Silver perdait les déménagements en cas de reconstruction : le test 3 l'a révélé. |
| **Gold recalcule les lignes touchées** | Le CDF dit *quoi* recalculer, pas *comment* : un paiement tardif met à jour `montant_paye` même si le sinistre n'a pas bougé. |
| **Types DECIMAL exacts copiés de la source** | pandas déduisait `decimal(7,2)` d'après les valeurs vues : un grand montant plus tard aurait cassé le chargement. |
| **Spark + Delta en local (Docker)** | Gratuit, reproductible, aucune carte bancaire ni compte cloud. |

## Trois marqueurs de progression

Chaque étape ne traite que le **nouveau**, grâce à son propre marqueur :

| Étape | Marqueur | Stocké dans |
|---|---|---|
| Source → Bronze | LSN (watermark) | `dbo.etl_watermark` |
| Landing → Bronze, Bronze → Silver | checkpoint Spark | `lakehouse/_checkpoints/` |
| Silver → Gold | dernière version Delta lue | `lakehouse/gold/_etat_cdf` |

## Avancement
- [x] Étape 0 : environnement et dépôt
- [x] Étape 1 : source OLTP SQL Server
- [x] Étape 2 : simulateur d'activité
- [x] Étape 3 : CDC et Bronze
- [x] Étape 4 : Silver et quarantaine
- [x] Étape 5 : Gold en étoile (SCD2, CDF)
- [x] Étape 7 (partie 1) : orchestrateur `run_pipeline.py` et table de suivi `dbo.pipeline_runs`
- [x] Étape 7 (partie 2) : tests d'idempotence (rerun à vide, panne dans Gold, reconstruction depuis Bronze) : tous OK
- [x] Étape 8 : SQL avancé (vue sécurisée avec DENY, CTE récursive, requêtes de contrôle, fonctions de fenêtre)
- [x] Étape 9 : Power BI (modèle en étoile, 10 mesures DAX, 4 pages de rapport)
- [x] Étape 10 : README et démo (captures du rapport à ajouter dans `docs/images/`)
- [ ] Étape 6 : streaming des déclarations (optionnel)

## Lancer le projet

Prérequis : Docker Desktop, Python 3.11, [ODBC Driver 18 pour SQL Server](https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server).

```powershell
copy .env.example .env                       # puis choisissez un mot de passe fort (MSSQL_SA_PASSWORD)
docker compose up -d                         # SQL Server + SQL Server Agent
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt

# 1. Base source puis CDC : les scripts SQL sont copiés dans le conteneur et exécutés avec sqlcmd
$pw = (Get-Content .env | Select-String '^MSSQL_SA_PASSWORD=').ToString().Split('=', 2)[1]
docker cp sql/01_source_oltp.sql sqlserver:/tmp/01_source_oltp.sql
docker exec sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P $pw -b -i /tmp/01_source_oltp.sql
docker cp sql/02_enable_cdc.sql sqlserver:/tmp/02_enable_cdc.sql
docker exec sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P $pw -b -i /tmp/02_enable_cdc.sql

# 2. Données de départ puis toute la chaîne (la 1re exécution construit l'image Spark : quelques minutes)
.venv\Scripts\python.exe simulateur\generer_donnees.py          # charge initiale, une seule fois
.venv\Scripts\python.exe pipelines\run_pipeline.py --simuler --export-powerbi
```

> Attention : `01_source_oltp.sql` **supprime et recrée** la base `assurance_src`. Ne le relancez pas une fois le CDC en service.
> Les scripts `sql/03_vues_securisees.sql` et `sql/04_requetes_avancees.sql` s'exécutent de la même façon (vue sécurisée avec `DENY`, requêtes avancées).

Le scénario de démonstration complet est dans **[docs/DEMO.md](docs/DEMO.md)**.

## Power BI

Power BI Desktop ne lit pas les tables Delta d'un dossier local : Gold est donc exporté en Parquet, puis un projet Power BI (format PBIP) est généré.

```powershell
.venv\Scripts\python.exe pipelines\run_pipeline.py --export-powerbi      # ou : docker compose --profile spark run --rm spark python pipelines/04_export_powerbi.py
.venv\Scripts\python.exe powerbi\generer_projet.py                       # crée powerbi/Sinistres.pbip
# ouvrir powerbi\Sinistres.pbip dans Power BI Desktop, puis « Actualiser »
```

- **Modèle** : les 5 tables de Gold, 7 relations. La date de déclaration est la relation active ; survenance, expertise et règlement sont des relations inactives activées par `USERELATIONSHIP` dans les mesures (rôles de la dimension date).
- **10 mesures DAX** : nombre de sinistres, montants estimé et payé, taux de règlement, délais moyens, coût moyen, sinistres réglés ou survenus par leur date propre, clients ayant déménagé.
- **4 pages** : vue d'ensemble, agences et régions, délais, clients et historique (SCD2 : un sinistre est rattaché à la ville du client *au moment de la déclaration*).
- Le projet généré et les Parquet ne sont pas versionnés (le chemin du dossier de données est local) : les deux scripts suffisent à les recréer.

## Organisation du dépôt

```
sql/                 scripts SQL : base source, CDC, vue sécurisée (DENY), requêtes avancées
simulateur/          génération de données et simulation d'activité quotidienne
pipelines/           extraction CDC, Bronze, Silver, Gold, orchestrateur, règles de qualité
powerbi/             export de Gold et générateur du projet Power BI (modèle, mesures, pages)
tests/               contrôles d'intégrité Gold, tests d'idempotence, démonstrations
docs/                schéma relationnel, guide de démonstration
docker/              image Spark (Python + Java + PySpark + Delta)
```

## Contrôles et tests

| Script | Ce qu'il vérifie |
|---|---|
| `tests/verif_gold.py` | 11 contrôles d'intégrité du modèle en étoile (grain, une version actuelle par client, aucune clé orpheline, `montant_paye` = somme des paiements…) |
| `tests/inspecter_lakehouse.py` | quarantaine, rapport de qualité, time travel de Silver |
| `tests/demo_scd2.py` | clients qui ont déménagé et sinistres rattachés à chaque version |
| `tests/test_idempotence.py` | rerun à vide, rerun après une panne simulée dans Gold, reconstruction de Silver et Gold depuis Bronze seul : résultat identique (nombre de lignes et hachage du contenu) |

## Limites connues
- Les données sont fictives et de petite taille (≈ 21 000 sinistres) ; la logique est celle d'un volume plus grand, mais les performances n'ont pas été mesurées à grande échelle.
- Le CDC conserve ses changements 3 jours par défaut : si l'extraction ne tourne pas plus longtemps, le script s'arrête avec une erreur plutôt que de continuer avec des données incomplètes.
- Le traitement est par lots (pas du temps réel) ; le streaming est prévu à l'étape 6.
