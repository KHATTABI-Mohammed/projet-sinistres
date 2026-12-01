# Suivi des sinistres d'assurance : de la base OLTP au tableau de bord

> Mini-plateforme data d'assureur de bout en bout : SQL Server (OLTP + CDC) → lakehouse Delta (Bronze / Silver / Gold) sur Databricks → Power BI.
> **Données entièrement fictives, générées par un simulateur.**

## Stack
SQL Server 2022 (Docker) · Python 3.11 · Databricks Free Edition (Spark, Delta Lake, CDF, Structured Streaming) · Power BI Desktop

## Avancement
- [x] Étape 0 : environnement et dépôt
- [x] Étape 1 : source OLTP SQL Server
- [x] Étape 2 : simulateur d'activité
- [ ] Étape 3 : CDC et Bronze (CDC activé côté SQL Server ; reste l'extraction vers Bronze)
- [ ] Étape 4 : Silver et quarantaine
- [ ] Étape 5 : Gold en étoile (SCD2, CDF)
- [ ] Étape 6 : streaming des déclarations
- [ ] Étape 7 : orchestration et idempotence
- [ ] Étape 8 : SQL avancé
- [ ] Étape 9 : Power BI

## Lancer le projet
```bash
cp .env.example .env          # puis mettez votre mot de passe
docker compose up -d          # SQL Server + Agent
pip install -r requirements.txt
```
(La suite sera complétée étape par étape.)

## Simulateur (étape 2)
```bash
python -m venv .venv && .venv/Scripts/activate && pip install -r requirements.txt
python simulateur/generer_donnees.py     # charge initiale, une seule fois
python simulateur/simuler_activite.py    # une « journée » d'activité
```
