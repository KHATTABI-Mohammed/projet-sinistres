# Démonstration : un changement dans la base arrive jusqu'au modèle d'analyse

Ce scénario se déroule en 8 étapes, de 10 à 15 minutes au total. Chaque étape montre une idée précise du projet.
Toutes les commandes se lancent depuis la racine du dépôt (PowerShell).

**Prérequis** : `docker compose up -d`, le conteneur `sqlserver` démarré, la charge initiale faite.

---

## 1. Voir l'état de départ
Dans VS Code ou Azure Data Studio, sur la base `assurance_src` :

```sql
SELECT COUNT(*) AS sinistres FROM dbo.sinistre;
SELECT table_name, last_lsn FROM dbo.etl_watermark;      -- jusqu'où l'extraction est arrivée
```
*À dire : le watermark est la mémoire de l'extraction. Il n'avance qu'après une écriture réussie.*

## 2. Faire vivre la base
```powershell
.venv\Scripts\python.exe simulateur\simuler_activite.py
```
Le simulateur ajoute des clients, des contrats et des sinistres, avance des dossiers, fait déménager des clients,
résilie des contrats, supprime quelques lignes, et insère **quelques lignes invalides volontairement**.

## 3. Voir ce que le CDC a enregistré (sans rien avoir codé)
```sql
SELECT __$operation, COUNT(*) AS n
FROM cdc.dbo_sinistre_CT GROUP BY __$operation;
-- 1 = suppression, 2 = insertion, 3 = avant modification, 4 = après modification
```
*À dire : SQL Server journalise tout seul chaque changement avec un LSN. On ne fait que le lire.*

## 4. Lancer toute la chaîne d'un coup
```powershell
.venv\Scripts\python.exe pipelines\run_pipeline.py
```
Enchaîne extraction → Bronze → Silver → Gold → contrôles, et **s'arrête à la première erreur**.
Chaque étape est tracée :
```sql
SELECT run_id, etape, statut, duree_s FROM dbo.pipeline_runs ORDER BY id DESC;
```

## 5. Regarder la qualité : la quarantaine
```powershell
docker compose --profile spark run --rm spark python tests/inspecter_lakehouse.py
```
Les lignes invalides (montant négatif, dates incohérentes…) ne sont ni perdues ni mélangées aux bonnes :
elles sont dans la quarantaine avec leur **motif de rejet**. On voit aussi le rapport de qualité et le *time travel* de Silver
(le même tableau à la version 0, 1, puis actuelle).

## 6. Voir l'historique des clients (SCD2)
```powershell
docker compose --profile spark run --rm spark python tests/demo_scd2.py
```
Un client qui a déménagé a **deux lignes** dans `dim_client` : l'ancienne ville (version fermée) et la nouvelle (version actuelle).
Ses anciens sinistres restent rattachés à l'ancienne ville.

## 7. Vérifier l'intégrité de Gold
```powershell
docker compose --profile spark run --rm spark python tests/verif_gold.py
```
11 contrôles : un sinistre par ligne, une seule version actuelle par client, aucune clé de date orpheline,
`montant_paye` égal à la somme des paiements.

## 8. Prouver l'idempotence
Relancer la chaîne **sans nouvelle donnée** ne doit rien changer :
```powershell
.venv\Scripts\python.exe pipelines\run_pipeline.py
```
Chaque étape affiche « rien de nouveau ». Pour les tests plus durs (panne en plein milieu de Gold, reconstruction
complète depuis Bronze) :
```powershell
.venv\Scripts\python.exe tests\test_idempotence.py      # plusieurs minutes
```

## 9. SQL avancé et sécurité (sur la base source)
Dans VS Code, exécuter `sql/03_vues_securisees.sql` : un utilisateur de test ne peut pas lire `dbo.client` (refusé), mais peut lire la vue
`dbo.v_sinistre_analyse`, qui ne contient ni nom ni e-mail. Puis `sql/04_requetes_avancees.sql` : arbre des agences (CTE récursive),
requêtes de contrôle de la qualité des données et classement par agence (fonctions de fenêtre).

## 10. Le rapport Power BI
```powershell
.venv\Scripts\python.exe pipelines\run_pipeline.py --export-powerbi
.venv\Scripts\python.exe powerbi\generer_projet.py
```
Ouvrir `powerbi\Sinistres.pbip`, cliquer sur **Actualiser**. Page « Clients et historique » : un client qui a déménagé
apparaît avec deux versions, et chaque sinistre est compté dans la ville où habitait le client le jour de la déclaration.

---

## Les trois phrases à retenir
1. **Le CDC** enregistre les changements dans la base source ; **le CDF** fait la même chose dans une table Delta. Les deux servent à ne traiter que ce qui a changé.
2. **Chaque étape a son marqueur** (LSN, checkpoint, version Delta) : relancer reprend là où l'on s'était arrêté, sans doublon.
3. **Bronze garde tout, brut** : Silver et Gold, historique des clients compris, se reconstruisent à l'identique depuis Bronze (test 3).
