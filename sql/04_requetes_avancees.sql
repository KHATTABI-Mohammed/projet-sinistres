-- Étape 8 (2/2) : requêtes avancées sur la base source (lecture seule, rien n'est modifié).
USE assurance_src;
GO

-- =============================================================== A. CTE récursive : la hiérarchie des agences
-- Une région (agence_parent_id NULL) contient des agences. La CTE descend de la région vers ses agences.
PRINT '--- A. Hiérarchie des agences';
WITH hierarchie AS (
    SELECT agence_id, nom, agence_parent_id,
           0 AS niveau,
           CAST(nom AS VARCHAR(400)) AS chemin
    FROM   dbo.agence
    WHERE  agence_parent_id IS NULL                       -- point de départ : les régions
    UNION ALL
    SELECT a.agence_id, a.nom, a.agence_parent_id,
           h.niveau + 1,
           CAST(h.chemin + ' > ' + a.nom AS VARCHAR(400))
    FROM   dbo.agence a
    JOIN   hierarchie h ON a.agence_parent_id = h.agence_id   -- on descend d'un niveau à chaque tour
)
SELECT   REPLICATE('    ', niveau) + nom AS arbre, niveau, chemin
FROM     hierarchie
ORDER BY chemin;
GO

-- Même CTE, utilisée pour AGRÉGER vers le haut : nombre de clients et de sinistres par région
PRINT '--- A bis. Clients et sinistres par région (agrégation à travers la hiérarchie)';
WITH hierarchie AS (
    SELECT agence_id, agence_id AS region_id FROM dbo.agence WHERE agence_parent_id IS NULL
    UNION ALL
    SELECT a.agence_id, h.region_id
    FROM   dbo.agence a JOIN hierarchie h ON a.agence_parent_id = h.agence_id
)
SELECT   r.nom AS region,
         COUNT(DISTINCT c.client_id)   AS clients,
         COUNT(DISTINCT s.sinistre_id) AS sinistres
FROM     hierarchie h
JOIN     dbo.agence r ON r.agence_id = h.region_id
LEFT JOIN dbo.client   c  ON c.agence_id  = h.agence_id
LEFT JOIN dbo.contrat  co ON co.client_id = c.client_id
LEFT JOIN dbo.sinistre s  ON s.contrat_id = co.contrat_id
GROUP BY r.nom
ORDER BY r.nom;
GO

-- =============================================================== B. Quatre requêtes de contrôle
-- Chacune doit idéalement renvoyer 0 ligne, ou des lignes qu'on sait expliquer (anomalies volontaires du jeu de test).

PRINT '--- B1. Clients sans aucun contrat (NOT EXISTS)';
SELECT COUNT(*) AS clients_sans_contrat
FROM   dbo.client c
WHERE  NOT EXISTS (SELECT 1 FROM dbo.contrat co WHERE co.client_id = c.client_id);
-- exemples (le client 10 est volontairement sans contrat dans le jeu de test ; le simulateur en crée d'autres)
SELECT TOP 5 c.client_id, c.nom, c.ville
FROM   dbo.client c
WHERE  NOT EXISTS (SELECT 1 FROM dbo.contrat co WHERE co.client_id = c.client_id)
ORDER BY c.client_id;
GO

PRINT '--- B2. Sinistres payés au-delà du montant estimé';
SELECT s.sinistre_id, s.statut, s.montant_estime, SUM(p.montant) AS total_paye
FROM   dbo.sinistre s
JOIN   dbo.paiement p ON p.sinistre_id = s.sinistre_id
GROUP BY s.sinistre_id, s.statut, s.montant_estime
HAVING SUM(p.montant) > s.montant_estime;
GO

PRINT '--- B3. Incohérences de dates ou de statut sur les sinistres';
SELECT sinistre_id, statut, date_survenance, date_declaration, date_reglement,
       CASE WHEN date_declaration < date_survenance                THEN 'déclaré avant d''avoir eu lieu'
            WHEN date_reglement   < date_declaration               THEN 'réglé avant d''être déclaré'
            WHEN statut = 'REGLE' AND date_reglement IS NULL       THEN 'statut REGLE sans date de règlement'
            WHEN statut <> 'REGLE' AND date_reglement IS NOT NULL  THEN 'date de règlement sans statut REGLE'
       END AS anomalie
FROM   dbo.sinistre
WHERE  date_declaration < date_survenance
   OR  date_reglement   < date_declaration
   OR (statut = 'REGLE'  AND date_reglement IS NULL)
   OR (statut <> 'REGLE' AND date_reglement IS NOT NULL);
GO

PRINT '--- B4. Clients dont l''e-mail est partagé avec un autre client (doublons possibles)';
SELECT TOP 10 email, COUNT(*) AS nb_clients, STRING_AGG(CAST(client_id AS VARCHAR(10)), ', ') AS client_ids
FROM   dbo.client
WHERE  email IS NOT NULL
GROUP BY email
HAVING COUNT(*) > 1
ORDER BY email;   -- (les 10 premiers : le générateur de données produit des e-mails en double)
GO

-- =============================================================== C. Fonctions de fenêtre
PRINT '--- C. Les 2 plus gros sinistres de chaque agence (ROW_NUMBER) et écart à la moyenne de l''agence';
WITH classement AS (
    SELECT c.agence_id, s.sinistre_id, s.montant_estime,
           ROW_NUMBER() OVER (PARTITION BY c.agence_id ORDER BY s.montant_estime DESC) AS rang,
           AVG(s.montant_estime) OVER (PARTITION BY c.agence_id) AS moyenne_agence
    FROM   dbo.sinistre s
    JOIN   dbo.contrat co ON co.contrat_id = s.contrat_id
    JOIN   dbo.client  c  ON c.client_id   = co.client_id
    WHERE  s.montant_estime IS NOT NULL AND s.montant_estime >= 0
)
SELECT agence_id, rang, sinistre_id, montant_estime,
       CAST(montant_estime - moyenne_agence AS DECIMAL(12,2)) AS ecart_moyenne
FROM   classement
WHERE  rang <= 2
ORDER BY agence_id, rang;
GO
