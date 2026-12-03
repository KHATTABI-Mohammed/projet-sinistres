-- Étape 8 (1/2) : exposer les données sans exposer les données personnelles.
-- Principe : on interdit l'accès aux tables, on n'autorise qu'une VUE qui ne contient ni nom ni e-mail.
-- Relançable (DROP IF EXISTS partout).
USE assurance_src;
GO

-- ---------------------------------------------------------------- La vue
-- Pas de nom, pas d'e-mail, pas de montant des paiements individuels : seulement ce dont un analyste a besoin.
CREATE OR ALTER VIEW dbo.v_sinistre_analyse AS
SELECT  s.sinistre_id,
        s.statut,
        s.date_survenance,
        s.date_declaration,
        s.date_reglement,
        s.montant_estime,
        co.type_contrat,
        c.ville,
        c.agence_id
FROM    dbo.sinistre s
JOIN    dbo.contrat  co ON co.contrat_id = s.contrat_id
JOIN    dbo.client   c  ON c.client_id   = co.client_id;
GO

-- ---------------------------------------------------------------- Un rôle et un utilisateur de test
IF DATABASE_PRINCIPAL_ID('analyste_test') IS NOT NULL DROP USER analyste_test;
IF DATABASE_PRINCIPAL_ID('role_analyste') IS NOT NULL DROP ROLE role_analyste;
GO
CREATE ROLE role_analyste;
CREATE USER analyste_test WITHOUT LOGIN;        -- utilisateur sans connexion : sert uniquement à tester avec EXECUTE AS
ALTER ROLE role_analyste ADD MEMBER analyste_test;

-- DENY gagne toujours sur GRANT : même si on ajoute un droit large plus tard, ces tables restent fermées
DENY SELECT ON dbo.client   TO role_analyste;
DENY SELECT ON dbo.paiement TO role_analyste;
DENY SELECT ON dbo.contrat  TO role_analyste;
DENY SELECT ON dbo.sinistre TO role_analyste;
GRANT SELECT ON dbo.v_sinistre_analyse TO role_analyste;
GO

-- ---------------------------------------------------------------- Test : EXECUTE AS
PRINT '--- Test 1 : lecture directe de dbo.client (doit être REFUSÉE)';
EXECUTE AS USER = 'analyste_test';
BEGIN TRY
    SELECT TOP 1 nom, email FROM dbo.client;
    PRINT 'PROBLÈME : la lecture a réussi !';
END TRY
BEGIN CATCH
    PRINT 'Refusé comme prévu : ' + ERROR_MESSAGE();
END CATCH;
REVERT;
GO

PRINT '--- Test 2 : lecture de la vue (doit RÉUSSIR, sans nom ni e-mail)';
EXECUTE AS USER = 'analyste_test';
SELECT TOP 5 * FROM dbo.v_sinistre_analyse ORDER BY sinistre_id;
-- La vue lit des tables interdites à l'analyste : cela marche grâce au « chaînage de propriétés »
-- (la vue et les tables appartiennent au même propriétaire dbo, donc SQL Server ne revérifie pas les droits en dessous).
REVERT;
GO

PRINT '--- Test 3 : la vue ne contient pas de colonne personnelle';
SELECT COUNT(*) AS colonnes_personnelles   -- doit valoir 0
FROM   sys.columns
WHERE  object_id = OBJECT_ID('dbo.v_sinistre_analyse') AND name IN ('nom', 'email');
GO
