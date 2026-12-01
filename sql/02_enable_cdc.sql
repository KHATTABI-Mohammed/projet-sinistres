-- Étape 3 (partie SQL Server) : activer le CDC et créer la table de contrôle (watermark LSN).
-- Relançable : on n'active une table que si elle n'est pas déjà suivie.
USE assurance_src;
GO

-- 1) Activer le CDC sur la base (crée le schéma cdc et les jobs SQL Server Agent de capture et de nettoyage)
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = 'assurance_src' AND is_cdc_enabled = 1)
    EXEC sys.sp_cdc_enable_db;
GO

-- 2) Activer le CDC table par table (les tables créées après coup ne sont PAS suivies automatiquement)
DECLARE @t TABLE (nom SYSNAME);
INSERT INTO @t VALUES ('client'), ('contrat'), ('sinistre'), ('paiement');

DECLARE @nom SYSNAME;
DECLARE c CURSOR LOCAL FAST_FORWARD FOR SELECT nom FROM @t;
OPEN c; FETCH NEXT FROM c INTO @nom;
WHILE @@FETCH_STATUS = 0
BEGIN
    IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = @nom AND SCHEMA_NAME(schema_id) = 'dbo' AND is_tracked_by_cdc = 1)
        EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = @nom, @role_name = NULL;
    FETCH NEXT FROM c INTO @nom;
END
CLOSE c; DEALLOCATE c;
GO

-- 3) Table de contrôle : jusqu'où a-t-on déjà lu le journal CDC, pour chaque table ?
--    Le LSN joue le rôle de la colonne updated_at d'un watermark classique, mais il voit aussi les DELETE.
IF OBJECT_ID('dbo.etl_watermark') IS NULL
BEGIN
    CREATE TABLE dbo.etl_watermark (
        table_name VARCHAR(100) PRIMARY KEY,
        last_lsn   BINARY(10) NULL
    );
    INSERT INTO dbo.etl_watermark VALUES ('client', NULL), ('contrat', NULL), ('sinistre', NULL), ('paiement', NULL);
END
GO

-- Contrôle : les 4 tables doivent apparaître comme suivies
SELECT name AS table_suivie, is_tracked_by_cdc FROM sys.tables WHERE is_tracked_by_cdc = 1 ORDER BY name;
GO
