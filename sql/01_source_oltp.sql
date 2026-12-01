-- Étape 1 : base source OLTP (3NF) de l'assureur
-- Relançable : la base est supprimée puis recréée (à ne pas rejouer une fois le CDC en production).
USE master;
GO
IF DB_ID('assurance_src') IS NOT NULL
BEGIN
    ALTER DATABASE assurance_src SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
    DROP DATABASE assurance_src;
END
GO
CREATE DATABASE assurance_src;
GO
USE assurance_src;
GO

-- ---------------------------------------------------------------- Tables
CREATE TABLE dbo.agence (
    agence_id        INT PRIMARY KEY,
    nom              VARCHAR(100) NOT NULL,
    agence_parent_id INT NULL REFERENCES dbo.agence(agence_id)   -- NULL = région
);

CREATE TABLE dbo.client (
    client_id  INT IDENTITY PRIMARY KEY,
    nom        VARCHAR(100) NOT NULL,
    email      VARCHAR(150),
    ville      VARCHAR(80),
    agence_id  INT NOT NULL REFERENCES dbo.agence(agence_id),
    updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE dbo.contrat (
    contrat_id     INT IDENTITY PRIMARY KEY,
    client_id      INT NOT NULL REFERENCES dbo.client(client_id),
    type_contrat   VARCHAR(30) NOT NULL,   -- AUTO, HABITATION, SANTE
    prime_annuelle DECIMAL(10,2) NOT NULL,
    date_debut     DATE NOT NULL,
    statut         VARCHAR(20) NOT NULL,   -- ACTIF, RESILIE
    updated_at     DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE dbo.sinistre (
    sinistre_id      INT IDENTITY PRIMARY KEY,
    contrat_id       INT NOT NULL REFERENCES dbo.contrat(contrat_id),
    date_survenance  DATE NOT NULL,
    date_declaration DATE NOT NULL,
    date_expertise   DATE NULL,
    date_reglement   DATE NULL,
    statut           VARCHAR(20) NOT NULL, -- DECLARE, EXPERTISE, REGLE, REFUSE
    montant_estime   DECIMAL(12,2),
    updated_at       DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE dbo.paiement (
    paiement_id   INT IDENTITY PRIMARY KEY,
    sinistre_id   INT NOT NULL REFERENCES dbo.sinistre(sinistre_id),
    date_paiement DATE NOT NULL,
    montant       DECIMAL(12,2) NOT NULL
);
GO

-- ------------------------------------------------- Jeu de test (à la main)
-- 5 agences : 2 régions (1, 2) et 3 agences (3 Paris, 12 Lyon, 13 Grenoble)
INSERT INTO dbo.agence (agence_id, nom, agence_parent_id) VALUES
 (1,  'Ile-de-France',        NULL),
 (2,  'Auvergne-Rhone-Alpes', NULL),
 (3,  'Agence Paris',         1),
 (12, 'Agence Lyon',          2),
 (13, 'Agence Grenoble',      2);

-- 10 clients (le client 10 n'a volontairement aucun contrat : test NOT EXISTS, étape 8)
INSERT INTO dbo.client (nom, email, ville, agence_id) VALUES
 ('Martin Dupont',   'martin.dupont@example.com',  'Paris',    3),
 ('Sophie Bernard',  'sophie.bernard@example.com', 'Paris',    3),
 ('Karim Benali',    'karim.benali@example.com',   'Paris',    3),
 ('Claire Moreau',   'claire.moreau@example.com',  'Lyon',     12),
 ('Julien Petit',    'julien.petit@example.com',   'Lyon',     12),
 ('Amina Haddad',    'amina.haddad@example.com',   'Lyon',     12),
 ('Lucas Roux',      'lucas.roux@example.com',     'Grenoble', 13),
 ('Emma Fournier',   'emma.fournier@example.com',  'Grenoble', 13),
 ('Hugo Girard',     'hugo.girard@example.com',    'Paris',    3),
 ('Lea Lambert',     'lea.lambert@example.com',    'Paris',    3);

-- 15 contrats
INSERT INTO dbo.contrat (client_id, type_contrat, prime_annuelle, date_debut, statut) VALUES
 (1, 'AUTO',       650.00,  '2024-01-15', 'ACTIF'),
 (1, 'HABITATION', 420.00,  '2024-03-01', 'ACTIF'),
 (2, 'AUTO',       720.00,  '2023-06-10', 'ACTIF'),
 (3, 'SANTE',      980.00,  '2024-09-01', 'ACTIF'),
 (3, 'AUTO',       590.00,  '2025-01-20', 'RESILIE'),
 (4, 'HABITATION', 380.00,  '2023-11-05', 'ACTIF'),
 (5, 'AUTO',       810.00,  '2025-02-14', 'ACTIF'),
 (5, 'SANTE',      1100.00, '2025-02-14', 'ACTIF'),
 (6, 'HABITATION', 450.00,  '2024-07-07', 'ACTIF'),
 (6, 'AUTO',       670.00,  '2024-07-07', 'ACTIF'),
 (7, 'AUTO',       700.00,  '2025-05-01', 'ACTIF'),
 (7, 'HABITATION', 400.00,  '2025-05-01', 'RESILIE'),
 (8, 'SANTE',      1000.00, '2024-04-12', 'ACTIF'),
 (9, 'AUTO',       630.00,  '2025-08-30', 'ACTIF'),
 (9, 'HABITATION', 430.00,  '2025-08-30', 'ACTIF');

-- 20 sinistres : (contrat, survenance, déclaration, expertise, règlement, statut, montant estimé)
INSERT INTO dbo.sinistre
 (contrat_id, date_survenance, date_declaration, date_expertise, date_reglement, statut, montant_estime) VALUES
 (1,  '2026-01-05', '2026-01-07', '2026-01-15', '2026-02-01', 'REGLE',     2400.00),
 (1,  '2026-02-10', '2026-02-11', '2026-02-20', '2026-03-05', 'REGLE',     1800.00),
 (2,  '2026-02-14', '2026-02-16', '2026-02-25', '2026-03-20', 'REGLE',     5200.00),
 (3,  '2026-03-02', '2026-03-03', '2026-03-12', NULL,         'EXPERTISE', 3100.00),
 (3,  '2026-03-18', '2026-03-19', NULL,         NULL,         'DECLARE',   900.00),
 (4,  '2026-03-25', '2026-03-30', '2026-04-08', '2026-04-22', 'REGLE',     650.00),
 (6,  '2026-04-01', '2026-04-02', '2026-04-10', NULL,         'EXPERTISE', 7800.00),
 (6,  '2026-04-12', '2026-04-14', '2026-04-20', NULL,         'REFUSE',    1500.00),
 (7,  '2026-04-20', '2026-04-21', '2026-04-30', '2026-05-18', 'REGLE',     4300.00),
 (7,  '2026-05-02', '2026-05-03', NULL,         NULL,         'DECLARE',   2200.00),
 (8,  '2026-05-10', '2026-05-12', '2026-05-20', '2026-06-02', 'REGLE',     320.00),
 (9,  '2026-05-15', '2026-05-16', '2026-05-27', NULL,         'EXPERTISE', 9600.00),
 (10, '2026-06-01', '2026-06-02', '2026-06-09', '2026-06-25', 'REGLE',     1250.00),
 (10, '2026-06-14', '2026-06-15', NULL,         NULL,         'DECLARE',   2750.00),
 (11, '2026-06-20', '2026-06-22', '2026-07-01', '2026-07-15', 'REGLE',     3900.00),
 (13, '2026-07-02', '2026-07-03', '2026-07-10', NULL,         'REFUSE',    480.00),
 (14, '2026-07-18', '2026-07-19', '2026-07-28', NULL,         'EXPERTISE', 5600.00),
 (14, '2026-08-05', '2026-08-06', NULL,         NULL,         'DECLARE',   1100.00),
 (15, '2026-08-22', '2026-08-24', '2026-09-02', '2026-09-20', 'REGLE',     8400.00),
 (15, '2026-09-10', '2026-09-11', NULL,         NULL,         'DECLARE',   760.00);

-- Paiements : tous les sinistres REGLE (1,2,3,6,9,11,13,15,19) ont un paiement,
-- sauf le 11 : anomalie volontaire "réglé sans paiement" (requête de contrôle, étape 8)
INSERT INTO dbo.paiement (sinistre_id, date_paiement, montant) VALUES
 (1,  '2026-02-01', 2400.00),
 (2,  '2026-03-05', 1800.00),
 (3,  '2026-03-20', 3000.00),
 (3,  '2026-04-02', 2200.00),     -- règlement en deux versements
 (6,  '2026-04-22', 650.00),
 (9,  '2026-05-18', 4300.00),
 (13, '2026-06-25', 1250.00),
 (15, '2026-07-15', 3900.00),
 (19, '2026-09-20', 8400.00);
GO
