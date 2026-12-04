-- =============================================================================
-- Base CheckIt.AI : accès du MONITORING (étape 6, tableau de bord des KPI)
-- -----------------------------------------------------------------------------
-- Le tableau de bord n'a besoin que de CHIFFRES AGRÉGÉS (volumes, fraîcheur, violations,
-- taille de la base). Il ne lit donc AUCUNE table de données, seulement :
--   - la vue kpi_base                    : 1 ligne de compteurs globaux ;
--   - la vue kpi_publications_par_source : volumes par source et par usage ;
--   - la table chargement                : historique des runs (aucune donnée personnelle).
-- Les vues appartiennent à checkit_owner : elles lisent les tables avec SES droits,
-- monitoring_reader n'a jamais accès aux lignes elles-mêmes (ni aux auteurs chiffrés).
--
--   Rôle               Connexion   Tables                 Vues                   Écrire
--   monitoring_reader  OUI (3)     chargement (SELECT)    kpi_* (SELECT)         NON
--
-- Mot de passe : variable psql :'monitoring_password' (CHECKIT_MONITORING_PASSWORD du .env).
-- Sur une base DÉJÀ initialisée, ce fichier s'applique une fois à la main (voir docs/06).
-- =============================================================================

SET password_encryption = 'scram-sha-256';
CREATE ROLE monitoring_reader LOGIN PASSWORD :'monitoring_password'
    CONNECTION LIMIT 3;
GRANT CONNECT ON DATABASE checkit TO monitoring_reader;

SET search_path TO checkit;
SET ROLE checkit_owner;

-- Compteurs globaux de la base (1 seule ligne)
CREATE VIEW kpi_base AS
SELECT
    (SELECT count(*) FROM publication)                         AS publications,
    (SELECT count(*) FROM dataset_entrainement)                AS exemples_entrainement,
    (SELECT count(*) FROM dataset_inference)                   AS articles_inference,
    (SELECT count(*) FROM image WHERE valide)                  AS images_valides,
    (SELECT count(*) FROM violations_regles)                   AS violations_regles,
    (SELECT max(fin) FROM chargement WHERE statut = 'succes')  AS dernier_chargement_reussi,
    pg_database_size(current_database())                       AS taille_base_octets;

-- Volumes par source et par usage (graphique « d'où viennent les données »)
CREATE VIEW kpi_publications_par_source AS
SELECT p.source, p.usage, p.est_multimodale, v.label_binaire, count(*) AS publications
FROM publication p LEFT JOIN verdict v ON v.publication_id = p.id
GROUP BY p.source, p.usage, p.est_multimodale, v.label_binaire;

RESET ROLE;

GRANT USAGE ON SCHEMA checkit TO monitoring_reader;
GRANT SELECT ON chargement, kpi_base, kpi_publications_par_source TO monitoring_reader;
-- etl_writer a reçu SELECT sur « ALL TABLES » avant la création de ces vues : rien à retirer.
ALTER ROLE monitoring_reader SET search_path = checkit;
