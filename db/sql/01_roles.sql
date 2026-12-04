-- =============================================================================
-- Base CheckIt.AI : rôles et authentification
-- -----------------------------------------------------------------------------
-- Principe du MOINDRE PRIVILÈGE : chaque usage a son rôle, avec le minimum de droits.
--
--   Rôle            Connexion   Usage                               Droits (détail : 04_droits.sql)
--   checkit_owner   NON         propriétaire des tables             tous, mais personne ne se connecte avec
--   etl_writer      OUI         le DAG Airflow (chargement)         lecture / insertion / mise à jour
--   ml_reader       OUI         data scientists (entraînement)      lecture des VUES seulement
--
-- Le superutilisateur (POSTGRES_USER du conteneur) ne sert qu'à l'administration.
-- Authentification : mot de passe haché en SCRAM-SHA-256 (jamais stocké en clair),
-- imposée pour toute connexion réseau par POSTGRES_HOST_AUTH_METHOD (docker-compose.yaml).
--
-- Les mots de passe ne sont PAS écrits ici : ils viennent du fichier .env, passés par
-- 00_init_checkit.sh en variables psql (:'etl_password', :'ml_password').
-- =============================================================================

SET password_encryption = 'scram-sha-256';

CREATE ROLE checkit_owner NOLOGIN;

CREATE ROLE etl_writer LOGIN PASSWORD :'etl_password'
    CONNECTION LIMIT 10;                       -- évite qu'un bug sature la base de connexions

CREATE ROLE ml_reader LOGIN PASSWORD :'ml_password'
    CONNECTION LIMIT 5;

-- Par défaut PostgreSQL autorise TOUT rôle à se connecter à une base et à créer des objets
-- dans le schéma public : on retire ces droits implicites.
REVOKE ALL ON DATABASE checkit FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE checkit TO etl_writer, ml_reader;
