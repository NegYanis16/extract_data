-- =============================================================================
-- Base CheckIt.AI : droits d'accès (moindre privilège)
-- -----------------------------------------------------------------------------
--                     tables                         vues         chiffrer   déchiffrer
--   etl_writer        SELECT, INSERT, UPDATE         SELECT       oui        NON
--                     (ni DELETE, ni DROP, ni ALTER)
--   ml_reader         AUCUN accès                    dataset_*    non        NON
--
-- Personne d'autre que l'administrateur ne peut déchiffrer, et il lui faut en plus la clé,
-- qui n'est pas dans la base.
-- =============================================================================

SET search_path TO checkit;

-- Accès au schéma (sans droit d'y créer des objets : pas de CREATE)
GRANT USAGE ON SCHEMA checkit TO etl_writer, ml_reader;

-- --- etl_writer : le DAG charge et met à jour (upsert), il ne supprime ni ne modifie la structure
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA checkit TO etl_writer;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA checkit TO etl_writer;

-- --- ml_reader : uniquement les vues « jeu de données », jamais les tables
-- (les tables contiennent les données personnelles chiffrées et les champs interdits au modèle)
GRANT SELECT ON dataset_entrainement, dataset_inference TO ml_reader;
-- « ALL TABLES » inclut aussi les VUES : on ne laisse à etl_writer que la lecture des vues
REVOKE INSERT, UPDATE ON dataset_entrainement, dataset_inference, violations_regles FROM etl_writer;

-- --- Fonctions de chiffrement : PostgreSQL donne par défaut EXECUTE à tout le monde (PUBLIC).
-- On retire ce droit sur toutes les fonctions pgcrypto, puis on n'autorise que le chiffrement
-- à etl_writer. Le DÉCHIFFREMENT (pgp_sym_decrypt) n'est accordé à aucun rôle applicatif.
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA checkit FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pgp_sym_encrypt(text, text, text) TO etl_writer;
GRANT EXECUTE ON FUNCTION pgp_sym_encrypt(text, text) TO etl_writer;

-- Schéma par défaut des rôles applicatifs (évite d'écrire checkit. devant chaque table)
ALTER ROLE etl_writer SET search_path = checkit;
ALTER ROLE ml_reader  SET search_path = checkit;
