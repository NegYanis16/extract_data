-- =============================================================================
-- Base CheckIt.AI : schéma physique (implémentation PostgreSQL du modèle conceptuel)
-- -----------------------------------------------------------------------------
-- Traduction de docs/04_schema_donnees.md :
--   1 entité conceptuelle  -> 1 table
--   1 relation 1..N        -> 1 clé étrangère côté « N »
--   1 règle de gestion     -> 1 contrainte (CHECK, UNIQUE, NOT NULL, FOREIGN KEY)
-- Les règles qui portent sur PLUSIEURS tables (R6, R7, R8) ne peuvent pas être des CHECK :
-- elles sont contrôlées par la vue checkit.violations_regles (fichier 03_vues.sql).
-- Les colonnes *_chiffre sont chiffrées par pgcrypto (pgp_sym_encrypt, AES-256) au chargement ;
-- la clé n'est JAMAIS stockée dans la base (elle vient du .env, côté Airflow).
--
-- Exécuté une seule fois, à la création du conteneur, par db/init/00_init_checkit.sh,
-- après 01_roles.sql (le rôle propriétaire doit exister).
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS checkit AUTHORIZATION checkit_owner;
SET search_path TO checkit;

-- Chiffrement des données sensibles : extension officielle pgcrypto, installée DANS le schéma
-- checkit (le schéma public n'est plus accessible, voir 01_roles.sql)
CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA checkit;

-- Les tables appartiennent au rôle propriétaire (sans connexion possible), pas au superutilisateur
SET ROLE checkit_owner;

-- -----------------------------------------------------------------------------
-- Entités de contexte (petites tables de référence)
-- -----------------------------------------------------------------------------
CREATE TABLE source_donnees (
    nom                 TEXT PRIMARY KEY,                              -- fakeddit, factcheck, rss
    type_source         TEXT NOT NULL CHECK (type_source IN ('dataset', 'api', 'rss')),
    methode_extraction  TEXT NOT NULL
);

CREATE TABLE editeur (
    nom   TEXT PRIMARY KEY,                                            -- lemonde.fr, reddit, bbc…
    role  TEXT NOT NULL CHECK (role IN ('media', 'fact_checker', 'communaute'))
);

CREATE TABLE verificateur (
    nom   TEXT PRIMARY KEY,                                            -- Factuel AFP, PolitiFact, Fakeddit…
    type  TEXT NOT NULL CHECK (type IN ('fact_checker', 'distant_supervision'))
);

-- Journal des chargements : 1 ligne = 1 exécution du DAG ETL (traçabilité, KPI de l'étape 5)
CREATE TABLE chargement (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id              TEXT NOT NULL UNIQUE,                          -- identifiant du run Airflow
    debut               TIMESTAMPTZ NOT NULL DEFAULT now(),
    fin                 TIMESTAMPTZ,
    statut              TEXT NOT NULL DEFAULT 'en_cours'
                        CHECK (statut IN ('en_cours', 'succes', 'echec')),
    nb_lignes_lues      INTEGER CHECK (nb_lignes_lues >= 0),
    nb_inserees         INTEGER CHECK (nb_inserees >= 0),
    nb_mises_a_jour     INTEGER CHECK (nb_mises_a_jour >= 0)
);

-- -----------------------------------------------------------------------------
-- IMAGE : entité à part entière (une même image peut illustrer plusieurs publications)
-- -----------------------------------------------------------------------------
CREATE TABLE image (
    url_image         TEXT PRIMARY KEY,
    -- Pas UNIQUE : deux URL différentes peuvent pointer vers le même fichier (même empreinte)
    empreinte         CHAR(64) CHECK (empreinte ~ '^[0-9a-f]{64}$'),
    chemin_local      TEXT,
    format            TEXT CHECK (format IN ('JPEG', 'PNG', 'WEBP', 'GIF')),
    largeur           INTEGER CHECK (largeur > 0),
    hauteur           INTEGER CHECK (hauteur > 0),
    ratio             NUMERIC(8, 3) CHECK (ratio > 0),
    nb_publications   INTEGER NOT NULL CHECK (nb_publications >= 1),
    statut            TEXT NOT NULL,                                   -- ok, http_404, page_http_403…
    valide            BOOLEAN NOT NULL,
    motif_invalidite  TEXT,
    -- R9 : une image valide mesure au moins 100 px de côté et illustre au plus 3 publications
    CONSTRAINT r9_image_valide CHECK (
        NOT valide OR (coalesce(largeur, 100) >= 100 AND coalesce(hauteur, 100) >= 100
                       AND nb_publications <= 3)),
    -- Une image invalide a toujours un motif, une image valide n'en a jamais
    CONSTRAINT motif_si_invalide CHECK ((valide AND motif_invalidite IS NULL)
                                        OR (NOT valide AND motif_invalidite IS NOT NULL))
);
CREATE INDEX idx_image_empreinte ON image (empreinte);   -- recherche des réutilisations d'image

-- -----------------------------------------------------------------------------
-- PUBLICATION : entité centrale
-- -----------------------------------------------------------------------------
CREATE TABLE publication (
    -- R1 : identifiant unique et titre obligatoire
    id                     TEXT PRIMARY KEY,                           -- <source>_<id d'origine>
    -- R2 : une et une seule source de données
    source                 TEXT NOT NULL REFERENCES source_donnees (nom),
    editeur                TEXT NOT NULL REFERENCES editeur (nom),
    -- R3 : au plus une image (clé étrangère simple, nullable)
    url_image              TEXT REFERENCES image (url_image),
    chargement_id          BIGINT NOT NULL REFERENCES chargement (id),  -- run qui l'a insérée

    url                    TEXT NOT NULL UNIQUE,
    domaine                TEXT NOT NULL,
    titre                  TEXT NOT NULL CHECK (length(trim(titre)) > 0),
    texte                  TEXT,
    texte_modele           TEXT NOT NULL CHECK (length(trim(texte_modele)) > 0),
    langue                 TEXT NOT NULL CHECK (langue IN ('fr', 'en')),

    -- Données personnelles CHIFFRÉES (pgcrypto, voir 02_securite.sql) :
    -- pseudos Reddit, noms des personnes à l'origine d'une affirmation
    auteur_chiffre             BYTEA,
    auteur_affirmation_chiffre BYTEA,

    date_publication       TIMESTAMPTZ NOT NULL,
    annee_publication      SMALLINT NOT NULL CHECK (annee_publication BETWEEN 1990 AND 2100),
    date_collecte          TIMESTAMPTZ NOT NULL,
    date_affirmation       TIMESTAMPTZ,

    -- Variables dérivées (étape 3)
    nb_mots_titre          INTEGER NOT NULL CHECK (nb_mots_titre >= 0),
    nb_caracteres_titre    INTEGER NOT NULL CHECK (nb_caracteres_titre >= 0),
    part_majuscules_titre  NUMERIC(5, 2) NOT NULL CHECK (part_majuscules_titre BETWEEN 0 AND 100),
    titre_court            BOOLEAN NOT NULL,
    est_multimodale        BOOLEAN NOT NULL,
    usage                  TEXT NOT NULL CHECK (usage IN ('entrainement', 'inference', 'exclu')),

    -- Attributs propres à une source
    subreddit              TEXT,                                       -- Fakeddit
    score                  INTEGER,                                    -- Fakeddit
    nb_commentaires        INTEGER CHECK (nb_commentaires >= 0),       -- Fakeddit
    ratio_votes            NUMERIC(4, 3) CHECK (ratio_votes BETWEEN 0 AND 1),
    flux                   TEXT,                                       -- RSS

    charge_le              TIMESTAMPTZ NOT NULL DEFAULT now(),
    mis_a_jour_le          TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- R7 (partie mono-table) : une publication RSS n'est jamais destinée à l'entraînement
    CONSTRAINT r7_rss_inference CHECK (source <> 'rss' OR usage = 'inference'),
    -- R8 (partie mono-table) : une publication multimodale a obligatoirement une image
    CONSTRAINT r8_multimodale_a_image CHECK (NOT est_multimodale OR url_image IS NOT NULL)
);
CREATE INDEX idx_publication_selection ON publication (usage, est_multimodale);
CREATE INDEX idx_publication_url_image ON publication (url_image);

-- -----------------------------------------------------------------------------
-- VERDICT : 0..1 par publication (la clé primaire EST la clé étrangère -> R3)
-- -----------------------------------------------------------------------------
CREATE TABLE verdict (
    publication_id     TEXT PRIMARY KEY REFERENCES publication (id) ON DELETE CASCADE,
    verificateur       TEXT NOT NULL REFERENCES verificateur (nom),
    -- R11 : verdict d'origine conservé à l'identique
    verdict_original   TEXT NOT NULL,
    -- R5 : la classe fine appartient à la liste des 10 classes déclarées
    classe_fine        TEXT NOT NULL CHECK (classe_fine IN (
                           'vrai', 'faux', 'trompeur', 'contenu_manipule', 'genere_ia', 'satire',
                           'usurpation', 'fausse_connexion', 'incertain', 'non_reconnu')),
    -- R4 : le label binaire ne prend que les valeurs vrai ou faux
    label_binaire      TEXT CHECK (label_binaire IN ('vrai', 'faux')),
    label_binaire_num  SMALLINT CHECK (label_binaire_num IN (0, 1)),
    origine_label      TEXT NOT NULL CHECK (origine_label IN ('fact_checker', 'distant_supervision')),
    fiabilite_label    TEXT NOT NULL CHECK (fiabilite_label IN ('elevee', 'moyenne')),
    -- Cohérence des deux formes du label : 'faux' <=> 1, 'vrai' <=> 0, absentes ensemble
    CONSTRAINT label_coherent CHECK (
        (label_binaire IS NULL AND label_binaire_num IS NULL)
        OR (label_binaire = 'faux' AND label_binaire_num = 1)
        OR (label_binaire = 'vrai' AND label_binaire_num = 0))
);

RESET ROLE;
