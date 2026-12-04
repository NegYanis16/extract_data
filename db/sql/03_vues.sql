-- =============================================================================
-- Base CheckIt.AI : vues
-- -----------------------------------------------------------------------------
-- 1. dataset_entrainement : la table « à plat » attendue par les outils de ML
--    (1 ligne = 1 exemple), SANS les champs interdits en entrée (docs/04, section 5.3)
--    ni les données personnelles. C'est la SEULE chose que ml_reader peut lire.
-- 2. dataset_inference    : les articles d'actualité récents (RSS), sans label.
-- 3. violations_regles    : règles de gestion portant sur plusieurs tables ; doit être VIDE.
-- =============================================================================

SET search_path TO checkit;
SET ROLE checkit_owner;

-- -----------------------------------------------------------------------------
-- Sélection des données d'entraînement : usage = entrainement ET est_multimodale
-- -----------------------------------------------------------------------------
CREATE VIEW dataset_entrainement AS
SELECT
    p.id,
    -- Entrées du modèle
    p.texte_modele,                              -- entrée NLP (sans la réponse du fact-checker)
    i.chemin_local      AS image_chemin,         -- entrée vision (image téléchargée)
    i.url_image,
    -- Variables explicatives complémentaires
    p.part_majuscules_titre,
    p.nb_mots_titre,
    p.nb_caracteres_titre,
    i.ratio             AS ratio_image,
    p.score,
    p.nb_commentaires,
    p.ratio_votes,
    -- Cible
    v.label_binaire_num,                         -- 1 = faux, 0 = vrai
    v.label_binaire,
    -- Pondération et découpage train / validation / test (PAS des entrées du modèle)
    v.fiabilite_label,
    p.langue,
    p.annee_publication,
    p.source                                     -- uniquement pour évaluer par source
FROM publication p
JOIN verdict v ON v.publication_id = p.id
JOIN image   i ON i.url_image = p.url_image
WHERE p.usage = 'entrainement'
  AND p.est_multimodale
  AND i.valide;

CREATE VIEW dataset_inference AS
SELECT p.id, p.texte_modele, i.chemin_local AS image_chemin, i.url_image,
       p.langue, p.date_publication, p.flux
FROM publication p
LEFT JOIN image i ON i.url_image = p.url_image AND i.valide
WHERE p.usage = 'inference';

-- -----------------------------------------------------------------------------
-- Règles inter-tables : chaque ligne renvoyée est une violation (le DAG échoue si > 0)
-- -----------------------------------------------------------------------------
CREATE VIEW violations_regles AS
-- R6 : entraînement <=> la publication a un label binaire
SELECT 'R6' AS regle, p.id AS publication_id,
       'usage entrainement sans label binaire' AS detail
FROM publication p LEFT JOIN verdict v ON v.publication_id = p.id
WHERE p.usage = 'entrainement' AND v.label_binaire IS NULL
UNION ALL
SELECT 'R6', p.id, 'label binaire présent mais usage ' || p.usage
FROM publication p JOIN verdict v ON v.publication_id = p.id
WHERE v.label_binaire IS NOT NULL AND p.usage <> 'entrainement'
UNION ALL
-- R7 : une publication RSS n'a jamais de verdict
SELECT 'R7', p.id, 'publication RSS avec un verdict'
FROM publication p JOIN verdict v ON v.publication_id = p.id
WHERE p.source = 'rss'
UNION ALL
-- R8 : une publication multimodale a une image VALIDE
SELECT 'R8', p.id, 'publication multimodale avec une image invalide'
FROM publication p JOIN image i ON i.url_image = p.url_image
WHERE p.est_multimodale AND NOT i.valide;

RESET ROLE;
