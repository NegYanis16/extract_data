# Schéma de données finalisé : modèle conceptuel

**Projet :** CheckIt.AI, détection automatique de désinformation multimodale
**Livrable :** 4, schéma de données finalisé
**Données décrites :** jeu de données produit par le pipeline de transformation (`data/processed/publications.parquet`)
**Date :** 20 novembre 2026

---

## Sommaire

1. [Objet et périmètre](#1-objet-et-périmètre)
2. [Modèle conceptuel des données](#2-modèle-conceptuel-des-données)
3. [Dictionnaire des entités et des attributs](#3-dictionnaire-des-entités-et-des-attributs)
4. [Règles de gestion (contraintes d'intégrité)](#4-règles-de-gestion-contraintes-dintégrité)
5. [Alignement sur l'usage IA](#5-alignement-sur-lusage-ia)
6. [Volumétrie](#6-volumétrie)
7. [Annexe : schéma physique (implémentation Parquet)](#7-annexe--schéma-physique-implémentation-parquet)

---

## 1. Objet et périmètre

Ce document décrit **la signification des données** collectées et transformées pour entraîner un détecteur de fake news multimodal (texte + image) : quelles sont les **entités** du domaine, leurs **attributs**, leurs **relations**, et **le rôle de chaque attribut dans le cas d'usage IA**.

### Modèle conceptuel ≠ schéma physique

| | Modèle conceptuel (**sections 2 à 6**) | Schéma physique (**annexe, section 7**) |
|---|---|---|
| Répond à | **Que** représentent les données ? | **Comment** sont-elles stockées ? |
| Vocabulaire | Métier : *Publication*, *Verdict*, « est illustrée par » | Technique : colonne, `int64`, `timestamp[us, UTC]`, fichier Parquet |
| Types | Conceptuels : Texte, Date-heure, Booléen, Catégorie | Physiques : `large_string`, `double`, `bool` |
| Liens entre entités | **Relations** nommées avec cardinalités | Clés, ou colonnes répétées dans une table unique |
| Dépend de la technologie | Non : resterait valable avec une base SQL, un fichier CSV ou un data lake | Oui : spécifique à Parquet / pandas |

Le modèle conceptuel est le **contrat de sens** partagé entre l'équipe data, les data scientists et le métier. Le schéma physique n'en est qu'**une implémentation possible**.

### Le cas d'usage IA

> **Classer une publication (texte + image) comme vraie ou fausse.**

- **Tâche principale :** classification binaire supervisée (cible : *label binaire*, 1 = faux) ;
- **Entrées :** le texte de la publication (traitement du langage, NLP) et son image (vision par ordinateur) ;
- **Tâche secondaire possible :** classification fine du type de désinformation (satire, contenu manipulé, image générée par IA…).

---

## 2. Modèle conceptuel des données

### 2.1 Vue d'ensemble : entités et relations

```mermaid
erDiagram
    SOURCE_DE_DONNEES ||--|{ PUBLICATION : "fournit"
    EDITEUR ||--o{ PUBLICATION : "publie ou rapporte"
    COLLECTE ||--o{ PUBLICATION : "collecte"
    IMAGE |o--|{ PUBLICATION : "illustre"
    PUBLICATION ||--o| VERDICT : "fait l'objet de"
    VERIFICATEUR ||--o{ VERDICT : "émet"
```

**Lecture des relations** (notation : `|` = exactement un, `o` = zéro, `{` = plusieurs) :

| Relation | Cardinalités | En langage métier |
|---|---|---|
| Source de données **fournit** Publication | 1 source → 1..N publications | Chaque publication provient d'une et une seule source (Fakeddit, API Fact Check, flux RSS) |
| Éditeur **publie ou rapporte** Publication | 1 éditeur → 0..N publications | Chaque publication a été diffusée par un média, une communauté (Reddit) ou rapportée par un fact-checker |
| Collecte **collecte** Publication | 1 collecte → 0..N publications | Chaque publication a été obtenue lors d'une exécution précise de l'extraction (traçabilité) |
| Image **illustre** Publication | 1 image → 1..N publications ; 1 publication → 0..1 image | Une publication a au plus une image ; une **même image peut illustrer plusieurs publications** (détectée par son empreinte) |
| Publication **fait l'objet de** Verdict | 1 publication → 0..1 verdict | Une publication a au plus un verdict ; les articles d'actualité (RSS) n'en ont pas |
| Vérificateur **émet** Verdict | 1 vérificateur → 0..N verdicts | Chaque verdict est attribué par un fact-checker (AFP, PolitiFact…) ou par la méthode de construction d'un dataset (supervision distante de Fakeddit) |

**Pourquoi l'image est une entité à part entière** (et non un simple attribut de la publication) : une même image peut être réutilisée par plusieurs publications, souvent pour des affirmations différentes. C'est précisément le mécanisme de l'**image sortie de son contexte**, cas le plus fréquent de désinformation multimodale. La modéliser à part rend cette réutilisation visible et mesurable (*nombre de publications par image*).

**Pourquoi le verdict est une entité à part entière** : il a ses propres attributs (verdict d'origine, classe, fiabilité) et son propre auteur (le vérificateur). Une publication peut exister sans verdict (actualité RSS), et deux verdicts d'origines différentes n'ont pas la même fiabilité.

### 2.2 Modèle détaillé : attributs et types conceptuels

```mermaid
erDiagram
    SOURCE_DE_DONNEES {
        Texte nom PK "fakeddit, factcheck, rss"
        Categorie type_source "dataset, API, flux RSS"
        Texte methode_extraction "téléchargement, API REST, RSS"
    }
    EDITEUR {
        Texte nom PK "lemonde.fr, politifact.com, reddit, bbc"
        Categorie role "média, fact-checker, communauté"
    }
    COLLECTE {
        DateHeure date_collecte PK "horodatage de l'extraction"
    }
    PUBLICATION {
        Identifiant identifiant PK "unique et stable"
        Texte titre "titre ou affirmation"
        Texte texte "chapô ou titre de la vérification"
        Texte texte_modele "texte donné au modèle NLP"
        Categorie langue "fr, en"
        Texte auteur "auteur ou compte"
        URL url "lien d'origine"
        Texte domaine "nom de domaine"
        DateHeure date_publication "UTC"
        Entier annee_publication "dérivé"
        Entier nb_mots_titre "dérivé"
        Entier nb_caracteres_titre "dérivé"
        Decimal part_majuscules_titre "pourcentage, dérivé"
        Booleen titre_court "2 mots ou moins"
        Booleen est_multimodale "texte et image associés"
        Categorie usage "entrainement, inference, exclu"
        Texte auteur_affirmation "Fact Check"
        DateHeure date_affirmation "Fact Check"
        Texte communaute "subreddit, Fakeddit"
        Entier score "Fakeddit"
        Entier nb_commentaires "Fakeddit"
        Decimal ratio_votes "Fakeddit"
        Texte flux "RSS"
    }
    IMAGE {
        URL url_image PK "lien de l'image"
        Texte empreinte "SHA-256 du contenu"
        Texte chemin_local "si téléchargée"
        Categorie format "JPEG, PNG, WEBP, GIF"
        Entier largeur "pixels"
        Entier hauteur "pixels"
        Decimal ratio "largeur sur hauteur"
        Entier nb_publications "publications illustrées"
        Categorie statut "résultat de la vérification"
        Booleen valide "exploitable"
        Categorie motif_invalidite "trop_petite, http_404, ..."
    }
    VERDICT {
        Texte verdict_original "tel que fourni par la source"
        Categorie classe_fine "10 classes"
        Categorie label_binaire "vrai, faux"
        Entier label_binaire_num "1 = faux, 0 = vrai"
        Categorie origine_label "fact-checker, supervision distante"
        Categorie fiabilite_label "élevée, moyenne"
    }
    VERIFICATEUR {
        Texte nom PK "Factuel AFP, PolitiFact, Fakeddit"
        Categorie type "fact-checker, supervision distante"
    }
    SOURCE_DE_DONNEES ||--|{ PUBLICATION : "fournit"
    EDITEUR ||--o{ PUBLICATION : "publie ou rapporte"
    COLLECTE ||--o{ PUBLICATION : "collecte"
    IMAGE |o--|{ PUBLICATION : "illustre"
    PUBLICATION ||--o| VERDICT : "fait l'objet de"
    VERIFICATEUR ||--o{ VERDICT : "émet"
```

> **PK** marque l'**identifiant** conceptuel de chaque entité (ce qui la distingue des autres), pas une clé primaire de base de données. Il n'y a volontairement **aucune clé étrangère** : dans un modèle conceptuel, les liens sont portés par les **relations** nommées, pas par des colonnes.

---

## 3. Dictionnaire des entités et des attributs

### Légende des rôles dans le cas d'usage IA

| Symbole | Rôle | Signification |
|---|---|---|
| 🎯 | **Cible** | Ce que le modèle doit prédire |
| 📝 | **Entrée NLP** | Texte donné au modèle de langage |
| 🖼️ | **Entrée vision** | Image donnée au modèle de vision |
| 🔧 | **Variable explicative** | Caractéristique utilisable en complément par le modèle |
| ⚖️ | **Sélection / qualité** | Sert à choisir les données d'entraînement ou à contrôler leur qualité |
| 📊 | **Analyse** | Sert à analyser les résultats et les biais, **pas** à entraîner |
| 🔍 | **Traçabilité** | Permet de remonter à l'origine de la donnée |
| ⛔ | **Interdit en entrée** | Révèlerait la réponse au modèle (fuite de données) |

### 3.1 PUBLICATION : entité centrale

Une publication est un contenu diffusé publiquement (article, post, affirmation) associant un texte et, éventuellement, une image.

| Attribut | Description | Type | Obligatoire | Rôle IA |
|---|---|---|---|---|
| **identifiant** | Identifiant unique et stable (`<source>_<identifiant d'origine>`) | Identifiant | Oui | 🔍 |
| titre | Titre de l'article ou du post ; pour Fact Check, **l'affirmation vérifiée** | Texte | Oui | 📝 (via texte_modele) |
| texte | Chapô (RSS) ou titre de l'article de vérification (Fact Check) ; absent pour Fakeddit | Texte | Non | ⛔ pour Fact Check (contient la réponse) ; 📝 pour RSS |
| **texte_modele** | Texte à donner au modèle : titre + texte, **sans** le texte de vérification pour Fact Check | Texte | Oui | **📝 Entrée NLP principale** |
| langue | Langue du contenu | Catégorie {fr, en} | Oui | 🔧 / 📊 (choix du modèle de langue) |
| auteur | Auteur, compte ou organisme | Texte | Non | 📊 |
| url | Lien vers la publication d'origine | URL | Oui | 🔍 |
| domaine | Nom de domaine de l'URL | Texte | Oui | ⛔ pour Fact Check (= le fact-checker) ; 📊 sinon |
| date_publication | Date de publication (ou, à défaut, de l'affirmation) en UTC | Date-heure | Oui | 📊 (biais temporel) |
| annee_publication | Année de publication | Entier | Oui | 📊 / ⚖️ (découpage temporel) |
| nb_mots_titre | Nombre de mots du titre | Entier | Oui | 🔧 |
| nb_caracteres_titre | Nombre de caractères du titre | Entier | Oui | 🔧 |
| part_majuscules_titre | Pourcentage de lettres en majuscules (indice de sensationnalisme) | Décimal [0-100] | Oui | 🔧 |
| titre_court | Titre de 2 mots ou moins (l'information est surtout dans l'image) | Booléen | Oui | ⚖️ |
| **est_multimodale** | Texte exploitable **et** image valide propre à la publication | Booléen | Oui | **⚖️ Sélection des données multimodales** |
| **usage** | Destination de la publication | Catégorie {entrainement, inference, exclu} | Oui | **⚖️ Sélection des données d'entraînement** |
| auteur_affirmation | Personne ou compte à l'origine de l'affirmation (Fact Check) | Texte | Non | 📊 |
| date_affirmation | Date de l'affirmation (Fact Check) | Date-heure | Non | 📊 |
| communaute | Subreddit d'origine (Fakeddit) | Texte | Non | ⛔ (le label Fakeddit est **déduit** du subreddit) |
| score, nb_commentaires, ratio_votes | Engagement sur Reddit (Fakeddit) | Entier / Décimal | Non | 🔧 (viralité) |
| flux | Flux RSS d'origine | Texte | Non | 🔍 |

### 3.2 IMAGE

Une image est un fichier visuel identifié par son URL, et par son empreinte quand elle est téléchargée.

| Attribut | Description | Type | Obligatoire | Rôle IA |
|---|---|---|---|---|
| **url_image** | Lien de l'image | URL | Oui | 🖼️ (source de l'entrée vision) |
| empreinte | Empreinte SHA-256 du contenu : deux URL, même empreinte = même image | Texte | Si téléchargée | ⚖️ (doublons, réutilisations) |
| chemin_local | Emplacement du fichier téléchargé | Texte | Si téléchargée | **🖼️ Entrée vision** |
| format | Format du fichier | Catégorie {JPEG, PNG, WEBP, GIF} | Si lisible | ⚖️ |
| largeur, hauteur | Dimensions en pixels | Entier | Si lisible | ⚖️ (taille minimale 100 px) |
| ratio | Largeur / hauteur | Décimal | Si valide | 🔧 |
| nb_publications | Nombre de publications illustrées par cette image | Entier | Oui | ⚖️ (> 3 : image générique) |
| statut | Résultat de la vérification du lien (`ok`, `http_404`, `page_http_403`, `image_generique`…) | Catégorie | Oui | ⚖️ / 📊 |
| **valide** | Image exploitable pour la publication | Booléen | Oui | **⚖️** |
| motif_invalidite | Raison du rejet (`trop_petite`, `image_partagee`, `http_404`…) | Catégorie | Si invalide | 📊 |

### 3.3 VERDICT

Un verdict est le jugement de véracité porté sur une publication.

| Attribut | Description | Type | Obligatoire | Rôle IA |
|---|---|---|---|---|
| verdict_original | Verdict tel que fourni par la source (« FAUX », « Mostly False », « 0 »), jamais modifié | Texte | Oui | ⛔ 🔍 |
| classe_fine | Type de véracité : vrai, faux, trompeur, contenu_manipule, genere_ia, satire, usurpation, fausse_connexion, incertain, non_reconnu | Catégorie (10 valeurs) | Oui | ⛔ en entrée ; 🎯 cible possible d'un modèle multi-classes ; 📊 analyse des erreurs |
| **label_binaire** | Vrai ou faux ; absent si le verdict est incertain ou non reconnu | Catégorie {vrai, faux} | Non | **🎯 Cible du modèle** |
| **label_binaire_num** | Même information en nombre : **1 = faux** (classe à détecter), 0 = vrai | Entier {0, 1} | Non | **🎯 Cible du modèle** |
| origine_label | Comment le verdict a été établi | Catégorie {fact_checker, distant_supervision} | Oui | ⛔ en entrée ; ⚖️ pondération |
| fiabilite_label | Fiabilité du verdict : élevée (vérification humaine), moyenne (déduite automatiquement) | Catégorie {elevee, moyenne} | Oui | ⚖️ (pondérer ou filtrer l'entraînement) |

### 3.4 Entités de contexte

| Entité | Attribut | Description | Type | Rôle IA |
|---|---|---|---|---|
| **SOURCE_DE_DONNEES** | nom | fakeddit, factcheck, rss | Catégorie | ⛔ 📊 (voir 5.3) |
| | type_source | dataset, api, rss | Catégorie | ⛔ 📊 |
| | methode_extraction | téléchargement de fichiers, API REST, lecture de flux | Texte | 🔍 |
| **EDITEUR** | nom | lemonde.fr, factuel.afp.com, reddit, bbc… | Texte | ⛔ 📊 |
| | role | média, fact-checker, communauté | Catégorie | 📊 |
| **VERIFICATEUR** | nom | Factuel AFP, PolitiFact, Snopes… ou Fakeddit | Texte | ⛔ 📊 |
| | type | fact-checker humain ou supervision distante | Catégorie | ⚖️ |
| **COLLECTE** | date_collecte | Horodatage de l'extraction | Date-heure | 🔍 |

---

## 4. Règles de gestion (contraintes d'intégrité)

Ces règles expriment des **vérités métier**. Elles sont vérifiées automatiquement à chaque exécution du pipeline (`app/transform/checks.py`) : une règle violée **bloque l'export**.

| # | Règle | Vérifiée par |
|---|---|---|
| R1 | Chaque publication a un identifiant **unique** et un **titre** | `identifiants_uniques`, `titre_present` |
| R2 | Chaque publication provient d'**une seule** source de données | `source_presente` |
| R3 | Une publication a **au plus un** verdict et **au plus une** image | structure du modèle |
| R4 | Le label binaire ne prend que les valeurs **vrai** ou **faux** | `label_binaire_autorise` |
| R5 | La classe fine appartient à la **liste des 10 classes** déclarées | `classe_fine_autorisee` |
| R6 | Une publication est destinée à l'**entraînement si et seulement si** elle a un label binaire | `usage_coherent_avec_label` |
| R7 | Une publication RSS **n'a jamais de verdict** : un label ne se déduit pas de la réputation d'un média | `rss_sans_label` |
| R8 | Une publication **multimodale** a obligatoirement une image **valide** | `multimodale_a_une_image_valide` |
| R9 | Une image valide mesure au moins **100 px** de côté et illustre **au plus 3** publications | `valide_image()` |
| R10 | Le **texte donné au modèle** ne contient jamais la réponse du fact-checker | `construit_texte_modele()` + test automatique |
| R11 | Le verdict d'origine est **conservé à l'identique** (traçabilité) | `verdict_original` jamais modifié |
| R12 | Une même affirmation vérifiée plusieurs fois n'apparaît **qu'une fois** (la vérification la plus récente) | dédoublonnage |

---

## 5. Alignement sur l'usage IA

### 5.1 Des données au modèle

```mermaid
flowchart LR
    D[(Jeu de données<br/>1 746 publications)] --> F{usage = entrainement<br/>ET est_multimodale}
    F -->|1 156 publications| T[texte_modele] & I[image<br/>chemin_local / url_image]
    T --> NLP[Encodeur de texte<br/>NLP]
    I --> VIS[Encodeur d'image<br/>vision]
    NLP --> FUS[Fusion<br/>texte + image]
    VIS --> FUS
    O[Variables explicatives 🔧<br/>part_majuscules_titre, nb_mots_titre,<br/>ratio_image, score…] -.->|optionnel| FUS
    FUS --> P[Prédiction]
    P <-.->|comparée à| C[🎯 label_binaire_num<br/>1 = faux, 0 = vrai]
```

### 5.2 Quels champs pour quel usage

| Usage | Champs |
|---|---|
| **Sélectionner les données d'entraînement** | `usage = "entrainement"` et `est_multimodale = vrai` |
| **Entrée texte** | `texte_modele` |
| **Entrée image** | `chemin_local` (images téléchargées) ou `url_image` |
| **Cible** | `label_binaire_num` (ou `classe_fine` pour un modèle multi-classes) |
| **Variables complémentaires** | `part_majuscules_titre`, `nb_mots_titre`, `nb_caracteres_titre`, `ratio`, `score`, `nb_commentaires`, `ratio_votes` |
| **Pondérer l'entraînement** | `fiabilite_label` (un verdict de fact-checker vaut plus qu'un label déduit) |
| **Découper train / validation / test** | `source`, `langue`, `annee_publication` (stratification, test sur une période plus récente) |
| **Tester sur l'actualité réelle** | `usage = "inference"` (articles RSS récents, sans label) |
| **Analyser les erreurs** | `classe_fine`, `source`, `editeur`, `langue` |

### 5.3 Champs interdits en entrée du modèle (fuite de données)

Un modèle ne doit voir **que ce qu'il aurait en situation réelle** : face à une rumeur, on dispose de son texte et de son image, pas du travail du fact-checker ni de l'origine du jeu de données.

| Champ | Pourquoi il est interdit en entrée |
|---|---|
| `texte` (Fact Check) | C'est le titre de l'article de vérification : « **Non**, Vladimir Poutine n'a pas accusé… ». Il contient la réponse. |
| `verdict_original`, `classe_fine`, `origine_label`, `fiabilite_label` | Ce sont des formes du label lui-même |
| `source`, `type_source`, `editeur`, `domaine`, `verificateur` | **Raccourci d'apprentissage** : 90 % des publications Fact Check sont fausses (517 faux, 55 vrais). Avec ces champs, le modèle apprendrait « vient d'un fact-checker → faux » au lieu de détecter la désinformation. |
| `communaute` (subreddit) | Le label Fakeddit est **déduit** du subreddit : r/photoshopbattles donne toujours « contenu manipulé ». Le donner au modèle revient à lui donner la réponse. |
| `statut`, `motif_invalidite` de l'image | Leur répartition diffère selon la source (les 403 ne concernent que Fact Check) : raccourci indirect |

> **Limite connue :** l'image d'une vérification Fact Check est parfois barrée d'un bandeau « FAUX » ajouté par le fact-checker. C'est une fuite **visuelle** que le schéma ne peut pas filtrer. Elle devra être traitée à l'entraînement (détection du bandeau, ou évaluation séparée par source).

---

## 6. Volumétrie

Jeu de données au 20 novembre 2026 (extraction du 13 novembre) : **1 746 publications**.

| Source | Publications | Avec label binaire | Multimodales | **Entraînement multimodal** |
|---|---|---|---|---|
| Fakeddit | 980 | 980 | 905 | **905** |
| Fact Check | 697 | 572 | 315 | **251** |
| RSS | 69 | 0 (inférence) | 69 | 0 |
| **Total** | **1 746** | **1 552** | **1 289** | **1 156** |

| Label binaire (entraînement multimodal) | Part |
|---|---|
| faux | 63,8 % |
| vrai | 36,2 % |

| Langue | Publications |
|---|---|
| anglais | 1 400 (80 %) |
| français | 346 (20 %) |

**Points d'attention pour l'entraînement :**
- **Déséquilibre des classes** (64 / 36) : à compenser (pondération, rééchantillonnage) ;
- **Biais de source** : Fact Check est à 90 % faux, Fakeddit à 59 % (voir 5.3) ;
- **Biais temporel** : Fakeddit couvre 2011–2019, Fact Check et RSS surtout 2026 ;
- **Biais de langue** : 80 % d'anglais, et les données françaises labellisées viennent uniquement de Fact Check ;
- **Classes rares** : `genere_ia` (32 publications) et `usurpation` (19) sont trop peu nombreuses pour un modèle multi-classes fiable.

---

## 7. Annexe : schéma physique (implémentation Parquet)

> Cette section décrit **comment** le modèle conceptuel est **stocké**. Elle dépend de la technologie choisie : avec une base SQL, ce même modèle conceptuel aurait donné un autre schéma physique.

### 7.1 Choix d'implémentation : une table unique dénormalisée

Les 7 entités conceptuelles sont stockées dans **un seul fichier** `data/processed/publications.parquet` : **1 ligne = 1 publication**, avec son image, son verdict et son contexte **répétés sur la ligne** (dénormalisation).

| Pourquoi une table unique | Contrepartie |
|---|---|
| Les outils de ML (pandas, PyTorch, scikit-learn) attendent **un tableau** : 1 ligne = 1 exemple d'entraînement | Informations répétées (le nom d'un éditeur figure sur chacune de ses publications) |
| Pas de jointure à faire avant l'entraînement | Une image partagée apparaît sur plusieurs lignes (d'où la colonne `nb_publications_image`) |
| Parquet est un format **en colonnes** et compressé : la répétition coûte très peu (482 Ko pour 1 746 lignes × 43 colonnes) | |

Une copie `publications.csv` (séparateur `;`, UTF-8) est produite pour la consultation : elle ne conserve pas les types.

### 7.2 Colonnes, types physiques et correspondance conceptuelle

| Colonne Parquet | Type physique | Entité / attribut conceptuel |
|---|---|---|
| `id` | `string` | Publication.identifiant |
| `source` | `string` | Source de données.nom |
| `editeur` | `string` | Éditeur.nom |
| `type_source` | `string` | Source de données.type_source |
| `url` | `string` | Publication.url |
| `domaine` | `string` | Publication.domaine |
| `titre` | `string` | Publication.titre |
| `texte` | `string` | Publication.texte |
| `texte_modele` | `string` | Publication.texte_modele |
| `langue` | `string` | Publication.langue |
| `auteur` | `string` | Publication.auteur |
| `image_url` | `string` | Image.url_image |
| `image_valide` | `bool` | Image.valide |
| `motif_image_invalide` | `string` | Image.motif_invalidite |
| `image_chemin` * | `string` | Image.chemin_local |
| `image_empreinte` * | `string` | Image.empreinte |
| `image_format` | `string` | Image.format |
| `image_largeur`, `image_hauteur` | `double` | Image.largeur, Image.hauteur |
| `ratio_image` | `double` | Image.ratio |
| `nb_publications_image` | `int64` | Image.nb_publications |
| `statut_image` | `string` | Image.statut |
| `label_binaire` | `string` | Verdict.label_binaire |
| `label_binaire_num` | `int64` | Verdict.label_binaire_num |
| `classe_fine` | `string` | Verdict.classe_fine |
| `verdict_original` | `string` | Verdict.verdict_original |
| `origine_label` | `string` | Verdict.origine_label |
| `fiabilite_label` | `string` | Verdict.fiabilite_label |
| `verificateur` | `string` | Vérificateur.nom |
| `usage` | `string` | Publication.usage |
| `est_multimodale` | `bool` | Publication.est_multimodale |
| `nb_mots_titre`, `nb_caracteres_titre` | `int64` | Publication.nb_mots_titre, nb_caracteres_titre |
| `part_majuscules_titre` | `double` | Publication.part_majuscules_titre |
| `titre_court` | `bool` | Publication.titre_court |
| `date_publication` | `timestamp[us, UTC]` | Publication.date_publication |
| `annee_publication` | `int64` | Publication.annee_publication |
| `date_collecte` | `timestamp[us, UTC]` | Collecte.date_collecte |
| `auteur_affirmation` | `string` | Publication.auteur_affirmation |
| `date_affirmation` | `timestamp[us, UTC]` | Publication.date_affirmation |
| `subreddit` | `string` | Publication.communaute |
| `score`, `nb_commentaires`, `ratio_votes` | `double` | Publication.score, nb_commentaires, ratio_votes |
| `flux` | `string` | Publication.flux |

\* Colonnes présentes uniquement avec l'option `--download-images`.

**Remarques sur les types physiques :**
- `image_largeur`, `image_hauteur`, `score`, `nb_commentaires` sont des entiers au sens conceptuel mais stockés en `double` : ce type permet de représenter les valeurs absentes (`NaN`) des lignes d'autres sources ;
- les catégories (`langue`, `usage`, `label_binaire`…) sont stockées en `string` ; un type « dictionnaire » Parquet réduirait encore la taille sans changer le modèle conceptuel ;
- les dates sont stockées en **UTC** avec leur fuseau : aucune ambiguïté entre sources françaises et anglaises.

### 7.3 Fichiers associés

| Fichier | Contenu |
|---|---|
| `data/processed/publications.parquet` | Jeu de données (référence) |
| `data/processed/publications.csv` | Copie pour consultation |
| `data/images/<empreinte>.<ext>` | Images téléchargées (option `--download-images`) |
| `data/images/index.json` | Correspondance URL → empreinte → fichier |
| `logs/transform_runs/transform_<date>.json` | Rapport de transformation : étapes, suppressions, empreintes des entrées |
