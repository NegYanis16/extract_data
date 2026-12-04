# Pipeline de transformation : cheminement et choix techniques

**Projet :** CheckIt.AI, pipeline de données multimodales
**Étape :** 3, transformation des données extraites
**Objet de ce document :** expliquer comment le pipeline de transformation est construit et **pourquoi**, pour pouvoir le présenter et le défendre.

---

## Sommaire

1. [Ce que fait le pipeline, en une phrase](#1-ce-que-fait-le-pipeline-en-une-phrase)
2. [Démarche : explorer d'abord, transformer ensuite](#2-démarche--explorer-dabord-transformer-ensuite)
3. [Architecture : lecture, traitement, export](#3-architecture--lecture-traitement-export)
4. [Les étapes une par une](#4-les-étapes-une-par-une)
5. [Reproductible et journalisé : concrètement](#5-reproductible-et-journalisé--concrètement)
6. [Les deux pièges de l'IA évités : fuite et raccourci](#6-les-deux-pièges-de-lia-évités--fuite-et-raccourci)
7. [Tests automatiques](#7-tests-automatiques)
8. [Problèmes rencontrés et corrections](#8-problèmes-rencontrés-et-corrections)
9. [Limites connues et suite](#9-limites-connues-et-suite)
10. [Questions probables et réponses](#10-questions-probables-et-réponses)

---

## 1. Ce que fait le pipeline, en une phrase

> Il transforme **1 790 publications brutes** issues de 3 sources hétérogènes en **un tableau unique de 1 746 publications** où chaque ligne a un texte propre, une image vérifiée, un label **vrai / faux** unifié et une indication claire de son usage, dont **1 156 publications prêtes pour l'entraînement multimodal**.

| | Avant (extraction) | Après (transformation) |
|---|---|---|
| Fichiers | 3 fichiers JSONL, un par source | 1 fichier Parquet (+ CSV) |
| Labels | 248 verdicts différents (« FAUX », « Pants on Fire », phrases entières, « 0 »…) | `label_binaire` : vrai / faux / vide |
| Images | Lien vérifié | Image validée pour la publication (taille, partage), téléchargeable |
| Champs propres aux sources | Rangés dans un dictionnaire `extra` | Colonnes à plat |
| Noms de colonnes | Techniques, en anglais | Explicites, en français |
| Usage | Implicite | Colonne `usage` : entrainement / inference / exclu |

---

## 2. Démarche : explorer d'abord, transformer ensuite

Le sujet met en garde : **« ne pas confondre exploration et transformation »**. La démarche a donc été découpée en trois temps, chacun dans un support différent :

| Temps | Support | Rôle |
|---|---|---|
| **1. Explorer** | `notebooks/03_exploration_transformation.ipynb` | Observer les vraies données, mesurer, **proposer des règles chiffrées**. Ne produit aucune donnée. |
| **2. Décider** | `config/transform.yaml`, `config/label_mapping.yaml` | **Figer** les règles validées. Chaque paramètre renvoie à la section du notebook qui le justifie (`[4]`, `[7]`…). |
| **3. Appliquer** | `run_transformation.py` + `app/transform/` | Appliquer automatiquement les règles, toujours de la même façon. |

**L'exploration a changé les règles.** Exemples :

| Constat dans le notebook | Règle qui en découle |
|---|---|
| 248 verdicts distincts ; Libération et Full Fact rédigent des phrases | Une table « valeur → classe » ne suffit pas : **règles ordonnées par mots-clés** (88 % de couverture) |
| 17 % des titres Fakeddit font 1 ou 2 mots… mais **85 %** d'entre eux accompagnent des images retouchées | Les titres courts sont **gardés** (sinon on vide la classe « contenu manipulé ») ; seuls les titres « bouche-trou » (« cutouts », « Other Discussions »…) sont supprimés |
| Full Fact vérifie parfois la même affirmation sur plusieurs pages | Dédoublonnage sur le titre normalisé, **pour Fact Check seulement** |
| Les 69 dates manquantes sont toutes de PolitiFact, toutes récupérables | Repli sur la date de l'affirmation (`claim_date`) |
| Estimation : ~1 157 publications d'entraînement multimodal | Le pipeline en produit 1 156 : l'exploration était fiable |

---

## 3. Architecture : lecture, traitement, export

```mermaid
flowchart TD
    R[(data/raw/*.jsonl)] --> L
    subgraph LECTURE
        L[reader.py<br/>lit_donnees_brutes · verifie_schema · aplatit_extra]
    end
    subgraph TRAITEMENT
        C[cleaning.py<br/>nettoie_texte · titres · dates · sources · doublons · renommage]
        LB[labels.py<br/>mappe_label · label binaire · usage]
        I[images.py<br/>valide_image · telecharge_image]
        F[features.py<br/>texte_modele · est_multimodale · …]
        Q[checks.py<br/>13 contrôles qualité]
        C --> LB --> I --> F --> Q
    end
    subgraph EXPORT
        E[exporter.py<br/>Parquet + CSV, écriture atomique]
    end
    L --> C
    Q -->|tous les contrôles bloquants OK| E
    Q -->|échec| X[Arrêt sans export<br/>code 1]
    E --> P[(data/processed/publications.parquet)]
    J[journal.py] -. chaque étape .-> RAP[(logs/transform_runs/*.json)]
    CFG[config/transform.yaml<br/>config/label_mapping.yaml] -.-> TRAITEMENT
```

**Principes :**
- **une fonction = une transformation** (`nettoie_texte()`, `valide_image()`, `mappe_label()`…), testable isolément, comme le recommande le sujet ;
- **chaque module expose une fonction `applique_…()`** qui enchaîne ses transformations et les journalise ;
- **`run_transformation.py` ne contient aucune règle** : il enchaîne les étapes et gère les erreurs. Les règles sont dans la configuration, la logique dans `app/transform/`.

---

## 4. Les étapes une par une

### 4.1 Lecture (`reader.py`)

| Fonction | Ce qu'elle fait | Pourquoi |
|---|---|---|
| `lit_donnees_brutes()` | Lit tous les JSONL **ligne par ligne** | Une ligne corrompue est ignorée et signalée, au lieu de faire échouer tout le fichier (ce que ferait `pd.read_json`) |
| `verifie_schema()` | Rejette les lignes sans champ obligatoire ou à l'identifiant en double, **avec la raison** | Le pipeline ne fait confiance à rien, même pas à sa propre extraction |
| `aplatit_extra()` | Transforme le dictionnaire `extra` en colonnes (`subreddit`, `claimant`, `feed`…) | Un modèle et un fichier Parquet attendent des colonnes simples |

Distinction importante : une **ligne** problématique est rejetée et comptée ; un problème de **structure** (colonne obligatoire absente de tout le fichier) arrête le pipeline, car le format d'entrée a changé.

### 4.2 Nettoyage et normalisation (`cleaning.py`)

| Fonction | Exemple réel |
|---|---|
| `nettoie_texte()` | `"L’AFP␣insécable dit​ :\n« cété »  "` → `"L'AFP dit : « cété »"` |
| `normalise_pour_comparaison()` | `"  C’est FAUX ! "` → `"c'est faux"` (clé de comparaison, jamais stockée) |
| `supprime_titres_inexploitables()` | 40 titres bouche-trou supprimés |
| `normalise_dates()` | Texte ISO → vraie date UTC ; 69 dates complétées par `claim_date` |
| `normalise_sources()` | `factcheck_lemonde.fr` → `source = factcheck`, `editeur = lemonde.fr` |
| `dedoublonne_par_titre()` | 4 affirmations déjà vérifiées supprimées (la plus récente est gardée) |
| `renomme_colonnes()` | `title` → `titre`, `label_raw` → `verdict_original`… |

**Nettoyer sans changer le sens :** on uniformise la **forme** (Unicode, espaces, apostrophes), jamais le **fond**. Les majuscules et la ponctuation sont conservées : un titre en MAJUSCULES est un indice de sensationnalisme utile au modèle. Et le **verdict d'origine n'est jamais touché**, pour la traçabilité.

**Renommer tôt, supprimer tard :** les colonnes sont renommées dès cette étape (code de la suite lisible) mais les colonnes inutiles ne sont retirées qu'à l'export, car le mapping des labels a encore besoin de `label_6_way_name`.

### 4.3 Labels (`labels.py`)

```
verdict_original            classe_fine          label_binaire   usage
"FAUX"                  →   faux             →   faux        →   entrainement
"Faux. Il s'agit d'un montage." → contenu_manipule → faux    →   entrainement
"Mostly True"           →   vrai             →   vrai        →   entrainement
"Half True"             →   incertain        →   (vide)      →   exclu
"Le gouvernement dément." → non_reconnu      →   (vide)      →   exclu
(article RSS)           →   (aucune)         →   (vide)      →   inference
```

- **`label_binaire` est la cible du modèle.** La `classe_fine` est l'étape intermédiaire qui permet de passer de 248 verdicts à vrai / faux, conservée ensuite pour l'analyse des erreurs.
- **Règles ordonnées :** la première règle qui correspond l'emporte. « Faux. Il s'agit d'un montage » est classé `contenu_manipule` (plus précis) parce que cette règle est testée avant `faux` ; « Partiellement faux » est `incertain` parce que cette règle est testée avant `faux`.
- **Vérification au chargement :** une faute de frappe dans `label_mapping.yaml` (ex. `trompeuer`) arrête le pipeline immédiatement.
- **Ne pas deviner :** les 79 verdicts non reconnus (phrases sans verdict explicite) n'ont **pas** de label binaire. **Un label faux est pire qu'un label absent** : le modèle apprendrait une erreur. Le journal les liste pour enrichir les règles.
- **RSS sans label :** un label ne se déduit jamais de la réputation d'un média.

### 4.4 Images (`images.py`)

`valide_image()` décide si l'image est exploitable **pour cette publication** :

| Condition | Rejet |
|---|---|
| Le lien fonctionnait à l'extraction | sinon le statut d'origine (`http_404`, `page_http_403`…) |
| Largeur et hauteur ≥ 100 px | `trop_petite` |
| Image utilisée par au plus 3 publications | `image_partagee` (image générique : elle ne dit rien de la publication) |

**Option `--download-images` :**
- téléchargement, vérification de l'**intégrité complète** du fichier (Pillow `verify()`), contrôle du format et de la taille ;
- **empreinte SHA-256** : le fichier est nommé par son contenu. Deux URL donnant la même image = un seul fichier, et la réutilisation est détectée même sous des URL différentes ;
- **index** (`data/images/index.json`) : une image déjà traitée n'est jamais retéléchargée. La 2ᵉ exécution se fait **sans réseau**, et reste identique même si un lien meurt entre-temps.

### 4.5 Génération de colonnes (`features.py`)

| Colonne | Rôle |
|---|---|
| `texte_modele` | **Entrée NLP**, sans le texte de vérification pour Fact Check (voir section 6) |
| `est_multimodale` | Titre exploitable **et** image valide : sélection des données multimodales |
| `label_binaire_num` | Cible numérique : **1 = faux** (la classe à détecter, convention habituelle) |
| `fiabilite_label` | élevée (fact-checker) / moyenne (supervision distante) : pondérer l'entraînement |
| `nb_mots_titre`, `nb_caracteres_titre`, `part_majuscules_titre`, `titre_court` | Caractéristiques simples du titre |
| `annee_publication`, `ratio_image` | Analyse des biais, contrôle qualité |

### 4.6 Contrôles qualité (`checks.py`)

13 contrôles exécutés avant l'export. Les **bloquants** vérifient une règle logique (identifiants uniques, labels autorisés, `usage` cohérent avec le label, RSS sans label, multimodale ⇒ image valide…) : en cas d'échec, **rien n'est exporté**. Les **avertissements** (langue inattendue, date absente ou future) sont journalisés sans bloquer.

Pourquoi bloquer plutôt que corriger : un contrôle qui échoue révèle un **bug en amont**. Le corriger en silence le cacherait. **Un fichier faux utilisé pour entraîner un modèle coûte plus cher que pas de fichier du tout.**

### 4.7 Export (`exporter.py`)

- **Parquet** (référence) : types conservés (dates UTC, entiers, booléens), compressé : 482 Ko ;
- **CSV** (consultation) : séparateur `;` et encodage `utf-8-sig` pour un affichage correct dans Excel en français ;
- **écriture atomique** : écriture dans un fichier `.tmp` puis renommage. Une interruption ne laisse jamais un fichier à moitié écrit ;
- colonnes rangées dans un **ordre lisible** (identification → contenu → image → labels → caractéristiques → dates).

---

## 5. Reproductible et journalisé : concrètement

### Reproductible

| Garantie | Comment |
|---|---|
| Les données brutes ne sont jamais modifiées | Le pipeline lit `data/raw/` et écrit ailleurs |
| Aucun état caché | Tout est recalculé depuis les données brutes à chaque exécution |
| Règles versionnées | Toutes dans les fichiers YAML suivis par Git |
| Images stables | L'index réutilise les téléchargements précédents |
| **Vérifiable** | Le rapport contient l'**empreinte SHA-256** de chaque entrée (3 fichiers bruts + 2 fichiers de configuration) |
| **Vérifié** | Deux exécutions comparées : fichiers Parquet **strictement identiques** (test automatique `test_pipeline_reproductible`) |

Si deux rapports ont les mêmes empreintes d'entrée, les deux jeux de données sont identiques. Si un résultat change, on sait immédiatement si ce sont les **données** ou les **règles** qui ont changé.

### Journalisé

Le **journal** (`journal.py`) enregistre chaque étape de la même façon : lignes en entrée, lignes en sortie, **suppressions par raison**, détails chiffrés, durée. Extrait réel :

```
[lecture]                1790 -> 1790 lignes
[titres_inexploitables]  1790 -> 1750 lignes | supprimées : titre_bouche_trou=40
[normalisation_dates]    1750 -> 1750 lignes | dates_completees_par_claim_date : 69
[dedoublonnage_titres]   1750 -> 1746 lignes | supprimées : meme_affirmation_deja_verifiee=4
[mapping_labels]         label_binaire : {faux: 1098, vrai: 454} | couverture : 88.7 %
[validation_images]      images_valides : 1289 | motifs_rejet : {page_http_403: 300, http_404: 54, ...}
[controles_qualite]      13 réussis, 0 échec
[export]                 1746 lignes, 43 colonnes
```

**Aucune suppression silencieuse** : on peut toujours répondre à « pourquoi 1 746 lignes et pas 1 790 ? ». Le rapport JSON est écrit **même en cas d'échec**, avec le statut et l'erreur.

---

## 6. Les deux pièges de l'IA évités : fuite et raccourci

C'est probablement le point le plus important du travail : un jeu de données peut être propre et pourtant **apprendre au modèle la mauvaise chose**.

### 6.1 Fuite de données (*data leakage*)

Pour Fact Check, la colonne `texte` contient le titre de l'article de vérification :

> **titre** (l'affirmation) : *Poutine a réprimandé Tshisekedi lors de leur rencontre…*
> **texte** (la vérification) : *« **Non**, Vladimir Poutine n'a pas accusé Félix Tshisekedi… »*

Donné au modèle, ce texte lui apprendrait à repérer « Non, … » au lieu de détecter la désinformation. Le modèle aurait d'excellents résultats en test… et serait inutile en situation réelle, où l'on n'a que la rumeur. **Règle :** `texte_modele` ne contient que l'affirmation pour Fact Check (paramètre `model_text_exclude_text_for_sources`, et un test automatique dédié).

### 6.2 Raccourci d'apprentissage (*shortcut learning*)

| Source | Faux | Vrai | Part de faux |
|---|---|---|---|
| Fact Check | 517 | 55 | **90 %** |
| Fakeddit | 581 | 399 | 59 % |

Si le modèle voyait la colonne `source` (ou `editeur`, `domaine`), il apprendrait « vient d'un fact-checker → faux ». De même, le label Fakeddit étant **déduit du subreddit**, la colonne `subreddit` revient à donner la réponse. Ces champs sont gardés (analyse, découpage des données) mais **signalés comme interdits en entrée** dans le schéma de données (`docs/04_schema_donnees.md`, section 5.3) et dans le README.

---

## 7. Tests automatiques

70 tests pour la transformation (132 au total), exécutés en ~2 s, **sans réseau**.

- **Un mini jeu de données fabriqué** (`tests/donnees_transformation.py`) : 9 publications, chacune illustrant un cas réel (bouche-trou, doublon, verdict ambigu, non reconnu, date manquante, image trop petite, lien mort, 403, article RSS). Le résultat attendu est connu exactement : 7 lignes, dont 4 pour l'entraînement, 2 exclues, 1 pour l'inférence.
- **19 vrais verdicts** vérifiés un par un, dont les cas où l'ordre des règles compte.
- **5 corruptions** volontaires, chacune doit être bloquée par le bon contrôle.
- **Reproductibilité** : deux exécutions, fichiers identiques.
- **Échec qualité simulé** (`monkeypatch`) : rien n'est exporté, mais le rapport est écrit.
- **Absence de fuite** : le texte de vérification ne doit jamais apparaître dans `texte_modele`.

---

## 8. Problèmes rencontrés et corrections

| Problème | Comment il a été détecté | Correction |
|---|---|---|
| Le texte Fact Check contient la réponse du fact-checker | En concevant `texte_modele` | Texte exclu pour Fact Check (règle de configuration + test) |
| 90 % de faux chez Fact Check : raccourci par la source | En préparant le schéma de données | Champs signalés comme interdits en entrée |
| `KeyError: nan` : pandas représente une valeur absente tantôt par `None`, tantôt par `NaN` | Premier test du mapping des labels | `pd.isna()`, qui gère les deux |
| Chemins d'images avec `\` (Windows) : illisibles sous Linux | Lecture des résultats | Chemins portables avec `/` |
| Les 3 fichiers bruts portent le même nom : une seule empreinte sur trois dans le rapport | Lecture du rapport | Empreintes indexées par chemin complet |
| Plantage si les données sont hors du dossier du projet | **Tests automatiques** (invisible avec les vraies données) | `chemin_lisible()` : chemin relatif si possible, absolu sinon |
| `label_raw` nettoyé comme les autres textes | Relecture du code | Retiré du nettoyage : le verdict d'origine reste identique |
| Format Parquet impossible à écrire | Première exécution de l'export | Ajout de `pyarrow` à `requirements.txt` |
| Liste de titres bouche-trou incomplète (« cutouts » ×14) | Notebook d'exploration | Liste complétée dans la configuration |

---

## 9. Limites connues et suite

| Limite | Impact | Piste |
|---|---|---|
| 79 verdicts rédigés non classés (Libération, Full Fact) | 11 % des vérifications exclues | Enrichir `label_mapping.yaml` à partir du journal (ex. ajouter « monté de toute pièce ») |
| Image Fact Check parfois barrée d'un bandeau « FAUX » | Fuite **visuelle** non filtrée | Détection du bandeau ou évaluation séparée par source |
| Déséquilibre 64 % faux / 36 % vrai, et 90 % faux chez Fact Check | Risque de biais du modèle | Pondération, découpage stratifié par source |
| Biais temporel (Fakeddit 2011–2019, Fact Check 2026) | Le modèle pourrait apprendre l'époque | Test sur la période la plus récente |
| 80 % d'anglais | Performances moindres en français | Augmenter les sources françaises labellisées |
| Classes rares (`genere_ia` : 32, `usurpation` : 19) | Modèle multi-classes peu fiable | Rester en binaire ou collecter davantage |
| Pipeline recalculé entièrement à chaque fois | Durée qui croît avec le volume (~1 s aujourd'hui) | Traitement incrémental si le volume devient important |

**Étapes suivantes du projet :** orchestration avec Airflow (extraction puis transformation), tableau de bord des KPI (qui pourra lire les rapports `logs/runs/` et `logs/transform_runs/`), plan de monitoring.

---

## 10. Questions probables et réponses

**Pourquoi un notebook ET un script ?**
Le notebook **justifie** les règles (exploration, chiffres), le script les **applique** (automatique, reproductible, testé). Mélanger les deux, c'est la confusion « exploration / transformation » contre laquelle le sujet met en garde.

**Pourquoi les règles sont-elles dans des fichiers YAML ?**
Pour les versionner (on sait quelles règles ont produit quel jeu de données), les modifier sans toucher au code, et les faire relire par quelqu'un qui ne programme pas.

**Pourquoi garder les publications sans label ou sans image ?**
Pour ne rien perdre et rester traçable. La colonne `usage` et la colonne `est_multimodale` permettent de les filtrer en une ligne. Un modèle texte seul peut aussi utiliser les 396 publications labellisées sans image valide.

**Comment savoir pourquoi une publication a disparu ?**
Par le rapport de transformation : chaque suppression y figure avec sa raison et son étape. Et chaque ligne restante garde son `id` et son `url` d'origine.

**Comment être sûr que le texte et l'image correspondent ?**
Ils viennent du même élément source et sont sur la même ligne ; l'image doit être valide, assez grande, et **propre à la publication** (pas partagée par plus de 3 publications, ce que l'empreinte vérifie même sous des URL différentes). Les images génériques connues sont écartées dès l'extraction.

**Que se passe-t-il si une règle de label est mal écrite ?**
Si elle référence une classe inexistante : arrêt immédiat au chargement. Si elle classe mal un verdict : les tests sur les 19 verdicts réels le signalent. Si elle produit une valeur interdite : les contrôles qualité bloquent l'export.

**Pourquoi 1 = faux et pas 1 = vrai ?**
En détection, la classe qu'on cherche à repérer vaut 1 : les métriques (précision, rappel) portent alors sur les fausses informations, ce qui est l'objectif de CheckIt.AI. Le choix est paramétrable (`positive_label`).

**Pourquoi une table unique et pas plusieurs tables comme dans le modèle conceptuel ?**
Le modèle conceptuel décrit le **sens** (7 entités). Pour l'entraînement, les outils de ML attendent un **tableau** où 1 ligne = 1 exemple. Parquet étant compressé par colonne, la répétition des informations (nom de l'éditeur sur chaque ligne) ne coûte presque rien.
