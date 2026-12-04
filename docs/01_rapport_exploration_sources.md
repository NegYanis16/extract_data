# Rapport d'exploration des sources de données multimodales

**Projet :** Pipeline d'acquisition de données multimodales (texte + image) pour la détection de fake news
**Entreprise :** CheckIt.AI
**Auteur :** Ingénieur Data junior
**Date :** 6 novembre 2026
**Version :** 1.0

---

## Sommaire

1. [Objectif du rapport](#1-objectif-du-rapport)
2. [Cadrage : désinformation multimodale](#2-cadrage--désinformation-multimodale)
3. [Éléments indispensables d'une publication](#3-éléments-indispensables-dune-publication)
4. [Méthodologie de recherche](#4-méthodologie-de-recherche)
5. [Fiches des sources identifiées](#5-fiches-des-sources-identifiées)
6. [Synthèse comparative](#6-synthèse-comparative)
7. [Format de sortie proposé](#7-format-de-sortie-proposé)
8. [Recommandations et suite](#8-recommandations-et-suite)
9. [Références](#9-références)

---

## 1. Objectif du rapport

CheckIt.AI souhaite enrichir son moteur de détection de désinformation avec des données **multimodales**, c'est-à-dire des publications associant **un texte et une image**.

Ce rapport :
- identifie **3 sources** pertinentes pour entraîner un détecteur de fake news ;
- décrit pour chacune le **type de données**, le **format**, la **langue**, la **qualité des labels** et les **droits d'usage** ;
- propose une **méthode d'extraction** adaptée ;
- définit les **champs indispensables** et le **format de sortie** du futur pipeline.

---

## 2. Cadrage : désinformation multimodale

### 2.1 Désinformation ou opinion controversée

Il ne faut pas confondre ces deux notions, car une erreur à ce niveau fausserait tous les labels du jeu de données.

| | Opinion controversée | Désinformation |
|---|---|---|
| **Nature** | Point de vue, jugement | Affirmation factuelle |
| **Vérifiable ?** | Non, c'est subjectif | Oui, elle est objectivement fausse |
| **Intention** | Exprimer une position | Tromper, manipuler, nuire |
| **Cadre** | Liberté d'expression | Contenu à détecter |
| **Exemple** | « Cette réforme est une mauvaise idée » | « Cette photo montre la manifestation d'hier » (la photo date de 2015) |

**Conséquence pour le projet :** un contenu n'est labellisé « faux » que si ce label vient d'une **vérification factuelle** (fact-checkers ou dataset annoté sur des critères factuels). On ne déduit jamais un label du **bord politique** ou de la **ligne éditoriale** d'un média.

### 2.2 Cas typiques de fake news multimodales

| Cas | Description | Exemple type | Ce que le modèle doit percevoir |
|---|---|---|---|
| **Image sortie de son contexte** | Une vraie image réutilisée pour illustrer un autre événement | Photo d'une ancienne inondation présentée comme récente | Incohérence entre le texte et l'image |
| **Image manipulée** | Retouche, photomontage, élément ajouté ou supprimé | Foule ajoutée numériquement à un rassemblement | Artefacts visuels |
| **Image générée par IA** | Image synthétique présentée comme une photo réelle | Fausse photo d'une personnalité arrêtée | Signatures de génération |
| **Légende trompeuse** | Image authentique mais texte qui en déforme le sens | Photo de soldats en exercice présentée comme une invasion | Écart entre le sens du texte et celui de l'image |
| **Fausse connexion** | Titre ou image sans rapport avec le contenu (« putaclic ») | Titre alarmiste avec une image choc sans lien | Incohérence titre/image/corps |
| **Satire prise au premier degré** | Contenu parodique partagé comme une vraie information | Article d'un site satirique repris comme un fait | Domaine source, ton |
| **Usurpation d'identité** | Imitation d'un média ou d'une personnalité | Fausse capture d'écran au style d'un grand média | Domaine, mise en forme |

**À retenir :** dans la plupart de ces cas, la fausse information **n'existe que dans l'association entre le texte et l'image**. Chaque entrée doit donc contenir **le texte et l'image de la même publication**. Une image isolée ou un texte sans son image perd l'essentiel du signal.

---

## 3. Éléments indispensables d'une publication

Voici les champs à récupérer pour chaque publication, quelle que soit la source. Ce schéma minimal sera affiné dans le livrable « Schéma de données ».

### 3.1 Champs obligatoires

| Champ | Type | Rôle |
|---|---|---|
| `id` | string | Identifiant unique (source + identifiant d'origine) |
| `source` | string | Nom de la source (ex. `fakeddit`, `factcheck_google`, `rss_lemonde`) |
| `url` | string | Lien vers la publication d'origine (traçabilité) |
| `title` | string | Titre ou texte court de la publication |
| `image_url` | string | URL de l'image **associée à cette publication** |
| `published_at` | datetime (UTC) | Date de publication |
| `language` | string (ISO 639-1) | `fr`, `en`… |
| `collected_at` | datetime (UTC) | Date d'extraction (traçabilité, rejeu) |

### 3.2 Champs secondaires utiles

| Champ | Intérêt pour la détection |
|---|---|
| `text` / `description` | Corps ou résumé, avec plus de contexte que le titre |
| `domain` | Nom de domaine de la source, un signal fort (sites satiriques, sites peu fiables, imitations) |
| `author` | Auteur ou compte émetteur |
| `label` | Vrai/faux normalisé, si la source en fournit un |
| `label_raw` | Label d'origine non transformé (ex. « Trompeur », `6_way_label = 4`) |
| `label_source` | Origine du label (fact-checker, supervision distante, aucun) |
| `source_reliability` | Fiabilité déclarée de la source (ex. média professionnel, fact-checker, subreddit satirique) |
| `image_local_path` | Chemin de l'image téléchargée |
| `image_hash` | Empreinte de l'image (détection des doublons et des réutilisations) |
| `category` / `keywords` | Thème de la publication |
| Métriques sociales | Score, nombre de commentaires, partages (viralité) |

### 3.3 Règle d'association entre texte et image

Une entrée n'est **valide pour l'entraînement** que si elle remplit les trois conditions suivantes :
1. `title` ou `text` est non vide ;
2. `image_url` est non vide **et** provient de la même publication, c'est-à-dire du même objet JSON, du même item RSS ou de la même ligne de dataset ;
3. l'image est effectivement téléchargeable (cette vérification aura lieu à l'étape de transformation).

Les entrées sans image sont conservées dans les données brutes, mais avec un indicateur `has_image = false`.

---

## 4. Méthodologie de recherche

**Outils utilisés :**
- **Hugging Face Datasets, Kaggle, Google Dataset Search** pour les datasets annotés ;
- **public-apis.io** et la documentation officielle des API pour les API d'actualité ;
- l'article de synthèse **« Multimodal Fake News Detection: A Survey »** pour les datasets de référence du domaine ;
- les pages de flux RSS des médias consultés habituellement.

**Critères d'évaluation de chaque source :**

| Critère | Question posée |
|---|---|
| Multimodalité | Le texte et l'image sont-ils fournis **dans la même entrée** ? |
| Labels | Y a-t-il un label vrai/faux ? Qui l'a attribué et comment ? |
| Langue | FR, EN, multilingue ? |
| Format | CSV, TSV, JSON, XML, API REST ? |
| Droits d'usage | Licence, conditions d'utilisation, restrictions ? |
| Accès | Canal officiel (API, téléchargement, RSS) ou scraping ? |
| Fraîcheur / volume | Données historiques ou en continu ? Quel volume ? |

**Ordre de préférence des méthodes d'extraction** (conformément aux recommandations) :
1. **Téléchargement officiel** d'un dataset publié ;
2. **API REST** officielle ;
3. **Flux RSS** publiés par le média ;
4. **Scraping ciblé** (Requests + BeautifulSoup, ou Scrapy), en dernier recours, limité aux pages autorisées par `robots.txt` ;
5. **Selenium**, à éviter : il n'est utile que pour des pages dynamiques en JavaScript, qu'aucune des sources retenues n'impose.

**Sources examinées puis écartées :**

| Source | Raison de l'écart |
|---|---|
| **FakeNewsNet** (PolitiFact / GossipCop) | Labels de bonne qualité, mais le dataset ne fournit que des URL : il faut scraper chaque article, beaucoup de liens sont morts, et le contexte social dépend de l'API X, devenue payante |
| **NewsData.io** | API officielle avec filtre image, mais offre gratuite limitée (200 crédits/jour, décalage de 12 h, texte intégral payant) et conditions d'usage ambiguës sur l'usage commercial ; redondante avec les flux RSS |
| **News API** | Offre gratuite réservée au développement, redondante avec les flux RSS |
| **API Reddit directe** | Déjà couverte, avec des labels en plus, par Fakeddit |
| **Weibo** | En chinois, hors des langues cibles (FR/EN) |
| **MuMiN** | Dépend de l'API X/Twitter, devenue payante |

---

## 5. Fiches des sources identifiées

Les sources sont réparties en deux familles complémentaires :

| Famille | Sources | Rôle |
|---|---|---|
| **A. Sources labellisées** | Fakeddit, Google Fact Check Tools API | **Entraîner** et évaluer le détecteur |
| **B. Flux d'actualité sans label** | Flux RSS | **Alimenter** le moteur en continu (inférence, données récentes) |

---

### Source 1 : Fakeddit

| Caractéristique | Détail |
|---|---|
| **Type** | Dataset académique (LREC 2020, Nakamura, Levy & Wang) |
| **Contenu** | Posts Reddit issus de 22 subreddits (2008 à 2019) : titre, image, métadonnées, commentaires |
| **Modalités** | Texte (titre) + image + métadonnées + commentaires |
| **Volume** | Plus d'1 million de posts, dont environ 680 000 avec image (sous-ensemble multimodal) |
| **Format** | Fichiers **TSV** (train / validation / test) ; images téléchargeables à partir de la colonne `image_url` ou via une archive fournie |
| **Langue** | Anglais |
| **Labels** | `2_way_label` (vrai/faux), `3_way_label`, `6_way_label` : vrai, satire/parodie, contenu trompeur, usurpation, fausse connexion, contenu manipulé |
| **Champs utiles** | `id`, `clean_title`, `image_url`, `hasImage`, `domain`, `subreddit`, `author`, `created_utc`, `score`, `num_comments`, `upvote_ratio` |
| **Accès** | Téléchargement libre (GitHub `entitize/Fakeddit`, Google Drive) |
| **Droits d'usage** | Aucune licence explicite dans le dépôt. Usage **académique et recherche** ; les images restent la propriété de leurs auteurs. Pas de redistribution des images. |

**Qualité des labels : moyenne.** Les labels sont attribués par **supervision distante** : un post hérite du label de son subreddit. Par exemple, r/theonion donne « satire » et r/photoshopbattles donne « contenu manipulé ». C'est rapide à produire et très volumineux, mais un post précis peut être mal labellisé. Point positif : la classification en 6 classes correspond exactement aux cas multimodaux décrits en section 2.2.

**Points de vigilance :**
- certaines `image_url` sont mortes (images supprimées de Reddit ou d'Imgur) : il faut un téléchargement tolérant aux erreurs ;
- un contenu « satire » n'est pas de la désinformation au sens strict : on garde la granularité à 6 classes plutôt que de tout fusionner en « faux ».

**Méthode d'extraction proposée :**
- téléchargement des fichiers TSV, puis lecture avec `pandas` ;
- téléchargement des images avec `requests` (requêtes parallélisées et limitées, avec reprise sur erreur), en s'inspirant du script `image_downloader.py` fourni ;
- filtre `hasImage == True` pour ne garder que les entrées multimodales.

---

### Source 2 : Google Fact Check Tools API (Claim Search)

| Caractéristique | Détail |
|---|---|
| **Type** | API REST officielle de Google qui agrège les vérifications publiées au format **ClaimReview** par les fact-checkers du monde entier |
| **Contenu** | Affirmations vérifiées (*claims*) et verdict du fact-checker |
| **Modalités** | Texte (affirmation + titre de l'article de vérification). **Image : pas de champ dédié**, elle est récupérée depuis la page de vérification (`og:image`). |
| **Format** | **JSON** via `GET https://factchecktools.googleapis.com/v1alpha1/claims:search` |
| **Langue** | **Multilingue, dont le français** (filtre `languageCode=fr`) : AFP Factuel, Les Décodeurs (Le Monde), Libération CheckNews, France 24 Les Observateurs… |
| **Labels** | `textualRating` : verdict **en texte libre** propre à chaque fact-checker (« Faux », « Trompeur », « Partiellement faux », « Mostly false »…) |
| **Champs utiles** | `text`, `claimant`, `claimDate`, `claimReview[].publisher.name`, `.publisher.site`, `.url`, `.title`, `.reviewDate`, `.textualRating`, `.languageCode` |
| **Paramètres** | `query` (obligatoire sauf si `reviewPublisherSiteFilter`), `languageCode`, `reviewPublisherSiteFilter`, `maxAgeDays`, `pageSize` (10 par défaut), `pageToken` |
| **Accès** | Gratuit, **clé API** Google Cloud requise |
| **Droits d'usage** | Soumis aux *Google APIs Terms of Service*. Les articles de vérification et leurs images restent la propriété des fact-checkers : on stocke l'URL et l'on cite la source. |

**Qualité des labels : très bonne,** mais à normaliser. Les verdicts viennent de **fact-checkers professionnels**, souvent signataires de l'IFCN. En revanche, `textualRating` n'est pas standardisé : il faudra une **table de correspondance** vers des classes communes (`faux`, `trompeur`, `vrai`, `invérifiable`…).

**Intérêt majeur :** c'est la **seule source labellisée en français** de cette sélection, et elle est **à jour** : de nouvelles vérifications sont publiées chaque jour.

**Points de vigilance :**
- l'image n'est pas fournie directement : il faut une étape supplémentaire pour lire la page de vérification ;
- l'image de la page de vérification est souvent **l'image contestée elle-même**, parfois barrée d'un bandeau « FAUX » ajouté par le fact-checker. Ce marquage visuel doit être détecté ou filtré pour ne pas biaiser le modèle ;
- les quotas ne sont pas indiqués dans la documentation : ils sont visibles dans la console Google Cloud.

**Méthode d'extraction proposée :**
- **API REST** avec `requests` : requêtes par fact-checker (`reviewPublisherSiteFilter`) et par langue, avec pagination par `nextPageToken` ;
- enrichissement image : `requests` + **BeautifulSoup** pour lire la balise `<meta property="og:image">` de chaque `claimReview.url`. On ne lit que l'en-tête HTML, pas de crawl.

---

### Source 3 : Flux RSS de médias officiels

| Caractéristique | Détail |
|---|---|
| **Type** | Flux publiés officiellement par les médias pour diffuser leurs articles |
| **Flux sélectionnés** | **Le Monde** (`lemonde.fr/rss/une.xml`), **franceinfo** (`francetvinfo.fr/titres.rss`), **BBC News** (`feeds.bbci.co.uk/news/world/rss.xml`) |
| **Modalités** | Texte (titre + chapô) + image |
| **Format** | **XML** (RSS 2.0) |
| **Langue** | Français (Le Monde, franceinfo) et anglais (BBC) |
| **Labels** | **Aucun.** Médias professionnels à forte fiabilité éditoriale. |
| **Emplacement de l'image** | Différent selon le média (voir ci-dessous) |
| **Accès** | Libre, sans clé, sans quota déclaré |
| **Droits d'usage** | Les flux sont publiés pour être lus par des agrégateurs, mais les contenus restent protégés par le droit d'auteur. On stocke les URL et métadonnées et on renvoie vers l'article. Pas de republication ; usage interne. |

**Présence des images vérifiée le 6 novembre 2026 :**

| Flux | Items | Balise image | Items avec image |
|---|---|---|---|
| Le Monde | 16 | `<media:content url=…>` | 16 / 16 |
| franceinfo | 33 | `<enclosure type="image/jpeg" url=…>` | 33 / 33 |
| BBC News World | 27 | `<media:thumbnail url=…>` | 27 / 27 |

Chaque `<item>` contient son propre titre et sa propre image : **l'association entre texte et image est garantie par la structure du flux**. En revanche, chaque média utilise une balise différente, d'où la nécessité d'une **fonction de normalisation** par flux.

**Qualité des labels : sans objet.** Ces sources servent d'**exemples de référence** pour l'information vérifiée par une rédaction professionnelle. Les traiter comme une classe « vrai » serait toutefois un **label faible** : une rédaction peut se tromper, et tous les contenus d'un média ne sont pas « vrais » au sens d'une vérification factuelle.

**Points de vigilance :**
- flux courts (15 à 35 items) : il faut un passage fréquent et un dédoublonnage sur `guid` / `link` ;
- images en basse résolution (environ 400 à 650 px de large) : suffisant pour un modèle de vision, mais à documenter.

**Méthode d'extraction proposée :**
- **feedparser** (bibliothèque Python dédiée au RSS et à l'Atom), qui gère les variantes de balises (`media_content`, `enclosures`, `media_thumbnail`) ;
- un fichier de configuration qui liste les flux, pour **ajouter un média sans modifier le code** ;
- pas besoin de scraping ni de Selenium.

---

## 6. Synthèse comparative

### 6.1 Tableau récapitulatif

| | Fakeddit | Google Fact Check | Flux RSS |
|---|---|---|---|
| **Famille** | Labellisée | Labellisée | Flux sans label |
| **Texte** | Titre | Affirmation + titre | Titre + chapô |
| **Image** | `image_url` | Via `og:image` | Balise RSS |
| **Format** | TSV | JSON (API) | XML |
| **Langue** | EN | **FR** + EN + multi | **FR** + EN |
| **Labels** | 2/3/6 classes | Verdict en texte libre | Aucun |
| **Qualité des labels** | Moyenne (supervision distante) | Très bonne (fact-checkers) | — |
| **Volume** | Plus d'1 M | Milliers, en croissance | Environ 75 items par passage |
| **Fraîcheur** | Historique (≤ 2019) | **Continue** | **Continue** |
| **Extraction** | Téléchargement + `requests` | API REST + `og:image` | `feedparser` |
| **Canal officiel** | ✅ | ✅ | ✅ |
| **Principal risque** | Labels approximatifs, images mortes | Bandeau « FAUX » sur les images | Petits volumes |

### 6.2 Notation (1 = faible, 3 = fort)

| Critère | Fakeddit | Google Fact Check | Flux RSS |
|---|:---:|:---:|:---:|
| Association texte-image | 3 | 2 | 3 |
| Qualité des labels | 2 | 3 | 0 |
| Couverture du français | 0 | 3 | 3 |
| Volume | 3 | 2 | 1 |
| Facilité / légalité d'accès | 3 | 3 | 3 |
| **Total / 15** | **11** | **13** | **10** |

### 6.3 Couverture des besoins

Aucune source ne couvre seule tous les besoins, mais les trois se complètent :
- **Fakeddit** apporte le **volume** et la **granularité** des types de manipulation (en anglais) ;
- **Google Fact Check** apporte des **labels fiables en français** et **à jour** ;
- **les flux RSS** apportent du **contenu récent et multilingue** pour tester le modèle en conditions réelles.

Les trois méthodes d'extraction sont aussi complémentaires : **téléchargement de dataset**, **API REST** et **flux RSS**, toutes par des canaux officiels.

---

## 7. Format de sortie proposé

| Couche | Format | Justification |
|---|---|---|
| **Données brutes** (`data/raw/`) | **JSON Lines** (`.jsonl`) | Une publication par ligne, conserve la réponse d'origine, tolérant aux champs manquants ou variables, écriture incrémentale (ajout de lignes) |
| **Données transformées** (`data/processed/`) | **Parquet** | Schéma typé, compression, lecture rapide en colonnes, format standard pour le ML (pandas, PyArrow, Spark) |
| **Images** (`data/images/`) | Fichiers **JPEG/PNG**, nommés par leur **hash** (SHA-256) | Pas de binaires dans les tables ; le hash sert d'identifiant, élimine les doublons et permet de repérer une même image réutilisée ailleurs |
| **Lien texte-image** | Champs `image_url` + `image_local_path` + `image_hash` dans chaque entrée | Garantit que l'image et le texte restent dans la même ligne |

Le CSV est écarté : il gère mal les textes longs (sauts de ligne, guillemets), les listes (mots-clés) et ne conserve pas les types.

**Exemple d'entrée normalisée (JSON) :**

```json
{
  "id": "rss_lemonde_7f2ac37",
  "source": "rss_lemonde",
  "url": "https://www.lemonde.fr/...",
  "domain": "lemonde.fr",
  "title": "Titre de l'article",
  "text": "Chapô de l'article…",
  "image_url": "https://img.lemde.fr/2026/11/05/.../7f2ac37_upload.jpg",
  "image_local_path": "data/images/3fa4…e91.jpg",
  "image_hash": "3fa4…e91",
  "has_image": true,
  "published_at": "2026-11-05T17:30:00Z",
  "language": "fr",
  "label": null,
  "label_raw": null,
  "label_source": "none",
  "source_reliability": "high",
  "collected_at": "2026-11-06T14:05:12Z"
}
```

---

## 8. Recommandations et suite

### 8.1 Sources retenues

| Priorité | Source | Rôle dans le pipeline |
|---|---|---|
| 1 | **Google Fact Check Tools API** | Labels fiables FR/EN, données à jour |
| 2 | **Fakeddit** | Volume d'entraînement, 6 types de manipulation |
| 3 | **Flux RSS** (Le Monde, franceinfo, BBC) | Flux continu, gratuit, sans clé ni quota |

Pistes d'extension si le besoin de volume augmente : **NewsData.io** (après validation de ses conditions d'usage) et **FakeNewsNet** (labels fiables, mais collecte longue et liens morts).

### 8.2 Bonnes pratiques à appliquer dans le script d'extraction

- **Canaux officiels d'abord** ; scraping limité à la lecture de la balise `og:image` des pages de vérification, en respectant `robots.txt`, avec un *User-Agent* explicite et un délai entre requêtes ;
- **clés API dans un fichier `.env`**, jamais dans le code ;
- **conserver le label d'origine** (`label_raw`) en plus du label normalisé ;
- **ne jamais attribuer un label d'après la ligne éditoriale** d'un média (section 2.1) ;
- **traçabilité** : `source`, `url` et `collected_at` sur chaque entrée ;
- **respect des droits** : usage interne de recherche, pas de republication des contenus, citation des sources.

### 8.3 Prochaine étape

Développer les **scripts d'extraction automatisée** (livrable 2) pour les sources retenues : un module par source, sortie commune en JSON Lines selon le schéma de la section 3.

---

## 9. Références

- Nakamura K., Levy S., Wang W. Y. (2020). *r/Fakeddit: A New Multimodal Benchmark Dataset for Fine-grained Fake News Detection*. LREC 2020. [arXiv:1911.03854](https://arxiv.org/abs/1911.03854). Dépôt : [github.com/entitize/Fakeddit](https://github.com/entitize/Fakeddit)
- Shu K., Mahudeswaran D., Wang S., Lee D., Liu H. (2018). *FakeNewsNet: A Data Repository with News Content, Social Context and Spatialtemporal Information*. [arXiv:1809.01286](https://arxiv.org/abs/1809.01286). Dépôt : [github.com/KaiDMML/FakeNewsNet](https://github.com/KaiDMML/FakeNewsNet) *(source écartée)*
- *Multimodal Fake News Detection: A Survey* (article de synthèse fourni dans les ressources du projet)
- Google Fact Check Tools API : [developers.google.com/fact-check/tools/api](https://developers.google.com/fact-check/tools/api), [référence `claims:search`](https://developers.google.com/fact-check/tools/api/reference/rest/v1alpha1/claims/search)
- NewsData.io : [documentation](https://newsdata.io/documentation), [tarifs](https://newsdata.io/pricing), [conditions d'utilisation](https://newsdata.io/terms) *(source écartée)*
- Flux RSS : [Le Monde](https://www.lemonde.fr/rss/une.xml), [franceinfo](https://www.francetvinfo.fr/titres.rss), [BBC News World](https://feeds.bbci.co.uk/news/world/rss.xml)
- Outils de recherche : [Hugging Face Datasets](https://huggingface.co/datasets), [Kaggle](https://www.kaggle.com/datasets), [Google Dataset Search](https://datasetsearch.research.google.com/), [public-apis.io](https://public-apis.io/)
