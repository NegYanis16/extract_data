# Scripts d'extraction : cheminement et choix techniques

**Projet :** CheckIt.AI, pipeline d'acquisition de données multimodales
**Étape :** 2, scripts d'extraction automatisée
**Objet de ce document :** expliquer comment le code est construit et **pourquoi**, pour pouvoir le présenter et le défendre.

---

## Sommaire

1. [Démarche : de l'exploration au code](#1-démarche--de-lexploration-au-code)
2. [Vue d'ensemble de l'architecture](#2-vue-densemble-de-larchitecture)
3. [Le parcours d'une publication](#3-le-parcours-dune-publication)
4. [Les modules communs (`app/helpers/`)](#4-les-modules-communs-apphelpers)
5. [Les extracteurs (`app/extractors/`)](#5-les-extracteurs-appextractors)
6. [L'orchestrateur (`run_extraction.py`)](#6-lorchestrateur-run_extractionpy)
7. [Robustesse : ce qui peut mal tourner et comment c'est géré](#7-robustesse--ce-qui-peut-mal-tourner-et-comment-cest-géré)
8. [Quotas, légalité et sécurité](#8-quotas-légalité-et-sécurité)
9. [Tests automatiques](#9-tests-automatiques)
10. [Problèmes rencontrés et corrections](#10-problèmes-rencontrés-et-corrections)
11. [Limites connues et suite](#11-limites-connues-et-suite)
12. [Questions probables et réponses](#12-questions-probables-et-réponses)

---

## 1. Démarche : de l'exploration au code

Le code n'a pas été écrit d'un bloc. Chaque phase a été validée avant la suivante :

| Phase | Ce qui a été fait | Pourquoi dans cet ordre |
|---|---|---|
| 0. Environnement | `.venv`, `requirements.txt`, `.gitignore`, `.env.example` | Base reproductible ; protéger les secrets dès le départ |
| 1. Tests de faisabilité | Notebook qui interroge les vraies sources | **Ne pas coder à l'aveugle** : connaître la vraie structure des réponses |
| 2. Modules communs | Configuration, logs, HTTP, images, nettoyage, schéma, stockage | Ce que toutes les sources partagent, écrit une seule fois |
| 3. Classe mère + RSS | `base.py`, `rss.py` | La source la plus simple sert à valider l'architecture |
| 4. Fact Check | `factcheck.py` | API + clé + scraping léger : plus de cas d'erreur |
| 5. Fakeddit | `fakeddit.py` | Gros volume : contraintes de mémoire et de durée |
| 6. Orchestrateur | `run_extraction.py` | Un point d'entrée unique, exécutable sans intervention |
| 8. Tests | 62 tests `pytest` | Garantir que tout continue de fonctionner |
| 9. Documentation | README + ce document | Transmission |

**Le notebook de faisabilité a changé le code.** Sans lui, plusieurs problèmes n'auraient été découverts qu'en production :

| Constat de la phase 1 | Conséquence dans le code |
|---|---|
| Chaque média RSS déclare l'image avec une balise différente | Fonction `rss_image_url()` qui teste les 3 balises |
| franceinfo ne déclare pas sa langue | Langue définie dans `config.yaml` pour chaque flux |
| `pageSize=100` accepté par l'API Fact Check | 1 requête = 100 vérifications |
| `francetvinfo.fr` ne renvoie rien dans l'API | Retiré de la liste des fact-checkers |
| AFP et Libération répondent `HTTP 403` aux robots | Refus respecté et mémorisé (`blocked_domains`) |
| Verdicts non standardisés (`False`, `Faux`, `FAUX`…) | Verdict brut conservé (`label_raw`), normalisation reportée |
| Codes `6_way_label` de Fakeddit non documentés | Signification déduite du croisement subreddit × label |

---

## 2. Vue d'ensemble de l'architecture

```mermaid
flowchart TD
    CLI["run_extraction.py<br/>(orchestrateur)"] --> CFG["helpers/config.py<br/>config.yaml + .env"]
    CLI --> REG["extractors/__init__.py<br/>registre EXTRACTORS"]
    REG --> FK["FakedditExtractor"]
    REG --> FC["FactCheckExtractor"]
    REG --> RSS["RssExtractor"]
    FK & FC & RSS -->|héritent de| BASE["BaseExtractor<br/>fetch → parse → clean → save"]
    BASE --> HTTP["helpers/http_client.py"]
    BASE --> IMG["helpers/images.py"]
    BASE --> CLEAN["helpers/cleaning.py"]
    BASE --> SCH["helpers/schema.py<br/>Publication"]
    BASE --> STO["helpers/storage.py<br/>JSONL + dédoublonnage"]
    STO --> RAW[("data/raw/&lt;source&gt;/&lt;date&gt;.jsonl")]
    CLI --> RUN[("logs/runs/run_*.json")]
```

**Deux principes structurent le code :**

1. **Séparer ce qui est commun de ce qui est spécifique.** Tout ce qui ne dépend pas de la source (réseau, nettoyage, sauvegarde, gestion d'erreurs, statistiques) est écrit une seule fois. Un extracteur ne contient que ce qui lui est propre : comment récupérer les données (`fetch`) et comment les lire (`parse`).
2. **Un format commun (`Publication`).** Les 3 sources produisent exactement la même structure. La suite du pipeline (transformation, chargement) n'aura jamais à savoir d'où vient une publication.

---

## 3. Le parcours d'une publication

Exemple : un article du flux RSS du Monde.

```mermaid
sequenceDiagram
    participant R as run_extraction.py
    participant E as RssExtractor (BaseExtractor.run)
    participant H as HttpClient
    participant S as JsonlStorage
    R->>E: run()
    E->>H: fetch() : GET flux RSS
    H-->>E: XML → feedparser → articles
    loop pour chaque article
        E->>E: parse() → Publication
        E->>S: is_known(id) ?
        alt déjà extrait
            E->>E: ignoré (aucune requête)
        else nouveau
            E->>E: clean() : texte, URL, domaine
            E->>H: GET image (64 premiers Ko)
            H-->>E: statut, format, dimensions
            E->>S: save() par lots de 50
        end
    end
    E-->>R: ExtractionStats (bilan)
```

Les 4 fonctions demandées par le sujet (**connexion, parsing, nettoyage, sauvegarde**) correspondent exactement aux 4 méthodes `fetch()`, `parse()`, `clean()` et `save()`.

---

## 4. Les modules communs (`app/helpers/`)

### `config.py` : paramètres et secrets

- **`config.yaml`** contient tout ce qui est modifiable sans toucher au code : flux, fact-checkers, limites, délais.
- **`.env`** contient le seul secret (la clé API). Il est ignoré par Git ; `.env.example` sert de modèle vide.
- `yaml.safe_load` plutôt que `yaml.load` : un fichier YAML ne peut pas exécuter de code.
- `get_secret()` lève une erreur **explicite** si la clé manque (« renseigner GOOGLE_FACTCHECK_API_KEY dans .env ») plutôt qu'une erreur obscure plus loin.

### `logger.py` : journalisation

- Deux sorties : la **console** (suivi en direct) et un **fichier par jour** dans `logs/`, indispensable quand le script tourne sans surveillance.
- Chaque ligne indique l'heure, le niveau et le module d'origine (`extractor.factcheck`…).
- Les bibliothèques tierces sont limitées aux avertissements. Raison de sécurité : en mode détaillé, `urllib3` afficherait les URL complètes, **clé API comprise**.

### `http_client.py` : un seul point d'accès au réseau

Toutes les requêtes passent par `HttpClient`, ce qui garantit que les mêmes règles s'appliquent partout :

| Règle | Implémentation | Pourquoi |
|---|---|---|
| Délai d'attente | `timeout=15` sur chaque requête | Le script ne reste jamais bloqué |
| Nouvelles tentatives | `urllib3.Retry` : 3 essais sur 429/5xx, délai croissant (2 s, 4 s, 8 s) | Les erreurs temporaires sont fréquentes |
| Respect de `Retry-After` | `respect_retry_after_header=True` | Si l'API dit « attendez 30 s », on attend |
| Connexion impossible | 1 seul nouvel essai | Un serveur disparu (erreur DNS) ne reviendra pas dans 8 s |
| Pause par domaine | Mémorise l'heure de la dernière requête par domaine | Ne pas surcharger un site |
| Pauses différenciées | 1 s par défaut, 0,2 s pour les CDN d'images (configurable) | Les CDN supportent un trafic massif, pas les sites de presse |
| `robots.txt` | `urllib.robotparser`, une lecture par domaine (cache) | Légalité du scraping |
| User-Agent | `CheckItAI-FakeNewsResearch/0.1 (...)` | Transparence vis-à-vis des sites |

### `images.py` : validation des liens d'images

Choix de l'étape : **valider le lien sans télécharger l'image** (le téléchargement relève de la transformation).

1. Requête en *streaming* (`stream=True`) : on ne lit que les **64 premiers Ko** ;
2. contrôle du code HTTP (`200`) et de l'en-tête `Content-Type: image/…` ;
3. Pillow lit l'en-tête du fichier : **format réel et dimensions**, sans décoder toute l'image ;
4. cas particulier : Imgur redirige les images supprimées vers une image générique `removed.png`, qui serait sinon acceptée à tort.

La fonction **ne lève jamais d'exception** : elle renvoie toujours un statut (`ok`, `http_404`, `timeout`…). Une image défaillante ne doit pas interrompre l'extraction, et le statut indique à l'étape suivante quelles publications sont réellement multimodales.

### `cleaning.py` : nettoyage léger

Le nettoyage à l'extraction **rend les champs homogènes sans en changer le sens** :

| Fonction | Exemple |
|---|---|
| `clean_text()` | `"<p>L&rsquo;AFP  &amp; le <b>Monde</b></p>"` → `"L'AFP & le Monde"` ; texte vide → `None` |
| `to_iso_utc()` | timestamp `1560491936.0`, `struct_time` ou ISO avec fuseau → `"2019-06-14T05:58:56Z"` |
| `clean_url()` | retire `#xtor=…`, `utm_*` (paramètres de suivi publicitaire) |
| `extract_domain()` | `https://www.lemonde.fr/…` → `lemonde.fr` |

Toutes les dates sont converties en **UTC** : comparer des dates de Paris (+01:00) et de Londres (GMT) sans fuseau commun produirait des erreurs.

### `schema.py` : le contrat de données

La classe `Publication` (un `dataclass`) reprend le schéma défini dans le rapport de l'étape 1.

- Les champs **communs** sont typés et documentés ; les champs **propres à une source** (subreddit, labels sur 6 classes, auteur de l'affirmation…) vont dans `extra`. Le schéma reste stable, et rien n'est perdu.
- `make_id()` crée un identifiant **stable** : l'identifiant d'origine s'il est court (`fakeddit_c0gl7r`), sinon une empreinte SHA-1 de l'URL. La même publication donne toujours le même identifiant, ce qui rend le dédoublonnage possible.
- `is_valid()` : une publication sans titre ni texte est rejetée.

### `storage.py` : sauvegarde JSON Lines

- **Pourquoi JSONL** (une publication par ligne) plutôt qu'un fichier JSON unique : on ajoute des lignes sans relire tout le fichier ; une ligne abîmée n'empêche pas de lire les autres ; pandas le lit directement (`read_json(..., lines=True)`).
- **Pourquoi pas CSV** : il gère mal les textes avec retours à la ligne et guillemets, les champs imbriqués (`extra`) et les types.
- **Dédoublonnage** : au démarrage, les identifiants de tous les fichiers déjà écrits sont chargés dans un `set` (recherche instantanée). Une publication déjà connue n'est jamais réécrite.
- `ensure_ascii=False` : les accents restent lisibles dans les fichiers.

---

## 5. Les extracteurs (`app/extractors/`)

### `base.py` : la classe mère

`BaseExtractor` est une **classe abstraite** (`ABC`) : Python refuse de créer un extracteur qui n'implémente pas `fetch()` et `parse()`. C'est le patron de conception **« méthode modèle »** (*template method*) : la classe mère fixe le déroulé (`run()`), les sous-classes fournissent les étapes spécifiques.

Points importants de `run()` :

- **`fetch()` est un générateur** (`yield`) : les éléments sont traités un par un, jamais tous chargés en mémoire ;
- **dédoublonnage avant le nettoyage** : une publication déjà connue est écartée *avant* la validation de son image. C'est pourquoi une 2ᵉ exécution RSS prend 0,1 s au lieu de 74 s ;
- **sauvegarde par lots de 50** : en cas d'interruption, au plus 50 publications sont perdues ;
- **`ExtractionStats`** : bilan chiffré (récupérés, nouveaux, déjà connus, invalides, erreurs, statuts des images, durée) ;
- **option `max_items`** (`--limit`) gérée une seule fois pour toutes les sources.

### `rss.py` : flux RSS

- Le flux est téléchargé avec le client HTTP commun (délai, nouvelles tentatives, User-Agent), puis lu par `feedparser`.
- `rss_image_url()` gère les 3 balises constatées : `<media:content>` (Le Monde), `<enclosure>` (franceinfo), `<media:thumbnail>` (BBC).
- Identifiant : le `<guid>` de l'article, ou à défaut son URL.
- Un flux injoignable est ignoré, les autres sont lus.

### `factcheck.py` : API Google Fact Check

- **Interrogation par fact-checker** (`reviewPublisherSiteFilter`) : pas besoin d'inventer des mots-clés de recherche, et on contrôle la liste des sources de labels.
- **Pagination** par `nextPageToken`, plafonnée par `max_pages` (maîtrise du quota).
- **Contenu d'une publication** : `title` = **l'affirmation vérifiée** (ce que le modèle devra classer), `text` = titre de l'article de vérification, `label_raw` = verdict brut.
- **Image** : l'API n'en fournit pas. `clean()` est surchargée pour lire la balise `og:image` de la page de vérification, puis appelle `super().clean()` (l'héritage sert ici à **étendre** le comportement commun).
- **Images génériques** : Le Monde et Full Fact utilisent souvent la même image par défaut pour toutes leurs pages. Associée au texte, elle serait trompeuse. Les motifs sont listés dans `config.yaml` et ces images sont marquées `image_generique`.
- **Deux niveaux d'erreur** : une clé refusée (`ApiError`) arrête la source immédiatement (inutile d'insister) ; une erreur sur un seul fact-checker fait passer au suivant.

### `fakeddit.py` : dataset Fakeddit

- **Lecture par morceaux** (`chunksize=50 000`) : le fichier d'entraînement fait 156 Mo.
- **Échantillonnage aléatoire en mémoire limitée** : chaque ligne éligible reçoit un nombre aléatoire et on ne garde que les `limit` plus petits (`nsmallest`). C'est un tirage uniforme sur l'ensemble des fichiers, alors que la mémoire ne contient jamais plus d'un morceau et `limit` lignes.
- **Reproductible** (graine fixe) et **sans répétition** : les lignes déjà extraites sont exclues *avant* le tirage. Chaque exécution apporte de nouvelles publications.
- **Labels** : `label_raw` garde la valeur d'origine (`"0"`/`"1"`), les labels sur 3 et 6 classes et leur signification sont dans `extra`.
- **Commentaires Reddit** (images retouchées de r/photoshopbattles) : rattachés à leur post par `linked_submission_id`, l'URL est construite en conséquence.

---

## 6. L'orchestrateur (`run_extraction.py`)

| Élément | Rôle |
|---|---|
| `argparse` | Options `--sources`, `--limit`, `--config`, `--log-level`, `--no-image-check`, aide intégrée (`--help`) |
| Registre `EXTRACTORS` | Associe un nom de source à sa classe. Ajouter une source = 1 ligne, l'orchestrateur ne change pas |
| Isolation des sources | Chaque source est lancée dans son propre `try` : une erreur (même au démarrage, ex. clé absente) n'empêche pas les autres |
| Bilan JSON | `logs/runs/run_<horodatage>.json` : servira au futur tableau de bord des KPI |
| Codes de sortie | `0` succès, `1` une source a échoué, `2` configuration invalide |

**Pourquoi des codes de sortie ?** C'est le langage commun entre un script et un ordonnanceur (cron, Planificateur de tâches, Airflow). Airflow marque une tâche en échec si le code est différent de 0. La distinction `1`/`2` indique si le problème est ponctuel (une source indisponible) ou demande une intervention (configuration).

---

## 7. Robustesse : ce qui peut mal tourner et comment c'est géré

| Situation | Comportement | Où |
|---|---|---|
| Serveur lent | Abandon après 15 s | `http_client.py` |
| Erreur temporaire (429, 500, 503) | 3 nouvelles tentatives, délai croissant, respect de `Retry-After` | `http_client.py` |
| Serveur inexistant (DNS) | 1 seul nouvel essai | `http_client.py` |
| Lien d'image mort, supprimé, pas une image | Statut enregistré, publication conservée | `images.py` |
| Un élément mal formé | Ignoré, compté dans `errors`, trace dans le log | `base.py` |
| Un flux ou un fact-checker en erreur | Ignoré, les autres continuent | `rss.py`, `factcheck.py` |
| Clé API invalide | Arrêt immédiat de la source, message explicite | `factcheck.py` |
| Clé API absente | Source en échec, les autres sources tournent | `run_extraction.py` |
| Fichier Fakeddit absent | Source en échec, message avec le chemin attendu | `fakeddit.py` |
| Interruption en cours d'exécution | Au plus un lot de 50 perdu ; le reste est sauvegardé (`finally`) | `base.py` |
| Relance du script | Aucun doublon, aucune requête inutile | `storage.py`, `base.py` |
| Ligne JSONL corrompue | Ignorée à la relecture, avec avertissement | `storage.py` |
| Champ manquant (auteur, date…) | `None` explicite, pas d'erreur | `cleaning.py`, `schema.py` |
| Fichier de configuration invalide | Arrêt avant toute extraction, code `2` | `run_extraction.py` |

---

## 8. Quotas, légalité et sécurité

### Quotas des API

- Fact Check : `page_size` et `max_pages` plafonnent le nombre de requêtes par exécution ; le code 429 (quota dépassé) déclenche les nouvelles tentatives, puis l'arrêt propre de la source.
- Le dédoublonnage évite de revalider ce qui est déjà connu.

### Légalité du scraping

- **Canaux officiels d'abord** : dataset téléchargé, API, flux RSS (prévus pour être lus par des programmes).
- **Seul scraping** : la balise `og:image` des pages de vérification (une balise de métadonnées que les sites publient pour être reprise, par exemple par les réseaux sociaux).
- `robots.txt` vérifié avant chaque domaine ; **refus `403` respecté** et mémorisé. Il aurait été techniquement facile de se faire passer pour un navigateur : c'est un contournement délibéré du refus d'un site, donc exclu.
- Selenium et Scrapy n'ont pas été utilisés : aucune source n'exige d'exécuter du JavaScript ni de parcourir un site entier.

### Sécurité de la clé API

- Uniquement dans `.env` (ignoré par Git), restreinte à « Fact Check Tools API » dans la console Google (principe du moindre privilège).
- Jamais journalisée : les paramètres de requête ne sont pas écrits dans les logs, et `_redact()` masque la clé dans les messages d'erreur (`requests` y inclut l'URL complète). **Un test automatique le vérifie.**

---

## 9. Tests automatiques

62 tests `pytest`, exécutés en ~1 s, **sans accès au réseau**.

**Injection de dépendance** : les extracteurs reçoivent leur client HTTP en paramètre au lieu de le créer. En test, on leur fournit un faux client (`FakeHttp`) qui associe chaque URL à une réponse préparée. On peut ainsi simuler un 403, une clé invalide ou un flux cassé de façon fiable et reproductible.

Les cas testés reprennent les **situations réelles rencontrées** : les 3 balises RSS, le 403 de l'AFP, l'erreur `400 API_KEY_INVALID`, l'image par défaut du Monde, la redirection Imgur, les commentaires Reddit, le paramètre `#xtor=`. Chaque problème découvert est devenu un test : il ne peut pas réapparaître sans être détecté.

---

## 10. Problèmes rencontrés et corrections

| Problème | Comment il a été détecté | Correction |
|---|---|---|
| Clé API collée dans `.env.example` (fichier versionné) | Vérification avant le premier appel | Clé déplacée dans `.env`, `.env.example` vidé, avant tout commit |
| URL franceinfo avec `#xtor=RSS-3-[lestitres]` | Lecture des premières publications extraites | `clean_url()` |
| Fausse clé → `400` et non `403` : les 7 fact-checkers étaient interrogés inutilement | Test volontaire avec une fausse clé | Lecture de la raison `API_KEY_INVALID` → arrêt immédiat |
| Image par défaut du Monde présentée comme « image de l'article » | Comptage des images identiques | Motifs `generic_image_patterns` → `image_generique` |
| Imgur : image supprimée → redirection | Test sur un lien inexistant | Détection de la redirection vers `removed.png` |
| 1 000 validations d'images ≈ 15 min | Calcul à partir de la pause par domaine | Pause de 0,2 s pour les CDN d'images (configurable) → ~5 min |
| Serveur disparu réessayé 3 fois (~14 s perdues) | Logs de la phase 5 | 1 seul nouvel essai sur erreur de connexion |
| `num_comments` lu en décimal (`2.0`) | Lecture des sorties | Conversion en entier |

---

## 11. Limites connues et suite

| Limite | Impact | Piste |
|---|---|---|
| Fact Check : l'image `og:image` illustre l'**article de vérification**, pas toujours l'image qui a circulé (parfois une photo d'illustration) | Lien texte-image plus faible que pour Fakeddit | À signaler à l'entraînement ; détecter les images réutilisées par empreinte (transformation) |
| Pas d'image pour AFP et Libération (refus `403`) | 2 des 3 fact-checkers francophones sans image (seul Le Monde en fournit) | Utiles pour le texte et les labels ; demander un accès aux éditeurs |
| Verdicts Fact Check en texte libre | Pas encore exploitables tels quels | Table de correspondance vers des classes communes (transformation) |
| Labels Fakeddit par supervision distante | Labels approximatifs | Les conserver distincts des labels de fact-checkers (`label_source`) |
| Images RSS petites (240 à 650 px) | Qualité visuelle limitée | Suffisant pour un modèle de vision ; à documenter |
| Validation séquentielle des images | ~5 min pour 1 000 images | Parallélisation possible si le volume augmente |

**Étape suivante (transformation)** : téléchargement des images validées, empreinte (hash) pour repérer les doublons et les images génériques, normalisation des labels, export en Parquet.

---

## 12. Questions probables et réponses

**Pourquoi une classe mère plutôt que trois scripts indépendants ?**
Les trois sources partagent 80 % du travail (réseau, nettoyage, validation, sauvegarde, erreurs, statistiques). Avec trois scripts, ce code serait copié trois fois, et une correction devrait être faite trois fois. Ici, une source ne contient que ce qui la distingue.

**Pourquoi ne pas tout faire dans le notebook ?**
Un notebook est fait pour explorer : exécution cellule par cellule, état caché entre les cellules. Un script `.py` s'exécute de bout en bout sans intervention, se teste, se planifie et sera appelé par Airflow.

**Que se passe-t-il si le script est lancé deux fois en même temps ?**
Ce cas n'est pas géré (pas de verrou de fichier) : les deux exécutions pourraient écrire la même publication. En pratique, l'ordonnanceur (cron, Airflow) ne lancera qu'une exécution à la fois ; un verrou pourrait être ajouté si nécessaire.

**Pourquoi garder le label brut au lieu de le normaliser tout de suite ?**
L'extraction doit être fidèle à la source. Si la table de correspondance (`"Trompeur"` → `faux` ou `trompeur` ?) change, on peut la réappliquer sans réextraire. Normaliser à l'extraction ferait perdre l'information d'origine.

**Pourquoi ne pas télécharger les images dès maintenant ?**
Choix de conception : l'extraction collecte et vérifie, la transformation prépare les données pour le modèle. Le statut `image_status` permet de ne télécharger que les images valides.

**Comment être sûr que le texte et l'image correspondent ?**
Ils sont extraits du **même élément** (même item RSS, même ligne du dataset, même page de vérification) et enregistrés dans la **même ligne** JSONL. Les images génériques, qui casseraient ce lien, sont repérées et marquées.

**Comment ajouter une nouvelle source, par exemple NewsData.io ?**
Créer une classe héritant de `BaseExtractor` avec `fetch()` (appel API paginé) et `parse()` (conversion en `Publication`), l'ajouter au registre `EXTRACTORS`, ajouter sa section dans `config.yaml` et sa clé dans `.env`. Rien d'autre ne change.

**Pourquoi 0,2 s de pause pour certains sites et 1 s pour d'autres ?**
Les sites de presse servent des pages HTML générées par leurs serveurs : la politesse impose de les ménager. Les CDN d'images (Reddit, Imgur) sont des infrastructures conçues pour des millions de requêtes ; 5 requêtes par seconde y sont négligeables. Le choix est configurable.
