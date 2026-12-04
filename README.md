# CheckIt.AI — Pipeline de données multimodales pour la détection de fake news

Pipeline d'acquisition et de préparation de publications **texte + image** destinées à entraîner un détecteur de fake news :

1. **Extraction** (`run_extraction.py`) : collecte automatique depuis 3 sources, validation des liens d'images,
   sauvegarde dans un format commun (JSON Lines) ;
2. **Transformation** (`run_transformation.py`) : nettoyage, normalisation, unification des labels (vrai / faux),
   vérification de l'association texte-image, génération de colonnes, contrôles qualité, export Parquet + CSV.

```mermaid
flowchart LR
    S[3 sources] -->|run_extraction.py| R[(data/raw/*.jsonl)]
    R -->|run_transformation.py| P[(data/processed/publications.parquet)]
    P --> M[Entraînement du détecteur]
```

| Source | Type | Labels vrai/faux | Langues | Méthode |
|---|---|---|---|---|
| **Fakeddit** | Dataset académique (posts Reddit) | Oui : 2, 3 ou 6 classes (supervision distante) | EN | Lecture de fichiers TSV |
| **Google Fact Check Tools API** | API REST de vérifications | Oui : verdict des fact-checkers | FR, EN | API REST + balise `og:image` |
| **Flux RSS** (Le Monde, franceinfo, BBC) | Flux d'actualité officiels | Non | FR, EN | `feedparser` |

| Document | Contenu |
|---|---|
| [docs/01_rapport_exploration_sources.md](docs/01_rapport_exploration_sources.md) | Choix et caractéristiques des sources |
| [docs/02_explication_scripts.md](docs/02_explication_scripts.md) | Choix techniques de l'extraction |
| [docs/03_explication_transformation.md](docs/03_explication_transformation.md) | Choix techniques de la transformation |
| [docs/04_schema_donnees.md](docs/04_schema_donnees.md) | Schéma de données (modèle conceptuel, rôles IA, schéma physique) |
| [docs/05_flux_etl.md](docs/05_flux_etl.md) | Flux ETL Airflow, choix et sécurité de la base PostgreSQL, preuves d'exécution |
| [docs/06_plan_monitoring.md](docs/06_plan_monitoring.md) | KPI du pipeline, tableau de bord, journaux, alertes, gestion des erreurs, fréquence des vérifications |

---

## 1. Installation

Prérequis : Python 3.11 ou plus récent.

```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# macOS / Linux
source .venv/bin/activate

pip install -r requirements.txt
```

## 2. Configuration

### 2.1 Clé API Google Fact Check (obligatoire pour la source `factcheck`)

1. Dans la [console Google Cloud](https://console.cloud.google.com), créer un projet.
2. *API et services → Bibliothèque* : activer **Fact Check Tools API**.
3. *Identifiants → Créer des identifiants → Clé API*. Restreindre la clé à « Fact Check Tools API ».
4. Copier `.env.example` en **`.env`** et y coller la clé :

```bash
cp .env.example .env
# puis éditer .env :  GOOGLE_FACTCHECK_API_KEY=votre_cle
```

> ⚠️ La clé va dans `.env` (ignoré par Git), **jamais** dans `.env.example` ni dans le code.

### 2.2 Fichiers Fakeddit (obligatoires pour la source `fakeddit`)

Télécharger le dataset v2.0 depuis le lien Google Drive indiqué sur
[github.com/entitize/Fakeddit](https://github.com/entitize/Fakeddit), dossier `multimodal_only_samples`,
et placer les fichiers `.tsv` dans `data/source/fakeddit/` :

```
data/source/fakeddit/multimodal_test_public.tsv
data/source/fakeddit/multimodal_validate.tsv
data/source/fakeddit/multimodal_train.tsv
```

Les fichiers lus sont définis dans `config/config.yaml` (`sources.fakeddit.files`).

### 2.3 Paramètres (`config/config.yaml`)

Tous les paramètres modifiables sont dans ce fichier (aucune modification du code n'est nécessaire) :

| Section | Paramètres principaux |
|---|---|
| `general` | User-Agent, délai d'attente, nombre de nouvelles tentatives, pause entre requêtes (et exceptions par domaine), validation des images |
| `paths` | Dossiers de sortie (`data/raw`), des sources (`data/source`) et des logs |
| `sources.fakeddit` | Fichiers à lire, taille de l'échantillon (`limit`), graine aléatoire |
| `sources.factcheck` | Liste des fact-checkers et langues, taille de page, nombre de pages, motifs d'images génériques |
| `sources.rss` | Liste des flux (nom, URL, langue) |
| `enabled` | Chaque source peut être désactivée |

Ajouter un flux RSS = ajouter une ligne dans `sources.rss.feeds`.

## 3. Utilisation

```bash
python run_extraction.py                          # toutes les sources activées dans la config
python run_extraction.py --sources rss,factcheck  # seulement certaines sources
python run_extraction.py --limit 50               # 50 éléments max par source (test rapide)
python run_extraction.py --no-image-check         # sans validation des liens d'images
python run_extraction.py --log-level DEBUG        # logs détaillés
python run_extraction.py --help
```

Le script s'exécute **sans aucune intervention**. Relancer le script ne crée **pas de doublons** :
les publications déjà extraites sont reconnues et ignorées.

### Durées indicatives (première exécution, avec validation des images)

| Source | Volume par défaut | Durée |
|---|---|---|
| RSS | ~75 articles | ~1 min |
| Fact Check | 7 fact-checkers × 100 vérifications | ~10 min |
| Fakeddit | 1 000 publications | ~5 min |

Les exécutions suivantes sont beaucoup plus rapides pour RSS et Fact Check (seules les nouveautés sont traitées).
Chaque exécution Fakeddit tire **1 000 nouvelles** publications.

### Codes de sortie

| Code | Signification |
|---|---|
| `0` | Toutes les sources ont réussi |
| `1` | Au moins une source a échoué (les autres ont été extraites normalement) |
| `2` | Erreur de configuration : rien n'a été extrait |

### Exécution planifiée

Linux / macOS (`crontab -e`), toutes les heures :
```
0 * * * * cd /chemin/extract_data && .venv/bin/python run_extraction.py --sources rss,factcheck
```

Windows (Planificateur de tâches), toutes les heures :
```
schtasks /create /tn "CheckItAI-extraction" /sc hourly /tr "C:\chemin\extract_data\.venv\Scripts\python.exe C:\chemin\extract_data\run_extraction.py --sources rss,factcheck"
```

Pour une orchestration complète (extraction → transformation → chargement en base), voir la section
[ETL avec Airflow](#etl-avec-airflow).

## 4. Transformation

Transforme les données brutes de `data/raw/` en un jeu de données prêt pour l'entraînement.

```bash
python run_transformation.py                     # ~1 s
python run_transformation.py --download-images   # + téléchargement des images valides (5 à 10 min la 1re fois)
```

| Étape | Traitement |
|---|---|
| **Lecture** | Lecture des JSONL, contrôle des champs obligatoires, aplatissement du champ `extra` en colonnes |
| **Nettoyage** | Textes (Unicode, espaces, apostrophes), titres « bouche-trou » supprimés, dates UTC, doublons d'affirmations et d'URL |
| **Labels** | Verdicts d'origine → `classe_fine` → **`label_binaire` (vrai / faux, cible du modèle)** ; `usage` (entrainement / inference / exclu) |
| **Images** | Validation (taille ≥ 100 px, image non partagée par plus de 3 publications) ; option : téléchargement + empreinte SHA-256 |
| **Colonnes** | `texte_modele` (sans fuite du verdict), `est_multimodale`, `label_binaire_num`, longueurs, année… |
| **Contrôles** | 14 contrôles qualité (15 avec le téléchargement des images) ; un contrôle bloquant en échec **empêche l'export** |
| **Export** | `data/processed/publications.parquet` (référence) + `.csv` (consultation, séparateur `;`) |

Toutes les règles sont dans la configuration, établies à partir de
[notebooks/03_exploration_transformation.ipynb](notebooks/03_exploration_transformation.ipynb) :

| Fichier | Contenu |
|---|---|
| `config/transform.yaml` | Chemins, titres bouche-trou, dédoublonnage, seuils d'image, renommage, colonnes supprimées, export |
| `config/label_mapping.yaml` | Classes et leur label binaire, règles par mots-clés des verdicts Fact Check, correspondance Fakeddit |

**Reproductible** : les données brutes ne sont jamais modifiées, deux exécutions sur les mêmes entrées donnent
un fichier identique, et le rapport contient l'empreinte de chaque entrée (données et configuration).

| Code de sortie | Signification |
|---|---|
| `0` | Jeu de données exporté |
| `1` | Contrôle qualité bloquant en échec : rien n'est exporté |
| `2` | Configuration ou données d'entrée invalides |

**Utiliser le jeu de données pour l'entraînement :**

```python
import pandas as pd
df = pd.read_parquet("data/processed/publications.parquet")
train = df[(df["usage"] == "entrainement") & df["est_multimodale"]]
X_texte, X_image, y = train["texte_modele"], train["image_url"], train["label_binaire_num"]  # 1 = faux
```

> ⚠️ Ne pas utiliser `source`, `editeur`, `domaine`, `subreddit`, `verdict_original` ni `texte` comme entrées du modèle :
> ils révèlent la réponse (voir [docs/04_schema_donnees.md](docs/04_schema_donnees.md), section 5.3).

### ETL avec Airflow

Le DAG [dags/checkit_etl.py](dags/checkit_etl.py) automatise tout le flux, une fois par jour : 3 extractions en
parallèle → 6 tâches de transformation (dont les contrôles qualité) → export, chargement dans **PostgreSQL**,
vérification. Airflow et les bases tournent dans Docker (Airflow ne fonctionne pas nativement sous Windows).

```powershell
copy .env.example .env             # puis renseigner les secrets (voir les commandes de génération dans le fichier)
docker compose up -d --build       # Airflow 3.3 + PostgreSQL du projet
# Interface : http://localhost:8080  (admin / AIRFLOW_ADMIN_PASSWORD du .env)
docker compose down                # arrêt (données conservées)
```

| Base PostgreSQL du projet (`127.0.0.1:5433`, base `checkit`) | |
|---|---|
| Schéma | 7 tables du modèle conceptuel + `chargement` (historique des runs) — [db/sql/](db/sql/) |
| Rôles | `etl_writer` (le DAG : lecture / écriture, sans suppression) ; `ml_reader` (vues `dataset_*` uniquement) |
| Sécurité | Mots de passe SCRAM-SHA-256, moindre privilège, auteurs chiffrés (pgcrypto, AES-256) |
| Pour l'entraînement | `SELECT * FROM dataset_entrainement` (rôle `ml_reader`) |
| Vérification | [db/verifie_securite.py](db/verifie_securite.py) : 15 tests de sécurité et de contraintes |

Détails, choix et preuves d'exécution : [docs/05_flux_etl.md](docs/05_flux_etl.md).

### Monitoring et tableau de bord des KPI

20 indicateurs (précision, rapidité, coût) sont mesurés à chaque run et comparés aux seuils de
[config/monitoring.yaml](config/monitoring.yaml). Les écarts sont écrits dans `logs/alertes/alertes.jsonl`
et affichés sur un tableau de bord Streamlit :

```powershell
streamlit run dashboard/tableau_de_bord_kpi.py     # http://localhost:8501 (Docker démarré pour Airflow et la base)
```

| Automatisation | Rôle |
|---|---|
| DAG `checkit_etl` | Mesure les ressources de chaque tâche, écrit une alerte en cas de nouvelle tentative, d'échec ou de seuil dépassé |
| DAG `checkit_surveillance` (horaire) | Vérifie la fraîcheur des données, le taux de succès des runs et l'espace disque |
| Accès du tableau de bord | Lecture seule : rôle PostgreSQL `monitoring_reader`, compte Airflow de rôle Viewer |

Plan complet (seuils, journaux, procédures en cas d'alerte) : [docs/06_plan_monitoring.md](docs/06_plan_monitoring.md).

## 5. Données produites

```
data/raw/<source>/<AAAA-MM-JJ>.jsonl          # extraction : publications brutes (1 ligne JSON = 1 publication)
data/processed/publications.parquet / .csv   # transformation : jeu de données final
data/images/<empreinte>.<ext> + index.json   # transformation --download-images
logs/extraction_<AAAA-MM-JJ>.log             # journal d'exécution (extraction et transformation)
logs/runs/run_<horodatage>.json              # bilan chiffré de chaque extraction
logs/transform_runs/transform_<horodatage>.json  # rapport de chaque transformation
logs/etl_runs/etl_<horodatage>.json          # bilan de chaque run réussi du DAG Airflow (avec les ressources)
logs/etl_runs/echec_<horodatage>.json        # bilan d'une tâche en échec définitif
logs/alertes/alertes.jsonl                   # journal des alertes (1 ligne JSON = 1 alerte)
airflow/logs/                                # logs des tâches Airflow (aussi visibles dans l'interface)
```

Le format du jeu de données final est décrit dans [docs/04_schema_donnees.md](docs/04_schema_donnees.md).

### Format d'une publication brute (extraction)

| Champ | Description |
|---|---|
| `id` | Identifiant unique et stable (`<source>_<identifiant d'origine>`) |
| `source`, `source_type` | Ex. `rss_lemonde` / `rss` ; `factcheck_lemonde.fr` / `api` ; `fakeddit` / `dataset` |
| `url`, `domain` | Lien vers la publication d'origine et son domaine |
| `title`, `text` | Titre (ou affirmation vérifiée) et texte (chapô, titre de la vérification) |
| `image_url` | Image associée **à cette publication** |
| `image_status` | Résultat de la validation : `ok`, `http_404`, `http_403`, `pas_une_image`, `image_supprimee`, `image_generique`, `page_http_403`, `interdit_robots`, `url_absente`… |
| `image_format`, `image_width`, `image_height` | Lus dans l'en-tête de l'image si `image_status = ok` |
| `published_at`, `collected_at` | Dates ISO 8601 UTC |
| `language`, `author` | Langue (ISO 639-1) et auteur |
| `label_raw` | Label **d'origine**, non normalisé (`"Faux"`, `"Mostly False"`, `"0"`…) |
| `label_source` | `fact_checker`, `distant_supervision` ou `none` |
| `extra` | Champs propres à la source (subreddit et labels 3/6 classes, auteur de l'affirmation…) |
| `has_image` | `true` si une URL d'image est présente |

Lecture avec pandas :

```python
import pandas as pd
df = pd.read_json("data/raw/rss/2026-11-13.jsonl", lines=True)
```

## 6. Structure du projet

```
extract_data/
├── run_extraction.py           # point d'entrée de l'extraction
├── run_transformation.py       # point d'entrée de la transformation
├── config/
│   ├── config.yaml             # paramètres de l'extraction
│   ├── monitoring.yaml         # KPI, seuils d'alerte, hypothèses de coût
│   ├── transform.yaml          # paramètres de la transformation
│   └── label_mapping.yaml      # règles de correspondance des labels
├── .env.example                # modèle du fichier de secrets
├── requirements.txt
├── app/
│   ├── helpers/                # modules communs
│   │   ├── config.py           #   lecture de config.yaml et .env
│   │   ├── logger.py           #   logs console + fichier
│   │   ├── http_client.py      #   requêtes HTTP : délai, nouvelles tentatives, pauses, robots.txt
│   │   ├── images.py           #   validation des liens d'images
│   │   ├── cleaning.py         #   nettoyage du texte, des dates et des URL
│   │   ├── schema.py           #   structure commune d'une publication
│   │   └── storage.py          #   écriture JSONL + dédoublonnage
│   ├── extractors/
│   │   ├── __init__.py         #   registre des extracteurs
│   │   ├── base.py             #   classe mère : fetch → parse → clean → save
│   │   ├── fakeddit.py         #   Source 1
│   │   ├── factcheck.py        #   Source 2
│   │   └── rss.py              #   Source 3
│   ├── transform/              # pipeline de transformation
│   │   ├── journal.py          #   journal de chaque étape (lignes, suppressions, détails)
│   │   ├── reader.py           #   1. lecture, contrôle du schéma, aplatissement
│   │   ├── cleaning.py         #   2. nettoyage, normalisation, dédoublonnage, renommage
│   │   ├── labels.py           #   3. mapping des labels
│   │   ├── images.py           #   4. validation / téléchargement des images
│   │   ├── features.py         #   5. génération de colonnes
│   │   ├── checks.py           #   6. contrôles qualité
│   │   └── exporter.py         #   7. export Parquet + CSV
│   ├── load/
│   │   └── postgres.py         # chargement : découpage en tables, upsert, chiffrement, vérification
│   └── monitoring/             # étape 6
│       ├── ressources.py       #   mesure du temps, du CPU, de la mémoire, des requêtes d'une tâche
│       ├── alertes.py          #   journal des alertes
│       ├── kpi.py              #   calcul des KPI et comparaison aux seuils
│       └── collecte.py         #   lecture des bilans, de l'API Airflow et de la base
├── dags/
│   ├── checkit_etl.py          # DAG ETL Airflow
│   ├── checkit_surveillance.py # DAG de surveillance horaire (monitoring)
│   └── checkit_verification_env.py  # DAG de vérification de l'installation
├── airflow/                    # image Docker d'Airflow (Dockerfile + dépendances)
├── db/
│   ├── init/00_init_checkit.sh # initialisation de la base au 1er démarrage
│   ├── sql/                    # rôles, schéma, vues, droits
│   └── verifie_securite.py     # tests de sécurité de la base
├── dashboard/                  # tableau de bord Streamlit des KPI
├── docker-compose.yaml         # Airflow + PostgreSQL
├── notebooks/
│   ├── 02_tests_faisabilite.ipynb          # faisabilité des sources (étape 2)
│   └── 03_exploration_transformation.ipynb # règles de transformation (étape 3)
├── tests/                      # tests automatiques (pytest, sans réseau)
├── docs/                       # rapports, explications, schéma de données
├── data/                       # données (ignorées par Git)
└── logs/                       # journaux (ignorés par Git)
```

## 7. Tests

```bash
python -m pytest            # 170 tests, ~3 s, aucun accès réseau ni base de données
python -m pytest -v         # détail de chaque test
python -m pytest -k transform   # seulement les tests de la transformation
```

## 8. Ajouter une source

1. Créer `app/extractors/ma_source.py` avec une classe héritant de `BaseExtractor`
   et implémentant `fetch()` (récupération) et `parse()` (conversion en `Publication`) ;
2. l'ajouter au registre `EXTRACTORS` dans `app/extractors/__init__.py` ;
3. ajouter sa section dans `config/config.yaml`.

## 9. Légalité et bonnes pratiques

- Canaux officiels en priorité : téléchargement du dataset, API, flux RSS.
- Le seul scraping est la lecture de la balise `og:image` des pages de vérification :
  `robots.txt` est vérifié avant chaque domaine, et un refus (`HTTP 403`) est respecté (aucun contournement).
- User-Agent explicite, pause entre les requêtes, nouvelles tentatives limitées.
- Les contenus ne sont pas republiés : usage interne de recherche, sources citées.
