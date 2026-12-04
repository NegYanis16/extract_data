# Flux ETL avec Apache Airflow : extraction, transformation, chargement

**Projet :** CheckIt.AI, pipeline de données multimodales
**Livrable :** 5, flux ETL (Airflow)
**Objet de ce document :** expliquer comment le flux ETL est automatisé, pourquoi la base PostgreSQL a été choisie, comment elle est sécurisée, et apporter les preuves d'exécution.
**Date :** 20 novembre 2026

---

## Sommaire

1. [Ce que fait le flux, en une phrase](#1-ce-que-fait-le-flux-en-une-phrase)
2. [Installation de l'environnement Airflow](#2-installation-de-lenvironnement-airflow)
3. [Architecture technique](#3-architecture-technique)
4. [Le DAG `checkit_etl`](#4-le-dag-checkit_etl)
5. [Choix de la base de données : PostgreSQL](#5-choix-de-la-base-de-données--postgresql)
6. [Sécurité de la base](#6-sécurité-de-la-base)
7. [Preuves d'exécution](#7-preuves-dexécution)
8. [Problèmes rencontrés et corrections](#8-problèmes-rencontrés-et-corrections)
9. [Limites connues et suite](#9-limites-connues-et-suite)
10. [Questions probables et réponses](#10-questions-probables-et-réponses)

---

## 1. Ce que fait le flux, en une phrase

> Chaque jour, Airflow **extrait** les 3 sources en parallèle, **transforme** les données avec le pipeline de l'étape 3, refuse d'aller plus loin si un contrôle qualité échoue, puis **charge** le résultat dans une base **PostgreSQL normalisée et sécurisée**, sans jamais créer de doublon.

| | Étapes 2 et 3 (avant) | Étape 5 (ETL Airflow) |
|---|---|---|
| Lancement | À la main : `python run_extraction.py` puis `python run_transformation.py` | Automatique, une fois par jour (`@daily`), ou d'un clic dans l'interface |
| Enchaînement | L'utilisateur lance la transformation après l'extraction | Dépendances déclarées : la transformation attend la fin des 3 extractions |
| Erreur passagère (réseau, API) | Il faut relancer | Nouvelle tentative automatique (2 fois, à 2 minutes d'intervalle) |
| Reprise après erreur | Tout relancer | Relancer **seulement** la tâche en échec |
| Stockage final | Fichier Parquet | Fichier Parquet **et** base PostgreSQL (7 entités + historique des chargements) |
| Suivi | Fichiers de log | Interface web : état de chaque tâche, durée, logs, historique des runs |

---

## 2. Installation de l'environnement Airflow

### 2.1 Pourquoi Docker

| Contrainte constatée | Conséquence |
|---|---|
| Le poste est sous **Windows 11** | Airflow **ne fonctionne pas nativement sous Windows** (il dépend de fonctions propres à Linux) |
| Le projet utilise **Python 3.14** | Airflow 3.3 ne prend pas encore en charge Python 3.14 |
| Docker Desktop est déjà installé (32 Go de RAM) | Airflow tourne dans des conteneurs Linux, avec **Python 3.12**, sans toucher au `.venv` du projet |

L'installation suit le guide officiel **« Running Airflow in Docker »** d'Apache Airflow, avec un `docker-compose.yaml` allégé pour un usage local.

### 2.2 Les étapes

```powershell
# 1. Copier le modèle de secrets et renseigner les valeurs (mots de passe, clés)
copy .env.example .env

# 2. Construire l'image et démarrer les services (la 1re fois : ~3 min)
docker compose up -d --build

# 3. Vérifier que tout est sain
docker compose ps

# 4. Ouvrir l'interface : http://localhost:8080  (identifiant : admin, mot de passe : AIRFLOW_ADMIN_PASSWORD du .env)
```

Arrêt : `docker compose down` (les données sont conservées). Remise à zéro complète : `docker compose down -v` (**supprime les bases**).

Les valeurs secrètes du `.env` se génèrent ainsi :

```powershell
python -c "import secrets; print(secrets.token_urlsafe(24))"                                  # mots de passe
python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"         # clé Fernet
```

### 2.3 Vérification de l'installation

Un DAG de test, [dags/checkit_verification_env.py](../dags/checkit_verification_env.py), vérifie que le code du projet est utilisable dans le conteneur :

```powershell
docker compose exec airflow-scheduler airflow dags test checkit_verification_env
```

Résultat obtenu : `Extracteurs disponibles : fakeddit, factcheck, rss`, `Tous les fichiers attendus sont présents.`, `state=success`.

### 2.4 Fichiers de l'environnement

| Fichier | Rôle |
|---|---|
| [docker-compose.yaml](../docker-compose.yaml) | Les 6 services (voir section 3) et leur configuration |
| [airflow/Dockerfile](../airflow/Dockerfile) | Image officielle `apache/airflow:3.3.1-python3.12` + dépendances du projet, installées **une fois** à la construction |
| [airflow/requirements-airflow.txt](../airflow/requirements-airflow.txt) | Les seules bibliothèques utilisées par `app/` (pas pytest, pas Jupyter) |
| [.env.example](../.env.example) | Modèle des secrets (le `.env` réel n'est jamais versionné) |
| [db/init/00_init_checkit.sh](../db/init/00_init_checkit.sh) et [db/sql/](../db/sql/) | Création de la base du projet au premier démarrage |

---

## 3. Architecture technique

```mermaid
flowchart LR
    subgraph Poste["Poste Windows"]
        UI["Navigateur<br/>localhost:8080"]
        SQL["Outil SQL<br/>localhost:5433"]
        subgraph Docker["Docker Compose"]
            API["airflow-apiserver<br/>interface web + API"]
            SCH["airflow-scheduler<br/>planifie ET exécute les tâches<br/>(LocalExecutor)"]
            DP["airflow-dag-processor<br/>lit dags/"]
            PGA[("postgres-airflow<br/>base INTERNE d'Airflow")]
            PGC[("postgres-checkit<br/>base du PROJET")]
        end
        FS["Dossiers du projet<br/>app/ config/ (lecture seule)<br/>data/ logs/"]
    end
    SRC["Sources externes<br/>API Fact Check, flux RSS,<br/>images"]

    UI --> API
    SQL -.->|"rôles etl_writer / ml_reader"| PGC
    API --- PGA
    SCH --- PGA
    DP --- PGA
    SCH -->|"chargement<br/>(rôle etl_writer)"| PGC
    SCH <-->|"lecture / écriture"| FS
    SCH -->|"extraction"| SRC
```

| Service | Rôle | Accessible depuis le poste ? |
|---|---|---|
| `airflow-apiserver` | Interface web et API d'Airflow | Oui, `127.0.0.1:8080` uniquement |
| `airflow-scheduler` | Planifie les runs et **exécute** les tâches (LocalExecutor) | Non |
| `airflow-dag-processor` | Lit les fichiers de `dags/` et détecte les erreurs d'import | Non |
| `airflow-init` | Lancé une fois : migration de la base interne, création du compte admin | Non (s'arrête) |
| `postgres-airflow` | Base **interne** d'Airflow : état des DAG, historique des runs | **Non**, aucun port publié |
| `postgres-checkit` | Base **du projet** : la cible du chargement | Oui, `127.0.0.1:5433` uniquement (outil SQL, futur tableau de bord) |

**Choix d'allègement** par rapport au `docker-compose` officiel :
- **LocalExecutor** au lieu de CeleryExecutor : les tâches s'exécutent dans le conteneur du scheduler. Celery et Redis servent à répartir les tâches sur **plusieurs machines**, inutile en local ;
- **pas de triggerer** : il ne sert qu'aux tâches « différées » (*deferrable operators*), non utilisées ici.

**Le code du projet est monté, pas copié :** `app/` et `config/` sont montés **en lecture seule** (`:ro`) dans les conteneurs. Airflow ne peut pas modifier le code, et une modification du code est prise en compte sans reconstruire l'image.

---

## 4. Le DAG `checkit_etl`

Fichier : [dags/checkit_etl.py](../dags/checkit_etl.py)

### 4.1 Vue d'ensemble

```mermaid
flowchart LR
    subgraph E["extraction (en parallèle)"]
        E1[extraction_fakeddit]
        E2[extraction_factcheck]
        E3[extraction_rss]
    end
    subgraph T["transformation"]
        T1[lecture] --> T2[nettoyage] --> T3[labels] --> T4[images] --> T5[colonnes] --> T6{{controles_qualite}}
    end
    subgraph C["chargement"]
        C1[export_fichiers] --> C2[chargement_postgres] --> C3{{verification_chargement}}
    end
    E1 & E2 & E3 --> T1
    T6 -->|"tous les contrôles<br/>bloquants réussis"| C1
```

12 tâches, regroupées en 3 **TaskGroups** (un par lettre de l'ETL), toutes des **`PythonOperator` simples**.

### 4.2 Les tâches une par une

| Groupe | Tâche | Fonction réutilisée (étapes 2 et 3) | Entrée → sortie |
|---|---|---|---|
| **extraction** | `extraction_fakeddit` / `_factcheck` / `_rss` | `EXTRACTORS[source](...).run()` | Source → `data/raw/<source>/<date>.jsonl` |
| **transformation** | `lecture` | `lit_donnees_brutes`, `verifie_schema`, `aplatit_extra` | JSONL → `lecture.parquet` |
| | `nettoyage` | `applique_nettoyage` | → `nettoyage.parquet` |
| | `labels` | `charge_regles`, `applique_labels` | → `labels.parquet` |
| | `images` | `applique_images` (avec téléchargement) | → `images.parquet` + `data/images/` |
| | `colonnes` | `genere_colonnes` | → `colonnes.parquet` |
| | `controles_qualite` | `applique_controles` | **Échec = arrêt du DAG** |
| **chargement** | `export_fichiers` | `selectionne_colonnes`, `exporte` | → `data/processed/publications.parquet` + `.csv` + rapport |
| | `chargement_postgres` | `decoupe_en_tables`, `charge` (nouveau : [app/load/postgres.py](../app/load/postgres.py)) | Parquet → base PostgreSQL |
| | `verification_chargement` | `verifie_chargement` | Contrôle de la base + bilan `logs/etl_runs/` |

Conformément à la recommandation du sujet, **le DAG reprend directement les fonctions de l'étape 3** : il ne réécrit aucune règle métier. Le seul code nouveau est celui du chargement (`app/load/postgres.py`), testé par [tests/test_load.py](../tests/test_load.py).

### 4.3 Les choix de conception

**1. Une tâche = une étape.** Le sujet demande d'« éviter les tâches trop longues ou non modulaires ». Le découpage en 12 tâches permet :
- de voir **où** un run échoue, et combien de temps prend chaque étape ;
- de **relancer seulement** la tâche en échec (ce qui a servi lors du premier run, voir section 8).

**2. Les données passent par des fichiers, pas par XCom.** Les tâches s'échangent les DataFrames par des fichiers Parquet dans `data/interim/<run>/`. XCom (le mécanisme d'échange d'Airflow) ne transporte que de **petits résumés** (nombre de lignes, journal de l'étape). XCom stocke ses valeurs dans la base interne d'Airflow : il n'est pas fait pour des tableaux de plusieurs milliers de lignes. J'ai vérifié qu'un aller-retour Parquet entre chaque étape donne **exactement** le même résultat que le pipeline d'un seul bloc. Les fichiers intermédiaires sont supprimés en fin de run.

**3. Les imports sont faits dans les fonctions.** Le `dag-processor` relit `checkit_etl.py` toutes les 30 secondes environ. Importer pandas et tout `app/` en haut du fichier ralentirait chaque lecture ; les imports sont donc faits au moment où la tâche s'exécute.

**4. Les opérateurs Airflow 3.** Airflow 3 a déplacé les opérateurs :

```python
from airflow.providers.standard.operators.python import PythonOperator   # et non airflow.operators.python
from airflow.sdk import DAG, TaskGroup
```

### 4.4 Planification et robustesse

| Paramètre | Valeur | Pourquoi |
|---|---|---|
| `schedule` | `@daily` | Les sources (RSS, Fact Check) évoluent chaque jour |
| `catchup` | `False` | Pas de rattrapage des jours passés à l'activation du DAG |
| `max_active_runs` | `1` | Deux runs simultanés écriraient les mêmes fichiers |
| `retries` / `retry_delay` | 2 / 2 min | Une erreur réseau ou d'API passagère se corrige seule |
| `retries` des contrôles et de la vérification | **0** | Une règle violée **ne se corrige pas en réessayant** : inutile d'attendre 4 minutes pour le même échec |
| `execution_timeout` | 30 min (60 min pour l'extraction et les images) | Une tâche bloquée ne bloque pas le DAG indéfiniment |
| `dagrun_timeout` | 3 h | Garde-fou sur le run entier |

**Idempotence : relancer ne casse rien.** Chaque étape peut être rejouée sans effet de bord :

| Étape | Mécanisme |
|---|---|
| Extraction | Dédoublonnage par identifiant (étape 2) : une publication déjà extraite n'est pas réécrite |
| Transformation | Repart du fichier de l'étape précédente ; les données brutes ne sont jamais modifiées |
| Chargement | **Upsert** (`INSERT … ON CONFLICT DO UPDATE`) dans **une seule transaction** : en cas d'erreur, rien n'est écrit |

### 4.5 La connexion à la base

Le DAG se connecte avec le rôle **`etl_writer`**, par la **Connexion Airflow** `checkit_db`. Elle est déclarée par variable d'environnement dans `docker-compose.yaml` :

```yaml
AIRFLOW_CONN_CHECKIT_DB: postgresql://etl_writer:${CHECKIT_ETL_PASSWORD}@postgres-checkit:5432/checkit
```

Le mot de passe reste dans le `.env`. Il n'apparaît ni dans le code du DAG, ni dans l'interface.

---

## 5. Choix de la base de données : PostgreSQL

### 5.1 Comparaison

| Critère | **PostgreSQL** (relationnel) | MongoDB (NoSQL document) | SQLite (fichier) |
|---|---|---|---|
| Correspond au modèle de l'étape 4 (7 entités, relations avec cardinalités) | ✅ 1 entité = 1 table, 1 relation = 1 clé étrangère | ⚠️ Documents imbriqués : la relation « une image illustre N publications » se perd ou se duplique | ✅ |
| Règles de gestion R1 à R12 **imposées par la base** | ✅ `CHECK`, `UNIQUE`, `FOREIGN KEY` | ⚠️ Validation de schéma JSON possible, mais **pas de clé étrangère** | ✅ en partie |
| Données à structure variable | ✅ Les champs propres à une source sont des colonnes facultatives | ✅ Point fort | ✅ |
| **Authentification** | ✅ SCRAM-SHA-256 | ✅ SCRAM | ❌ **Aucune** : quiconque lit le fichier lit les données |
| **Rôles et droits** | ✅ Rôles, `GRANT` table par table, vues | ✅ Rôles par collection | ❌ **Aucun** |
| **Chiffrement de colonnes** | ✅ Extension officielle `pgcrypto` | ⚠️ Chiffrement **automatique** par champ réservé aux éditions Enterprise / Atlas ; sinon, à coder côté application | ❌ |
| Lecture par les outils de ML | ✅ `pandas.read_sql`, vue « à plat » | ⚠️ Documents à aplatir | ✅ |
| Déjà présent dans la stack | ✅ Airflow utilise PostgreSQL pour sa base interne | ❌ Service de plus | ✅ |

**Décision : PostgreSQL.**

1. **Le modèle conceptuel de l'étape 4 est relationnel.** Il a 7 entités et des relations aux cardinalités précises. L'entité IMAGE existe justement parce qu'**une même image illustre plusieurs publications**, ce qui est une clé étrangère.
2. **Les règles de gestion deviennent des contraintes de la base.** Elles ne sont plus seulement vérifiées par `checks.py` : même un programme bogué ou un ajout manuel ne peut pas écrire une donnée qui les viole.
3. **Les 3 exigences de sécurité sont couvertes par des fonctions intégrées** (section 6), sans édition payante.

**Pourquoi pas MongoDB ?** Son principal avantage est d'accepter des documents de structures différentes. Mais l'étape 3 **a déjà harmonisé** les 3 sources dans un format commun. Ce besoin n'existe donc plus au moment du chargement, alors que l'absence de clés étrangères ferait perdre l'intégrité du modèle.

**Pourquoi pas SQLite ?** Il n'a ni authentification ni gestion des rôles : il ne répond pas aux exigences de sécurité du sujet.

### 5.2 Schéma physique

Fichier : [db/sql/02_schema.sql](../db/sql/02_schema.sql). C'est la traduction directe du modèle conceptuel ([docs/04_schema_donnees.md](04_schema_donnees.md), section 2).

```mermaid
erDiagram
    source_donnees ||--|{ publication : "source"
    editeur ||--o{ publication : "editeur"
    chargement ||--o{ publication : "chargement_id"
    image |o--|{ publication : "url_image"
    publication ||--o| verdict : "publication_id"
    verificateur ||--o{ verdict : "verificateur"

    source_donnees { text nom PK  text type_source  text methode_extraction }
    editeur { text nom PK  text role }
    verificateur { text nom PK  text type }
    chargement { bigint id PK  text run_id UK  timestamptz debut  timestamptz fin  text statut  int nb_inserees  int nb_mises_a_jour }
    image { text url_image PK  char64 empreinte  text chemin_local  text format  int largeur  int hauteur  int nb_publications  bool valide  text motif_invalidite }
    publication { text id PK  text source FK  text editeur FK  text url_image FK  bigint chargement_id FK  text url UK  text titre  text texte_modele  text langue  bytea auteur_chiffre  bytea auteur_affirmation_chiffre  timestamptz date_publication  text usage  bool est_multimodale }
    verdict { text publication_id PK  text verificateur FK  text verdict_original  text classe_fine  text label_binaire  smallint label_binaire_num  text origine_label  text fiabilite_label }
```

**Passage du conceptuel au physique :**

| Modèle conceptuel | Implémentation PostgreSQL |
|---|---|
| Entité COLLECTE (horodatage de l'extraction) | Colonne `publication.date_collecte`, **plus** une table `chargement` : 1 ligne par run du DAG (traçabilité, source des KPI de l'étape 5) |
| Publication **fait l'objet de** 0..1 Verdict | La clé primaire de `verdict` **est** la clé étrangère `publication_id` : impossible d'avoir 2 verdicts |
| Publication **est illustrée par** 0..1 Image | Clé étrangère `publication.url_image`, facultative |
| Fakeddit n'a pas de fact-checker | Vérificateur `Fakeddit`, de type `distant_supervision` |

### 5.3 Les règles de gestion dans la base

| Règle (étape 4) | Contrainte PostgreSQL |
|---|---|
| R1 identifiant unique, titre présent | `PRIMARY KEY (id)`, `titre NOT NULL CHECK (length(trim(titre)) > 0)` |
| R2 une seule source | `source NOT NULL REFERENCES source_donnees` |
| R3 au plus un verdict, au plus une image | Clé primaire de `verdict` = clé étrangère ; `url_image` simple colonne |
| R4 label binaire ∈ {vrai, faux} | `CHECK (label_binaire IN ('vrai', 'faux'))` + cohérence avec `label_binaire_num` |
| R5 classe fine parmi les 10 classes | `CHECK (classe_fine IN (...))` |
| R6 entraînement ⇔ label binaire | Vue `violations_regles` (règle sur 2 tables) |
| R7 le RSS n'a jamais de verdict | `CHECK r7_rss_inference` (le RSS est toujours en inférence) + vue `violations_regles` |
| R8 multimodale ⇒ image valide | `CHECK r8_multimodale_a_image` + vue `violations_regles` |
| R9 image valide ≥ 100 px, ≤ 3 publications | `CHECK r9_image_valide` |
| R11 verdict d'origine conservé | `verdict_original NOT NULL`, jamais transformé au chargement |

**Pourquoi une vue pour R6, R7 et R8 ?** Une contrainte `CHECK` ne peut lire **que la ligne qu'elle contrôle**. Ces 3 règles mettent en relation deux tables (publication et verdict, ou publication et image). Elles sont donc vérifiées par la vue `violations_regles`, qui liste les lignes en infraction. La tâche `verification_chargement` **fait échouer le DAG** si cette vue n'est pas vide.

### 5.4 Les vues pour le ML

| Vue | Contenu | Lisible par |
|---|---|---|
| `dataset_entrainement` | Publications `usage = entrainement` **et** multimodales, avec image valide : texte du modèle, image, variables explicatives, cible. **Sans** les champs interdits en entrée du modèle (section 5.3 de l'étape 4) **ni** les données personnelles | `ml_reader`, `etl_writer` |
| `dataset_inference` | Articles RSS récents, sans label | `ml_reader`, `etl_writer` |
| `violations_regles` | Lignes qui violent R6, R7 ou R8 (doit être vide) | `etl_writer` |

Pour le data scientist, l'entraînement se résume à :

```python
df = pd.read_sql("SELECT * FROM dataset_entrainement", connexion_ml_reader)
```

---

## 6. Sécurité de la base

Les 3 exigences du sujet, et ce qui y répond :

### 6.1 Méthode d'authentification

| Mesure | Mise en œuvre |
|---|---|
| Mot de passe obligatoire pour toute connexion réseau | `POSTGRES_HOST_AUTH_METHOD=scram-sha-256` : règle `host all all all scram-sha-256` dans `pg_hba.conf` |
| Mots de passe stockés **hachés**, jamais en clair | `password_encryption = scram-sha-256` (vérifié : `rolpassword` commence par `SCRAM-SHA-256$`) |
| Mots de passe hors du code | Tous dans `.env` (ignoré par Git), transmis en variables psql à l'initialisation : **aucun fichier SQL ne contient de mot de passe** |
| Un mot de passe différent par usage | `CHECKIT_ADMIN_PASSWORD`, `CHECKIT_ETL_PASSWORD`, `CHECKIT_ML_PASSWORD`, générés aléatoirement (24 caractères) |
| Traçabilité des accès | `log_connections=on`, `log_disconnections=on` : chaque connexion et **chaque refus** est journalisé |
| Exposition réseau minimale | Port publié sur `127.0.0.1` seulement ; la base interne d'Airflow n'a **aucun** port publié |

Côté **Airflow** également : connexion à l'interface par identifiant et mot de passe, et clé **Fernet** qui chiffre les mots de passe des Connexions stockées dans la base interne.

### 6.2 Accès limités aux rôles autorisés

Principe du **moindre privilège** : chaque usage a son rôle, avec le minimum de droits ([db/sql/01_roles.sql](../db/sql/01_roles.sql), [db/sql/04_droits.sql](../db/sql/04_droits.sql)).

| Rôle | Connexion | Usage | Tables | Vues | Supprimer / modifier la structure | Déchiffrer |
|---|---|---|---|---|---|---|
| `checkit_owner` | **Non** | Propriétaire des tables | tous | tous | oui | - |
| `etl_writer` | Oui (10 max) | Le DAG Airflow | `SELECT`, `INSERT`, `UPDATE` | `SELECT` | **Non** | **Non** |
| `ml_reader` | Oui (5 max) | Data scientists | **Aucun accès** | `dataset_*` en `SELECT` | **Non** | **Non** |
| superutilisateur | Oui | Administration uniquement, jamais utilisé par le DAG | | | | avec la clé |

Mesures complémentaires :
- `REVOKE ALL ON DATABASE checkit FROM PUBLIC` et `REVOKE ALL ON SCHEMA public FROM PUBLIC` : PostgreSQL donne par défaut à **tout** rôle le droit de se connecter et de créer des objets dans `public`. Ces droits implicites sont retirés ;
- **La vue est une barrière de sécurité.** `ml_reader` n'a accès qu'à `dataset_entrainement`, qui ne contient ni données personnelles ni champs révélant la réponse au modèle. Ce que le data scientist ne doit pas voir lui est **techniquement inaccessible**, et pas seulement « déconseillé ».

### 6.3 Chiffrement des données sensibles

**Quelles données ?** Deux colonnes contiennent des **données personnelles** au sens du RGPD :

| Colonne | Contenu | Exemple |
|---|---|---|
| `auteur` | Pseudos Reddit (Fakeddit) | `Brewtime2` |
| `auteur_affirmation` | Nom de la personne à l'origine d'une affirmation vérifiée (Fact Check) | une personnalité politique |

Ni l'une ni l'autre ne sert à l'entraînement : ce sont des champs d'**analyse** (📊 dans le dictionnaire de l'étape 4). On peut donc les chiffrer sans gêner le ML.

**Comment ?**
- Extension officielle **`pgcrypto`**, fonction `pgp_sym_encrypt` : chiffrement symétrique **AES-256** au format OpenPGP ;
- stockage dans des colonnes `auteur_chiffre` et `auteur_affirmation_chiffre` de type `BYTEA` (binaire) : la donnée en clair **n'est jamais écrite** dans la base ;
- la **clé n'est pas dans la base**. Elle est dans le `.env` (`CHECKIT_ENCRYPTION_KEY`) et transmise par Airflow **en paramètre de requête** à chaque chargement ;
- le droit d'exécuter `pgp_sym_decrypt` est **retiré à tous les rôles applicatifs** : même `etl_writer`, qui chiffre, ne peut pas déchiffrer ;
- la tâche `verification_chargement` contrôle qu'**aucun auteur n'est en clair**. Un texte chiffré par pgcrypto commence toujours par l'octet `0xC3`, l'en-tête d'un paquet OpenPGP.

Ce que stocke la base, et ce qu'obtient l'administrateur **avec la clé** :

```
        id        |              auteur_chiffre                  ->  auteur_en_clair
------------------+--------------------------------------------      ---------------
 fakeddit_d9saxq  | c30d0407030228223207f2119a047dd23a01ad4e…    ->  Brewtime2
 fakeddit_c9iogwx | c30d04070302f22bd145af64d6956bd23b01ca3b…    ->  HeyPrivate
```

**Autres protections :** toutes les valeurs passent par des **paramètres de requête** (`%s` de psycopg2), jamais par concaténation de texte : aucune injection SQL n'est possible.

### 6.4 Vérification automatique

[db/verifie_securite.py](../db/verifie_securite.py) tente 15 actions et vérifie que chacune est **autorisée ou refusée comme prévu**. Un refus attendu doit venir de la **bonne** contrainte, pas d'une autre erreur. Chaque test est annulé (`ROLLBACK`) : rien n'est conservé.

```powershell
Get-Content .env | Where-Object { $_ -match '^CHECKIT_' } | ForEach-Object { $k, $v = $_ -split '=', 2; Set-Item "env:$k" $v }
Get-Content db/verifie_securite.py | docker compose exec -T -e CHECKIT_ETL_PASSWORD -e CHECKIT_ML_PASSWORD airflow-scheduler python -
```

Résultat : **15/15 tests réussis** (détail dans [preuves/05_tests_securite.txt](preuves/05_tests_securite.txt)) :
- connexion avec un mauvais mot de passe refusée ;
- `etl_writer` : insérer ✅, chiffrer ✅, déchiffrer ❌, supprimer ❌, détruire une table ❌, créer une table ❌ ;
- `ml_reader` : lire `dataset_entrainement` ✅, lire la table `publication` ❌, écrire ❌ ;
- contraintes : R1, R4, R5, R7, R9 violées → refusées.

---

## 7. Preuves d'exécution

### 7.1 Les deux runs

| Run | Déclenchement | Statut | Durée | Publications chargées |
|---|---|---|---|---|
| `scheduled__2026-11-20T00:00:00+00:00` | **Planifié** (`@daily`, à l'activation du DAG) | ✅ succès (après correction, section 8) | ~10 min jusqu'à l'export | **3 069 insérées** |
| `manuel__verification_idempotence` | **Manuel** | ✅ succès du premier coup | **5 min 28 s** | **962 insérées, 3 069 mises à jour, 0 doublon** |

Détail du run manuel, tâche par tâche (extrait de l'interface) :

| Tâche | Durée | Résultat |
|---|---|---|
| `extraction_fakeddit` | 3 min 08 s | 1 000 nouvelles publications (928 images valides) |
| `extraction_factcheck` | 6 s | 705 vérifications, **toutes déjà connues** : rien à revalider |
| `extraction_rss` | 4 s | 82 articles, 5 nouveaux |
| `lecture` → `colonnes` | ~2 min | 4 158 lignes lues, 4 031 publications après nettoyage ; 902 nouvelles images téléchargées |
| `controles_qualite` | 5 s | 14 contrôles réussis sur 14, 0 avertissement |
| `chargement_postgres` | 2 s | 4 031 publications envoyées : 962 insérées, 3 069 mises à jour |
| `verification_chargement` | 1 s | 0 manquante, 0 violation, 0 auteur en clair |

### 7.2 État de la base après les deux runs

Extrait de [preuves/05_etat_base.txt](preuves/05_etat_base.txt) :

| Table / vue | Lignes |
|---|---|
| `publication` | 4 031 (4 031 identifiants distincts, 4 031 URL distinctes : **aucun doublon**) |
| `verdict` | 3 874 |
| `image` | 3 504 |
| `source_donnees` / `editeur` / `verificateur` | 3 / 11 / 11 |
| vue `dataset_entrainement` | **3 075 exemples multimodaux labellisés**, prêts pour l'entraînement |
| vue `violations_regles` | **0** |

Historique des chargements (table `chargement`) :

```
 id |                run_id                | statut | nb_lignes_lues | nb_inserees | nb_mises_a_jour
----+--------------------------------------+--------+----------------+-------------+-----------------
  9 | scheduled__2026-11-20T00:00:00+00:00 | succes |           3069 |        3069 |               0
 10 | manuel__verification_idempotence     | succes |           4031 |         962 |            3069
```

Les identifiants commencent à 9 : les numéros 1 à 8 ont été consommés par des opérations **annulées** (les tests de sécurité, exécutés en `ROLLBACK`, et les tentatives de chargement en échec du premier run, section 8). PostgreSQL ne réutilise jamais un numéro, même annulé. Aucune ligne de ces opérations n'est restée en base : le « tout ou rien » de la transaction a fonctionné.

### 7.3 Fichiers de preuves

| Fichier | Contenu |
|---|---|
| [preuves/05_logs_run_planifie.txt](preuves/05_logs_run_planifie.txt) | Logs du run planifié : extractions, journal de chaque étape de transformation, **3 échecs du chargement** puis vérification réussie |
| [preuves/05_logs_run_idempotence.txt](preuves/05_logs_run_idempotence.txt) | Logs complets du run manuel, de l'extraction à la vérification |
| [preuves/05_bilan_run_idempotence.json](preuves/05_bilan_run_idempotence.json) | Bilan chiffré écrit par le DAG en fin de run (`logs/etl_runs/`) |
| [preuves/05_tests_securite.txt](preuves/05_tests_securite.txt) | Les 15 tests de sécurité |
| [preuves/05_etat_base.txt](preuves/05_etat_base.txt) | Volumes, chargements, rôles, droits, hachage des mots de passe |

Les logs bruts d'Airflow (JSON) sont dans `airflow/logs/`, et visibles dans l'interface (clic sur une tâche → **Logs**).

### 7.4 Captures d'écran de l'interface Airflow

| Capture | Ce qu'elle montre |
|---|---|
| ![Graphe du DAG](captures/05_graphe_dag.png) | La vue **Graph** : les 3 groupes et les dépendances entre les 12 tâches |
| ![Historique des runs](captures/05_grille_runs.png) | La vue **Grid** : les 2 runs, chaque tâche en vert |
| ![Log du chargement](captures/05_log_chargement.png) | Le log de `chargement_postgres` : lignes insérées et mises à jour par table |
| ![Reprise sur erreur](captures/05_reprise_erreur.png) | Le run planifié : les tentatives en échec du chargement, puis sa reprise |

---

## 8. Problèmes rencontrés et corrections

| Problème | Cause | Correction |
|---|---|---|
| **Le chargement échoue 3 fois** au premier run : `AttributeError: 'Connection' object has no attribute 'encoding'` | Depuis la version 7 du provider Postgres d'Airflow, `PostgresHook.get_conn()` renvoie une connexion **psycopg 3**. Le chargement utilise `execute_values`, une fonction de **psycopg2** : les deux bibliothèques ne sont pas compatibles | Le DAG lit les identifiants de la Connexion `checkit_db` et ouvre lui-même une connexion psycopg2. Seules les 2 tâches de chargement ont été relancées sur le **même** run : les 10 tâches déjà réussies n'ont pas été rejouées |
| Le logger du projet efface les logs Airflow | `setup_logging()` de l'étape 2 vide les *handlers* du logger racine, ceux qui écrivent les logs de l'interface Airflow | Le DAG n'appelle pas `setup_logging()`. Les logs des modules `app/` remontent directement dans Airflow |
| Une colonne propre à une source manque si le lot ne contient pas cette source (`KeyError: 'score'`) | Le découpage en tables supposait toutes les colonnes présentes | Colonne vide créée si elle est absente. Trouvé par un test unitaire, **avant** le premier run |
| Une vérification Fact Check sans nom de vérificateur était attribuée à « Fakeddit » | Valeur de remplacement unique pour tous les verdicts | « Fakeddit » seulement pour la supervision distante ; sinon le site du fact-checker. Trouvé par un test unitaire |
| `etl_writer` avait `INSERT` et `UPDATE` sur les vues | `GRANT … ON ALL TABLES` englobe aussi les vues | `REVOKE INSERT, UPDATE` sur les vues. Initialisation retestée sur une base vide |
| Un test de sécurité pouvait réussir pour une mauvaise raison | Après un run, la source `rss` existe déjà : le test R7 était refusé par la clé primaire, pas par la contrainte R7 | Chaque refus attendu précise la contrainte qui doit le provoquer |
| Les fichiers intermédiaires ne pouvaient pas être créés | L'identifiant de run contient `:` et `+`, interdits dans un nom de fichier Windows (le dossier `data/` est monté depuis Windows) | Ces caractères sont remplacés par `_` dans le nom du dossier |

---

## 9. Limites connues et suite

| Limite | Impact | Piste |
|---|---|---|
| Connexion entre Airflow et PostgreSQL **non chiffrée (pas de TLS)** | Acceptable en local : le trafic reste dans le réseau Docker isolé de la machine | En production : activer `ssl=on` dans PostgreSQL et `sslmode=require` côté client |
| La clé de chiffrement est dans le `.env` | Quiconque lit le `.env` peut déchiffrer. **La perdre rend les auteurs définitivement illisibles** | En production : gestionnaire de secrets (Vault, AWS Secrets Manager), sauvegarde de la clé |
| Chaque run ajoute 1 000 publications Fakeddit | Le jeu de données grossit vite et le déséquilibre entre sources s'accentue (Fakeddit est déjà la source principale) | Plafond total dans `config.yaml`, ou fréquence différente par source |
| La suppression d'une publication à la source n'est pas répercutée | L'upsert ajoute et met à jour, il ne supprime pas (et `etl_writer` n'a pas le droit `DELETE`) | Colonne `active` mise à jour par l'ETL, plutôt qu'une suppression |
| Un run complet dure 5 à 15 minutes | Dominé par la validation et le téléchargement des images (pauses de politesse entre requêtes) | Acceptable pour un run quotidien |
| Le socket local **à l'intérieur** du conteneur PostgreSQL est en `trust` | Comportement par défaut de l'image : seul quelqu'un qui a déjà la main sur le conteneur peut s'en servir | Le remplacer par `scram-sha-256` dans `pg_hba.conf` en production |

**Suite :** la table `chargement` et les bilans `logs/etl_runs/etl_*.json` sont la source de données du **tableau de bord KPI** (étape suivante).

---

## 10. Questions probables et réponses

**Pourquoi ne pas avoir simplement appelé `run_extraction.py` et `run_transformation.py` avec un `BashOperator` ?**
Ce serait 2 tâches monolithiques : impossible de savoir quelle étape a échoué, de relancer seulement celle-ci, ou de voir la durée de chaque étape. Le sujet demande d'utiliser des `PythonOperator` et de reprendre les fonctions de l'étape 3 : le DAG appelle donc chaque fonction dans sa propre tâche.

**Pourquoi deux bases PostgreSQL ?**
La base interne d'Airflow et la base du projet n'ont ni le même rôle ni les mêmes utilisateurs. Les séparer isole les pannes (une migration d'Airflow ne touche pas aux données) et les droits (le DAG n'a aucun accès à la base interne via son rôle).

**Que se passe-t-il si un contrôle qualité échoue ?**
La tâche `controles_qualite` échoue, sans nouvelle tentative. Les tâches suivantes passent en `upstream_failed` : **rien n'est exporté ni chargé**, la base garde la dernière version valide. Mieux vaut des données d'hier justes que des données d'aujourd'hui fausses.

**Comment prouver que relancer le DAG ne crée pas de doublons ?**
Le 2e run a renvoyé les 3 069 publications déjà en base : elles ont été **mises à jour**, pas dupliquées (4 031 lignes pour 4 031 identifiants distincts). La clé `RETURNING (xmax = 0)` de PostgreSQL distingue une ligne insérée d'une ligne mise à jour.

**Pourquoi chiffrer dans la base (pgcrypto) plutôt que dans Python ?**
Les deux approches gardent la clé hors de la base. pgcrypto utilise un format standard (OpenPGP) et des fonctions de chiffrement éprouvées, et les droits sur ces fonctions se gèrent comme le reste de la base (`GRANT`, `REVOKE`). La clé circule dans la requête, mais en **paramètre** : elle n'est jamais écrite dans le SQL, et PostgreSQL ne journalise pas les requêtes (`log_statement = none` par défaut).

**Un data scientist peut-il retrouver le pseudo d'un auteur ?**
Non, à trois niveaux : `ml_reader` n'a pas accès à la table `publication`, la vue ne contient pas la colonne, et même la colonne chiffrée ne se lit pas sans la clé et sans le droit `pgp_sym_decrypt`.

**Pourquoi l'extraction Fact Check dure-t-elle 5 minutes au premier run et 6 secondes au second ?**
L'extracteur de l'étape 2 dédoublonne avant de valider les images : une vérification déjà extraite n'est ni re-parsée ni revisitée. Au second run, les 705 vérifications étaient connues.

**Le DAG fonctionne-t-il sans Docker ?**
Le code du DAG, oui : il n'utilise que des opérateurs standard. Mais Airflow lui-même nécessite Linux (ou WSL2) : sous Windows, Docker est la méthode recommandée par la documentation officielle.
