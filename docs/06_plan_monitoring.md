# Plan de monitoring du pipeline ETL : KPI, tableau de bord, journaux et alertes

**Projet :** CheckIt.AI, pipeline de données multimodales
**Livrables :** 6, tableau de bord KPI de l'ETL (Streamlit) et 7, plan de monitoring
**Objet de ce document :** définir comment on mesure l'efficacité du pipeline (précision, rapidité, coût), comment on le surveille en production (journaux, alertes, fréquence des vérifications), et ce qu'on fait quand quelque chose ne va pas.
**Date :** 4 décembre 2026

---

## Sommaire

1. [Le monitoring en une phrase](#1-le-monitoring-en-une-phrase)
2. [Les indicateurs de performance (KPI)](#2-les-indicateurs-de-performance-kpi)
3. [Le tableau de bord](#3-le-tableau-de-bord)
4. [Les journaux (logs)](#4-les-journaux-logs)
5. [Les alertes](#5-les-alertes)
6. [La gestion des erreurs](#6-la-gestion-des-erreurs)
7. [La fréquence des vérifications](#7-la-fréquence-des-vérifications)
8. [Que faire en cas d'alerte ?](#8-que-faire-en-cas-dalerte-)
9. [Cohérence entre le plan et les automatisations](#9-cohérence-entre-le-plan-et-les-automatisations)
10. [Sécurité du monitoring](#10-sécurité-du-monitoring)
11. [Mise en œuvre](#11-mise-en-œuvre)
12. [Preuves](#12-preuves)
13. [Un incident réel, trouvé grâce au monitoring](#13-un-incident-réel-trouvé-grâce-au-monitoring)
14. [Limites et évolutions pour la production](#14-limites-et-évolutions-pour-la-production)
15. [Questions probables et réponses](#15-questions-probables-et-réponses)

---

## 1. Le monitoring en une phrase

> Chaque tâche du pipeline **mesure** ce qu'elle produit et ce qu'elle consomme, chaque run **compare** ses 20 indicateurs à des seuils, une vérification **horaire** contrôle que le pipeline tourne bien, et tout écart est **écrit dans un journal d'alertes** et affiché en **rouge** sur un tableau de bord lisible par tous.

```mermaid
flowchart LR
    subgraph Airflow["Airflow (Docker)"]
        ETL["DAG checkit_etl<br/>(chaque jour)"]
        SURV["DAG checkit_surveillance<br/>(chaque heure)"]
    end
    ETL -->|"ressources de chaque tâche<br/>+ bilan du run"| BILANS[("logs/etl_runs/<br/>etl_*.json, echec_*.json")]
    ETL -->|"échec, nouvelle tentative,<br/>seuil dépassé"| ALERTES[("logs/alertes/<br/>alertes.jsonl")]
    SURV -->|"fraîcheur, taux de succès,<br/>disque"| ALERTES
    BILANS --> SURV
    ETL -->|"chargement"| PG[("PostgreSQL<br/>vues kpi_*")]
    API["API REST Airflow<br/>(compte Viewer)"]
    BILANS --> TDB["Tableau de bord Streamlit<br/>localhost:8501"]
    ALERTES --> TDB
    PG -->|"rôle monitoring_reader"| TDB
    API --> TDB
    TDB --> H(("Humain"))
```

**Une seule définition des KPI.** Les seuils sont dans [config/monitoring.yaml](../config/monitoring.yaml). Ce même fichier est lu par le DAG (alertes), par la vérification horaire et par le tableau de bord, et les seuils ci-dessous en sont la copie. Modifier un seuil le modifie partout : le tableau de bord, les alertes et ce plan ne peuvent pas diverger.

---

## 2. Les indicateurs de performance (KPI)

### 2.1 Les trois familles demandées

| Famille | Question | Nombre de KPI |
|---|---|---|
| 🎯 **Précision** | Les données produites sont-elles **justes et utilisables** pour entraîner le détecteur ? | 9 |
| ⏱️ **Rapidité** | Le pipeline tient-il ses **délais** et fonctionne-t-il de manière **fiable** ? | 5 |
| 💰 **Coût** | Quelles **ressources** consomme-t-il, et combien coûterait-il ? | 6 |

### 2.2 Les deux niveaux de seuil

| État | Signification | Conséquence |
|---|---|---|
| 🟢 **Bon** | Dans les limites prévues | Rien |
| 🟠 **À surveiller** | Le seuil d'attention est franchi | Affiché sur le tableau de bord, examiné à la revue hebdomadaire. **Pas d'alerte écrite**, pour ne pas noyer les vraies alertes |
| 🔴 **Action requise** | Le seuil d'alerte est franchi | Une **alerte est écrite** dans `logs/alertes/alertes.jsonl`, le bandeau du tableau de bord passe au rouge, procédure de la section 8 |
| ⚪ **Pas de mesure** | Donnée indisponible (source éteinte, run antérieur à l'instrumentation) | Affiché, jamais confondu avec « bon » |

**Règle de comparaison :** un seuil est franchi quand la valeur le **dépasse strictement**. Par exemple, avec un seuil d'alerte de 0 en sens « max », la première violation déclenche l'alerte.

### 2.3 Précision

| KPI | Calcul | Source | 🟠 | 🔴 | Valeur au 04/12 |
|---|---|---|---|---|---|
| Entrées valides | publications finales / lignes brutes lues | bilan du run | < 95 % | < 90 % | **97,1 %** 🟢 |
| Images valides à la collecte | images `ok` / images vérifiées (publications sans image exclues) | bilan (extraction) | < 85 % | < 70 % | **93,8 %** 🟢 |
| Contrôles qualité bloquants en échec | nombre de contrôles bloquants en échec (sur 12) | bilan | > 0 | > 0 | **0** 🟢 |
| Avertissements qualité | contrôles non bloquants en échec (sur 3) | bilan | > 0 | > 1 | **0** 🟢 |
| Règles de gestion violées en base | lignes de la vue `violations_regles` (R6, R7, R8) | base | > 0 | > 0 | **0** 🟢 |
| Publications non chargées | transformées mais absentes de la base | bilan (vérification) | > 0 | > 0 | **0** 🟢 |
| Données personnelles en clair | auteurs non chiffrés en base | bilan (vérification) | > 0 | > 0 | **0** 🟢 |
| Exemples prêts pour l'entraînement | multimodales labellisées / publications en base | bilan (vérification) | < 60 % | < 50 % | **81,7 %** 🟢 |
| Part des exemples « faux » | faux / (vrai + faux) | bilan (export) | > 70 % | > 80 % | **63,5 %** 🟢 |

Pourquoi ces seuils :
- **Entrées valides : 95 % / 90 %.** Les pertes normales sont de 3 % environ (titres « bouche-trou », doublons). Au-delà de 5 %, une source a probablement changé de format.
- **Images valides : 85 % / 70 %.** Les liens Reddit vieillissent : environ 6 % d'images supprimées est normal. Une chute brutale signifie un blocage par un site.
- **Zéro tolérance** pour les violations, les publications manquantes et les données personnelles en clair : une seule ligne fausse est déjà un incident (règle de gestion violée, exigence de sécurité de l'étape 5).
- **Part de « faux » : 70 % / 80 %.** Au-delà, le modèle apprendrait surtout à répondre « faux ». Fakeddit, qui ajoute 1 000 publications à chaque run, fait monter cette part.

### 2.4 Rapidité

| KPI | Calcul | Source | 🟠 | 🔴 | Valeur au 04/12 |
|---|---|---|---|---|---|
| Durée d'un run complet | fin − début du run | bilan, sinon Airflow | > 30 min | > 60 min | **5,5 min** 🟢 |
| Tâche la plus proche de sa limite de temps | max(durée / `execution_timeout`) | bilan (ressources) | > 50 % | > 80 % | **5,6 %** 🟢 |
| Âge des dernières données chargées | maintenant − dernier chargement réussi | base (table `chargement`) | > 26 h | > 48 h | **0,7 h** 🟢 |
| Runs réussis (7 derniers jours) | runs réussis / runs terminés | API Airflow | < 90 % | < 75 % | **33,3 %** 🔴 |
| Nouvelles tentatives (dernier run) | somme de (tentative − 1) par tâche | API Airflow | > 0 | > 3 | **0** 🟢 |

- **Fraîcheur : 26 h / 48 h.** Le run est quotidien. 26 h laisse 2 h de marge à un run lent ; 48 h signifie qu'au moins un jour complet manque.
- **Runs réussis à 33,3 %.** C'est une **vraie alerte** : 2 runs planifiés sur 3 ont échoué le 04/12, voir la section 13.

### 2.5 Coût

| KPI | Calcul | Source | 🟠 | 🔴 | Valeur au 04/12 |
|---|---|---|---|---|---|
| Temps de calcul (CPU) d'un run | somme du temps CPU des tâches | bilan (ressources) | > 15 min | > 30 min | **0,45 min** 🟢 |
| Mémoire maximale d'une tâche | pic de mémoire de la tâche la plus gourmande | bilan (ressources) | > 1 024 Mo | > 2 048 Mo | **399 Mo** 🟢 |
| Requêtes HTTP par run | somme des requêtes des tâches | bilan (ressources) | > 5 000 | > 10 000 | **2 392** 🟢 |
| Volume téléchargé par run | somme des Mo reçus | bilan (ressources) | > 500 Mo | > 1 000 Mo | **204 Mo** 🟢 |
| Espace disque occupé | `data/raw` + `data/processed` + `data/images` + base | disque + base | > 5 Go | > 10 Go | **0,84 Go** 🟢 |
| Coût mensuel estimé (équivalent cloud) | voir ci-dessous | calcul | > 10 € | > 25 € | **0,10 €** 🟢 |

**Comment le coût est mesuré.** Chaque tâche du DAG est enveloppée par une mesure ([app/monitoring/ressources.py](../app/monitoring/ressources.py)) :

| Mesure | Méthode | Pourquoi c'est fiable |
|---|---|---|
| Durée | horloge monotone | insensible aux changements d'heure |
| Temps CPU | `time.process_time()` | dans Airflow, **chaque tâche est un processus** : le compteur du processus est celui de la tâche |
| Mémoire maximale | `resource.getrusage().ru_maxrss` (Linux) | pic réel du processus |
| Requêtes HTTP, Mo téléchargés | compteur dans le client HTTP commun ([app/helpers/http_client.py](../app/helpers/http_client.py)) | toutes les sources passent par ce client |

**Le coût estimé** se calcule ainsi (hypothèses dans `config/monitoring.yaml`, section `cout`) :

```
coût mensuel = 30 runs × (heures CPU × 0,04 €  +  Go de mémoire × heures de run × 0,005 €)
             + Go stockés × 0,10 €
```

Ce sont des ordres de grandeur de tarifs cloud « à l'usage ». L'estimation sert à **comparer les runs et à anticiper la croissance**, ce n'est pas une facture. Une machine allumée en permanence coûterait davantage (de l'ordre de 10 à 30 € par mois pour une petite machine virtuelle).

**Ce que le coût révèle.** Un run consomme **27 s de CPU pour 5,5 min de durée** : le pipeline passe 90 % de son temps à **attendre le réseau**, avec des pauses volontaires entre les requêtes pour ne pas surcharger les sites. Une machine plus puissante ne le rendrait pas plus rapide. **Le vrai poste de coût est le stockage des images**, qui grossit d'environ 100 Mo par run (voir la section 14).

---

## 3. Le tableau de bord

### 3.1 Lancement

```powershell
.venv\Scripts\activate
pip install -r requirements.txt                    # streamlit, plotly, psycopg2-binary
streamlit run dashboard/tableau_de_bord_kpi.py     # puis http://localhost:8501
```

Docker doit être démarré pour les sources Airflow et PostgreSQL. Si l'une est éteinte, la page s'affiche quand même : la source est signalée ⚠️ dans la barre latérale, et les KPI qui en dépendent passent à « Pas de mesure ».

### 3.2 Organisation : du général au détail

| Zone | Contenu | Pour qui |
|---|---|---|
| **Bandeau** | 🟢 « Tout fonctionne normalement », 🟠 « À surveiller » ou 🔴 « Action requise », puis la liste des KPI concernés | Tout le monde : **5 secondes** pour savoir si tout va bien |
| **L'essentiel** | 4 chiffres clés (données valides, âge des données, runs réussis, coût) avec l'écart par rapport au run précédent, et le volume de données en base | Responsable, data scientist |
| **Onglets Précision / Rapidité / Coût** | Une carte par KPI (valeur, état, question en langage courant, seuils), des graphiques, l'évolution run par run | Ingénieur data |
| **Historique et alertes** | Journal des alertes, liste des runs (réussis ou en échec), tableau complet des KPI | Diagnostic |

| ![Précision](captures/06_tableau_de_bord_precision.png) | ![Rapidité](captures/06_tableau_de_bord_rapidite.png) |
|---|---|
| ![Coût](captures/06_tableau_de_bord_cout.png) | ![Historique](captures/06_tableau_de_bord_historique.png) |

### 3.3 Lisible par un public non technique

| Règle | Application |
|---|---|
| Chaque graphique répond à **une question**, posée en titre | « Que deviennent les données collectées ? », « Où passe le temps : calcul ou attente du réseau ? » |
| Une **phrase d'explication** sous chaque graphique | « Quand la barre bleue est bien plus longue que l'orange, la tâche attend le réseau » |
| **Aucun nom technique** | « Téléchargement des images » plutôt que `transformation.images` |
| L'état n'est **jamais indiqué par la couleur seule** | Toujours une icône **et** un mot (🔴 Action requise), pour les daltoniens et l'impression |
| Couleurs **réservées** | Vert, orange et rouge ne servent qu'à l'état ; les données sont en bleu |
| Seuils **tracés et nommés** sur les courbes | « à surveiller > 30 min », « alerte > 60 min » |
| Nombres au **format français** | 8 334 ; 97,1 % |
| Un seul axe vertical par graphique, une seule couleur par série | Pas de double échelle trompeuse |
| Chaque graphique a son **tableau de données** | La valeur n'est jamais accessible seulement au survol |

**Choix de Plotly** (parmi les bibliothèques recommandées par Streamlit) : graphiques interactifs (survol, zoom), annotations et lignes de seuil faciles à ajouter, intégration native via `st.plotly_chart`.

### 3.4 Code

| Fichier | Rôle |
|---|---|
| [dashboard/tableau_de_bord_kpi.py](../dashboard/tableau_de_bord_kpi.py) | La page : mise en page et textes. **Aucun calcul de KPI** |
| [dashboard/graphiques.py](../dashboard/graphiques.py) | Style commun et graphiques Plotly |
| [app/monitoring/collecte.py](../app/monitoring/collecte.py) | Lecture des 3 sources (fichiers, API Airflow, base) |
| [app/monitoring/kpi.py](../app/monitoring/kpi.py) | Calcul des KPI et comparaison aux seuils : fonctions pures, **testées** |
| [.streamlit/config.toml](../.streamlit/config.toml) | Thème clair, serveur accessible depuis ce poste uniquement |

Les données sont mises en cache **60 secondes** (bouton « Actualiser » pour forcer la relecture) : la page reste rapide sans montrer de données périmées.

---

## 4. Les journaux (logs)

### 4.1 Inventaire

| Journal | Emplacement | Contenu | Écrit par | Format |
|---|---|---|---|---|
| **Logs des tâches** | `airflow/logs/dag_id=…/run_id=…/task_id=…/attempt=N.log` (et interface Airflow) | Tout ce que fait une tâche : journal de chaque étape de transformation, erreurs avec la pile d'appels | Airflow | JSON, 1 ligne par événement |
| **Bilans des runs** | `logs/etl_runs/etl_*.json` | Run réussi : volumes, qualité, chargement, vérification, **ressources de chaque tâche** | `verification_chargement` | JSON |
| **Bilans d'échec** | `logs/etl_runs/echec_*.json` | Run en échec : tâche, erreur, numéro de tentative | callback d'échec | JSON |
| **Rapports de transformation** | `logs/transform_runs/transform_*.json` | Lignes en entrée et en sortie de chaque étape, suppressions **avec leur raison** | `export_fichiers` | JSON |
| **Journal des alertes** | `logs/alertes/alertes.jsonl` | 1 ligne = 1 alerte (date, niveau, type, run, tâche, message) | callbacks, fin de run, vérification horaire | JSON Lines |
| **Historique des chargements** | table `chargement` (PostgreSQL) | 1 ligne par run : début, fin, statut, lignes insérées et mises à jour | `chargement_postgres` | SQL |
| **Logs PostgreSQL** | `docker compose logs postgres-checkit` | Connexions, déconnexions et **refus** (audit des accès) | PostgreSQL (`log_connections`) | texte |
| **Historique Airflow** | base interne d'Airflow (lue par l'API) | État, durée et tentatives de chaque run et de chaque tâche | Airflow | SQL |

**Pourquoi des fichiers JSON plutôt que du texte libre ?** Ils sont à la fois lisibles par un humain et exploitables par le tableau de bord sans analyse de texte fragile. Le journal des alertes est en **JSON Lines** : on ajoute en fin de fichier, deux écritures ne s'écrasent jamais, et une ligne corrompue n'empêche pas de lire les autres (comportement testé).

**Ce qui n'est jamais journalisé :** les mots de passe, la clé de l'API Fact Check (le client HTTP ne journalise jamais les paramètres des requêtes) et la clé de chiffrement (passée en paramètre de requête ; PostgreSQL ne journalise pas les requêtes).

### 4.2 Volume et conservation

Mesuré au 04/12/2026 : environ **150 Ko de logs Airflow par run** et **10 Ko de bilans par run**. Sur un an : environ 60 Mo, ce qui est négligeable à côté des images.

| Journal | Conservation recommandée | Pourquoi |
|---|---|---|
| Logs des tâches Airflow | **90 jours** | Diagnostic d'un incident récent ; au-delà, le bilan suffit |
| Historique interne Airflow | **90 jours** (`airflow db clean`) | Évite que la base interne grossisse indéfiniment |
| Bilans, rapports, alertes | **1 an** | Très légers ; servent aux tendances du tableau de bord |
| Table `chargement` | **Illimitée** | Traçabilité : chaque publication référence le run qui l'a chargée |

La purge **n'est pas encore automatisée** (voir les limites, section 14). Elle fait partie de la vérification mensuelle (section 7) :

```powershell
docker compose exec airflow-scheduler airflow db clean --clean-before-timestamp "<date - 90 jours>" --yes
```

---

## 5. Les alertes

### 5.1 Trois types d'alerte, écrits au même endroit

| Type | Déclencheur | Niveau | Écrite par |
|---|---|---|---|
| `nouvelle_tentative` | Une tâche échoue et va être relancée automatiquement | 🟠 attention | `on_retry_callback` du DAG ETL |
| `echec_tache` | Une tâche échoue **définitivement** (toutes les tentatives épuisées) | 🔴 alerte + bilan `echec_*.json` | `on_failure_callback` du DAG ETL |
| `seuil_kpi` | Un KPI franchit son seuil **rouge** | 🔴 alerte | fin du DAG ETL (KPI du run) et DAG horaire (fraîcheur, taux de succès, disque) |

Exemple réel (preuve [06_test_alertes.txt](preuves/06_test_alertes.txt)) :

```json
{"date": "2026-12-04T13:29:41+00:00", "niveau": "alerte", "type": "echec_tache", "run_id": "test_callback",
 "tache": "chargement.chargement_postgres",
 "message": "chargement.chargement_postgres : RuntimeError : UniqueViolation: duplicate key value violates unique constraint \"publication_url_key\"",
 "details": {"tentative": 3}}
```

### 5.2 Règles de conception

- **Un seuil dépassé ne fait pas échouer le run.** Les données ont déjà passé les contrôles bloquants : le seuil signale qu'un humain doit regarder. Seuls les **contrôles qualité bloquants** arrêtent le pipeline, et ils le font **avant** le chargement.
- **Le monitoring ne casse jamais le pipeline.** Chaque callback et l'évaluation des seuils sont protégés par un `try / except` : une erreur du monitoring est affichée dans le log, mais ne masque pas l'erreur d'origine et ne fait pas échouer une tâche réussie.
- **Pas de spam.** La vérification horaire ne réécrit pas une même alerte de seuil avant **24 h** (`delai_rappel_h`). Sinon, une donnée périmée produirait 24 alertes identiques par jour, et on finirait par ne plus les lire.
- **Le message dit quoi et où**, pas seulement « erreur » : « Publications non chargées : 20 publications (supérieur au seuil d'alerte 0 publications) ».
- **Les messages sont tronqués à 500 caractères.** La pile d'appels complète reste dans les logs Airflow.

### 5.3 Comment l'alerte arrive à un humain

Aujourd'hui : **journal + tableau de bord**. Le bandeau passe au rouge et l'onglet « Historique et alertes » liste les alertes, de la plus récente à la plus ancienne. Rien n'est à configurer côté externe, ce qui convient à un environnement local.

En production, on ajouterait un **envoi immédiat** (e-mail, Slack, Teams). Il suffit d'ajouter l'envoi dans `ecrit_alerte()` ([app/monitoring/alertes.py](../app/monitoring/alertes.py)) : toutes les alertes passent par cette fonction.

---

## 6. La gestion des erreurs

Ce qui se passe automatiquement pour chaque type de problème, et ce qui reste à faire par un humain.

| Problème | Réaction automatique | Alerte | Action humaine |
|---|---|---|---|
| **Erreur réseau ou API passagère** (timeout, 429, 5xx) | 1. Client HTTP : jusqu'à 3 nouvelles tentatives, délai croissant, respect de `Retry-After` ; 2. Airflow : la tâche est relancée **2 fois**, à 2 min d'intervalle | 🟠 à chaque relance | Aucune si la relance réussit ; surveiller si cela se répète |
| **Une source entière échoue** (API indisponible, flux supprimé) | La tâche d'extraction échoue, puis est relancée 2 fois ; les 2 autres extractions continuent | 🔴 `echec_tache` | Vérifier la source (section 8) |
| **Contrôle qualité bloquant en échec** | **Arrêt avant le chargement**, sans nouvelle tentative (une règle violée ne se corrige pas en réessayant). La base garde la dernière version valide | 🔴 `echec_tache` | Lire le contrôle en échec dans le log, corriger la règle ou la donnée |
| **Erreur au chargement** (contrainte de la base) | **Transaction annulée** (tout ou rien) : rien n'est écrit. 2 nouvelles tentatives | 🔴 `echec_tache` | Corriger la cause, puis relancer **seulement** les tâches de chargement (« Clear ») |
| **Vérification après chargement en échec** (publication manquante, violation, auteur en clair) | La tâche échoue, sans nouvelle tentative | 🔴 `echec_tache` | Diagnostic dans la base (rôle administrateur) |
| **Tâche bloquée** | `execution_timeout` : 30 min (60 min pour l'extraction et les images) ; `dagrun_timeout` : 3 h pour le run entier | 🔴 `echec_tache` | Identifier la tâche lente sur le tableau de bord (onglet Rapidité) |
| **Le pipeline ne tourne pas** (DAG en pause, run bloqué, échecs répétés) | Le DAG ETL ne peut pas le signaler lui-même : c'est le **DAG horaire** qui le voit (fraîcheur > 48 h, taux de succès < 75 %) | 🔴 `seuil_kpi` | Vérifier l'état du DAG dans l'interface Airflow |
| **Airflow lui-même est arrêté** | Aucune : plus rien ne tourne, y compris la surveillance | ⚠️ Airflow signalé injoignable sur le tableau de bord | **Contrôle quotidien humain** (section 7) ; en production, une sonde externe (section 14) |
| **Seuil de KPI dépassé, run réussi** | Le run se termine normalement | 🔴 `seuil_kpi` | Voir la procédure du KPI (section 8) |
| **Le monitoring lui-même échoue** | `try / except` : message dans le log, le pipeline continue | Aucune | Visible dans les logs Airflow ; le tableau de bord montre « Pas de mesure » |

**Reprise sans rien casser.** Chaque étape est idempotente (étape 5) : l'extraction dédoublonne, la transformation repart du fichier de l'étape précédente, le chargement fait un upsert. On peut donc relancer une tâche, ou un run entier, sans créer de doublon.

---

## 7. La fréquence des vérifications

### 7.1 Vérifications automatiques

| Fréquence | Quoi | Par qui |
|---|---|---|
| **Chaque requête HTTP** | Nouvelles tentatives, compteur de requêtes et d'octets | `HttpClient` |
| **Chaque tâche** | Mesure des ressources ; alerte en cas de nouvelle tentative ou d'échec | `_avec_mesure`, callbacks |
| **Chaque run** (quotidien, 00:00 UTC) | 15 contrôles qualité (12 bloquants) ; vérification de la base (manquantes, violations, chiffrement) ; bilan ; comparaison des KPI du run aux seuils | DAG `checkit_etl` |
| **Chaque heure** | Fraîcheur des données, taux de succès sur 7 jours, espace disque | DAG `checkit_surveillance` |
| **En continu** | Santé des conteneurs (`healthcheck` de PostgreSQL toutes les 10 s, d'Airflow toutes les 30 s), redémarrage automatique (`restart: always`) | Docker Compose |
| **À l'ouverture du tableau de bord** | Recalcul de tous les KPI (cache de 60 s) | Streamlit |

### 7.2 Vérifications humaines

| Fréquence | Durée | Quoi | Où |
|---|---|---|---|
| **Chaque jour ouvré** (matin) | 1 min | Le bandeau est-il vert ? Le dernier run date-t-il de moins de 26 h ? Y a-t-il une nouvelle alerte ? | Tableau de bord, en haut de la page |
| **Chaque semaine** | 15 min | Lire les alertes orange ; tendances : taux de succès, durée des runs, **croissance du disque**, **équilibre vrai / faux** | Onglets du tableau de bord |
| **Chaque mois** | 1 h | Revoir les seuils (trop d'alertes inutiles, ou alertes manquées ?) ; mettre à jour les hypothèses de coût ; **purger les journaux** (section 4.2) ; relancer les tests de sécurité de la base (`db/verifie_securite.py`) et les tests automatiques (`pytest`) | Configuration, terminal |
| **Après chaque modification du code** | ~5 min | `pytest`, puis un run manuel dans Airflow, puis vérifier que le tableau de bord est vert | Terminal, Airflow, tableau de bord |

---

## 8. Que faire en cas d'alerte ?

| Alerte | Première vérification | Causes probables | Action |
|---|---|---|---|
| **Tâche en échec** | Logs de la tâche dans Airflow (clic sur la tâche → Logs), dernier `echec_*.json` | Bug, source modifiée, contrainte de la base | Corriger, puis « Clear » de la tâche en échec et des suivantes (les tâches réussies ne sont pas rejouées) |
| **Entrées valides < 90 %** | Rapport de transformation : quelle étape supprime le plus, et pour quelle raison | Format d'une source modifié, nouveaux titres « bouche-trou » | Adapter l'extracteur ou `config/transform.yaml` |
| **Images valides < 70 %** | `statuts_images` du bilan : `http_403` ? `http_404` ? | Site qui bloque le User-Agent, images supprimées en masse | Ne **jamais** contourner un refus ; réduire la fréquence ou retirer la source |
| **Violations, publications manquantes, données personnelles en clair** | Requête sur la vue `violations_regles` (rôle `etl_writer`) | Règle de transformation incomplète, bug du chargement | **Priorité haute** ; données personnelles en clair = incident de sécurité : prévenir le responsable |
| **Part de « faux » > 80 %** | Répartition par source (onglet Précision) | Fakeddit domine (1 000 nouvelles publications par jour) | Plafonner Fakeddit dans `config/config.yaml`, ou rééquilibrer à l'entraînement |
| **Durée > 60 min, tâche proche de sa limite** | Onglet Rapidité : quelle tâche ? | Site lent, beaucoup de nouvelles images | Augmenter `execution_timeout` de la tâche, ou réduire le volume |
| **Données de plus de 48 h** | Interface Airflow : le DAG est-il en pause ? un run est-il bloqué ? | DAG en pause, échecs répétés, Docker arrêté | Réactiver le DAG, corriger l'échec, puis lancer un run manuel |
| **Runs réussis < 75 %** | Historique des runs : même tâche en échec à chaque fois ? | Bug persistant (voir section 13) | Traiter comme « Tâche en échec » |
| **Nouvelles tentatives > 3** | Alertes `nouvelle_tentative` : quelle tâche ? | Réseau ou API instable | Si cela se répète, augmenter la pause entre requêtes |
| **Mémoire > 2 Go, CPU > 30 min** | Onglet Coût : quelle tâche ? | Volume qui a fortement augmenté | Traiter par morceaux, ou prévoir une machine plus grande |
| **Disque > 10 Go** | Onglet Coût : répartition | Images (environ 100 Mo par run) | Purger les images des publications exclues, ou passer à un stockage objet (S3) |

---

## 9. Cohérence entre le plan et les automatisations

Chaque engagement de ce plan, et l'endroit exact où il est automatisé :

| Ce que dit le plan | Où c'est réellement fait |
|---|---|
| Seuils des 20 KPI | [config/monitoring.yaml](../config/monitoring.yaml), lu par le DAG, la vérification horaire **et** le tableau de bord |
| Run quotidien | `schedule="@daily"`, [dags/checkit_etl.py](../dags/checkit_etl.py) |
| Vérification horaire | `schedule="@hourly"`, [dags/checkit_surveillance.py](../dags/checkit_surveillance.py) (**activé**) |
| 2 nouvelles tentatives, à 2 min d'intervalle | `default_args` : `retries=2`, `retry_delay=2 min` |
| Pas de nouvelle tentative sur les contrôles qualité et la vérification | `retries=0` sur `controles_qualite` et `verification_chargement` |
| Limites de temps : 30 / 60 min, 3 h | `execution_timeout`, `dagrun_timeout` |
| Alerte « attention » en cas de nouvelle tentative | `on_retry_callback=alerte_nouvelle_tentative` |
| Alerte et bilan d'échec en cas d'échec définitif | `on_failure_callback=alerte_echec` |
| Alerte en cas de seuil rouge en fin de run | `_alerte_seuils_du_run()` appelé par `verification_chargement` |
| Pas plus d'une alerte de seuil par 24 h (vérification horaire) | `delai_rappel_h: 24`, `alerte_seuils()` |
| Mesure des ressources de chaque tâche | `python_callable=_avec_mesure(...)` sur les 12 tâches |
| Arrêt avant le chargement si un contrôle bloquant échoue | `ErreurQualite`, [app/transform/checks.py](../app/transform/checks.py) |
| Santé et redémarrage des conteneurs | `healthcheck` et `restart: always`, [docker-compose.yaml](../docker-compose.yaml) |
| Tableau de bord en lecture seule | rôle `monitoring_reader`, compte Airflow `Viewer` (section 10) |

**Ce qui n'est pas automatisé**, et qui est donc une action humaine du plan : la purge des journaux (mensuelle), la revue des seuils (mensuelle), la détection d'un arrêt complet d'Airflow (contrôle quotidien du tableau de bord).

---

## 10. Sécurité du monitoring

Le tableau de bord applique le même **principe de moindre privilège** que la base de l'étape 5 : il ne peut que **lire**, et seulement des **chiffres agrégés**.

| Accès | Compte | Autorisé | Refusé (vérifié) |
|---|---|---|---|
| PostgreSQL | rôle `monitoring_reader` ([db/sql/05_monitoring.sql](../db/sql/05_monitoring.sql)) | vues `kpi_base`, `kpi_publications_par_source`, table `chargement` | table `publication`, vue `dataset_entrainement`, toute écriture |
| API Airflow | compte `tableau_de_bord`, rôle **Viewer** | lire les runs et les tâches | déclencher un run (403), mettre en pause (403) |
| Réseau | Streamlit sur `127.0.0.1:8501` | ce poste | le reste du réseau |

- **Les vues sont la barrière de sécurité.** `monitoring_reader` voit des compteurs (8 334 publications, 0 violation), jamais une publication ni un auteur chiffré.
- **Double sécurité côté code :** la connexion est ouverte en lecture seule (`conn.set_session(readonly=True)`).
- **Secrets :** les mots de passe sont dans le `.env` (`CHECKIT_MONITORING_PASSWORD`, `AIRFLOW_MONITORING_PASSWORD`), générés aléatoirement. Un message d'erreur n'affiche que le **type** d'erreur (« Airflow injoignable (ConnectionError) »), jamais une chaîne de connexion.

---

## 11. Mise en œuvre

### 11.1 Fichiers de l'étape 6

| Fichier | Rôle |
|---|---|
| [config/monitoring.yaml](../config/monitoring.yaml) | **Définition unique** des KPI, des seuils, des hypothèses de coût et des accès |
| [app/monitoring/ressources.py](../app/monitoring/ressources.py) | Mesure de la durée, du CPU, de la mémoire, des requêtes et du volume d'une tâche |
| [app/monitoring/alertes.py](../app/monitoring/alertes.py) | Journal des alertes : écriture, lecture, alertes de seuil avec délai de rappel |
| [app/monitoring/kpi.py](../app/monitoring/kpi.py) | Calcul des KPI et comparaison aux seuils (fonctions pures) |
| [app/monitoring/collecte.py](../app/monitoring/collecte.py) | Lecture des bilans, de l'API Airflow et de la base |
| [dags/checkit_etl.py](../dags/checkit_etl.py) | Ajouts : mesure de chaque tâche, callbacks, bilan enrichi, alertes de fin de run |
| [dags/checkit_surveillance.py](../dags/checkit_surveillance.py) | Nouveau DAG : vérification horaire |
| [db/sql/05_monitoring.sql](../db/sql/05_monitoring.sql) | Rôle `monitoring_reader` et vues `kpi_*` |
| [dashboard/](../dashboard/) | Tableau de bord Streamlit |
| [tests/test_monitoring.py](../tests/test_monitoring.py), [tests/test_kpi.py](../tests/test_kpi.py) | 31 tests : mesures, alertes, seuils, KPI, historique, coût, collecte |

### 11.2 Installation sur un environnement existant

Une base créée **avant** l'étape 6 n'exécute pas automatiquement `05_monitoring.sql`, puisque les scripts d'initialisation ne tournent qu'au premier démarrage. On l'applique une fois à la main :

```powershell
# 1. Ajouter au .env : CHECKIT_MONITORING_PASSWORD, AIRFLOW_MONITORING_USER, AIRFLOW_MONITORING_PASSWORD
# 2. Rôle et vues dans la base du projet
docker compose exec -T -e PGPASSWORD=<admin> postgres-checkit psql -U checkit_admin -d checkit `
    -v ON_ERROR_STOP=1 -v monitoring_password=<mot de passe> -f /checkit-sql/05_monitoring.sql
# 3. Compte Airflow en lecture seule
docker compose exec airflow-apiserver airflow users create --role Viewer --username tableau_de_bord `
    --password <mot de passe> --firstname Tableau --lastname Bord --email monitoring@checkit.local
# 4. Activer la vérification horaire
docker compose exec airflow-scheduler airflow dags unpause checkit_surveillance
```

Sur une installation **neuve**, les étapes 2 et 3 sont faites automatiquement (`00_init_checkit.sh` et le service `airflow-init` de `docker-compose.yaml`).

### 11.3 Tests

```powershell
python -m pytest            # 170 tests, ~3 s, sans réseau ni base
```

Les fonctions de calcul ne lisent rien elles-mêmes : on leur donne des bilans fabriqués et on vérifie le résultat. Exemples de cas testés :
- bilans d'avant l'étape 6, sans ressources ;
- runs en échec puis relancés avec succès ;
- runs hors de la fenêtre de 7 jours ;
- seuils « zéro tolérance » ;
- délai de rappel de 24 h ;
- ligne corrompue dans le journal des alertes ;
- message d'erreur tronqué.

---

## 12. Preuves

| Fichier | Contenu |
|---|---|
| [preuves/06_bilan_run_monitoring.json](preuves/06_bilan_run_monitoring.json) | Bilan réel du run instrumenté du 04/12 : ressources des 11 tâches, 15 contrôles sur 15, 0 violation |
| [preuves/06_test_alertes.txt](preuves/06_test_alertes.txt) | Les 3 types d'alerte produits par le vrai code du DAG, dans le conteneur Airflow : nouvelle tentative, échec définitif avec son bilan, seuil rouge en fin de run |
| [preuves/06_surveillance_et_api.txt](preuves/06_surveillance_et_api.txt) | Runs réussis du DAG horaire et sa sortie ; compte Viewer : lecture 200, déclenchement et pause **403** |
| [preuves/06_droits_monitoring.txt](preuves/06_droits_monitoring.txt) | `monitoring_reader` : lit `kpi_base` et `chargement` ; refusé sur `publication`, `dataset_entrainement` et toute écriture |
| [captures/06_tableau_de_bord_*.png](captures/) | Les 4 onglets du tableau de bord, sur les données réelles du 04/12 |

Ressources mesurées sur le run du 04/12 (extrait de la preuve) :

| Tâche | Durée | CPU | Mémoire max | Requêtes | Téléchargé |
|---|---|---|---|---|---|
| Collecte Fakeddit | 201 s | 9,0 s | 354 Mo | 1 263 | 107 Mo |
| Téléchargement des images | 109 s | 5,7 s | 366 Mo | 1 117 | 97 Mo |
| Contrôles qualité | 8,1 s | 2,1 s | 351 Mo | 0 | 0 |
| Collecte Fact Check | 6,7 s | 0,8 s | 236 Mo | 7 | 0 |
| Chargement en base | 2,7 s | 1,8 s | 399 Mo | 0 | 0 |
| 6 autres tâches | < 1 s chacune | | | | |

---

## 13. Un incident réel, trouvé grâce au monitoring

En mettant en place le monitoring, on a constaté que **les deux derniers runs planifiés avaient échoué** sans que personne ne le sache. Le KPI « Runs réussis » les montre aujourd'hui à 33,3 % (🔴).

| | |
|---|---|
| **Symptôme** | `chargement_postgres` en échec 3 fois sur chaque run : `UniqueViolation … publication_url_key` |
| **Cause** | Le flux RSS de la BBC a publié **le même article deux fois**, avec deux `guid` différents (`…#2` et `…#3`), donc deux identifiants. La transformation dédoublonnait par identifiant, mais la base impose aussi `UNIQUE (url)` |
| **Pourquoi c'était mal détecté** | Aucun contrôle qualité ne vérifiait l'unicité des URL : l'erreur n'apparaissait qu'au chargement, après 3 tentatives inutiles, et **aucune alerte** n'existait |
| **Correction** | Nouvelle étape de nettoyage `dedoublonnage_url` (on garde la **première** collecte, celle qui est déjà en base) et nouveau contrôle **bloquant** `urls_uniques`, qui reprend la contrainte de la base |
| **Vérification** | Run `manuel__verification_monitoring` : 1 doublon d'URL supprimé, chargement réussi, 12 tâches sur 12 au vert |
| **Ce que le monitoring change** | Aujourd'hui, ce même incident produirait **le jour même** 2 alertes 🟠 (nouvelles tentatives) et une alerte 🔴 (échec), un bilan `echec_*.json` et un bandeau rouge sur le tableau de bord |

**Leçon :** chaque contrainte de la base doit avoir son contrôle qualité équivalent, pour que les problèmes soient arrêtés **avant** le chargement, avec un message clair.

---

## 14. Limites et évolutions pour la production

| Limite | Impact | Évolution |
|---|---|---|
| **Alertes non envoyées** (journal et tableau de bord seulement) | Il faut ouvrir le tableau de bord pour voir une alerte | Envoi par e-mail, Slack ou Teams dans `ecrit_alerte()` |
| **Si Airflow s'arrête, la surveillance s'arrête aussi** | Aucun signal automatique | Sonde **externe** (« heartbeat ») : un service indépendant attend un signal à chaque run et alerte en son absence |
| **Purge des journaux manuelle** | Croissance lente (environ 60 Mo par an) | Tâche de purge mensuelle dans `checkit_surveillance` |
| **Les images grossissent d'environ 100 Mo par run** | Environ 3 Go par mois : seuil orange (5 Go) dans environ 6 semaines, seuil rouge (10 Go) dans environ 3 mois | Plafonner Fakeddit, supprimer les images des publications exclues, stockage objet (S3) |
| **Volume téléchargé sous-estimé** | Les réponses sans en-tête `Content-Length` ne sont pas comptées en octets | Compter les octets lus en flux |
| **Mémoire mesurée seulement sous Linux** | « Pas de mesure » si le pipeline tourne sous Windows hors Docker | Bibliothèque `psutil` |
| **Le DAG horaire ne voit pas les échecs d'avant l'étape 6** | Il affiche 100 % de runs réussis, le tableau de bord 33 % (il interroge Airflow) | Résolu pour tous les échecs à venir (bilans `echec_*`) |
| **Les KPI de coût n'ont qu'un point d'historique** | Seul le dernier run est instrumenté | Se remplit automatiquement, un point par jour |
| **Pas de séries temporelles fines** (CPU seconde par seconde) | Suffisant pour un run quotidien | Métriques natives d'Airflow (StatsD / OpenTelemetry) vers Prometheus et Grafana |

---

## 15. Questions probables et réponses

**Pourquoi 20 KPI ? N'est-ce pas trop ?**
Le bandeau et les 4 chiffres clés résument tout en 5 secondes. Les 20 KPI servent au **diagnostic** : quand le bandeau est rouge, la carte du KPI concerné dit quoi, combien, et quel était le seuil. 4 d'entre eux sont en « zéro tolérance » (contrôles bloquants, violations, publications manquantes, données personnelles en clair) et restent simplement à 0.

**Pourquoi deux seuils plutôt qu'un ?**
Un seul seuil oblige à choisir entre deux défauts : trop bas, il produit de fausses alertes et on finit par les ignorer ; trop haut, il prévient trop tard. L'orange permet de voir venir un problème (par exemple la part de « faux » qui monte) sans réveiller personne.

**Pourquoi un seuil dépassé ne fait-il pas échouer le run ?**
Parce que les données ont **déjà passé les contrôles bloquants** : elles sont justes. Par exemple, un run de 45 minutes produit des données correctes ; il faut le surveiller, pas jeter ses données. Seules les règles qui rendraient les données fausses sont bloquantes.

**Comment mesurez-vous le CPU d'une tâche alors que plusieurs tournent en même temps ?**
Avec LocalExecutor, Airflow lance **chaque tâche dans son propre processus**. `time.process_time()` et `getrusage()` mesurent ce processus seulement : les 3 extractions parallèles ont chacune leur mesure.

**Pourquoi le coût est-il si faible (0,10 € par mois) ?**
Parce que le pipeline calcule peu : 27 secondes de CPU par run. Il attend surtout le réseau, et c'est voulu (pauses de politesse entre les requêtes). Ce chiffre suppose une facturation « à l'usage ». Les seuils de 10 € et 25 € prennent leur sens si les volumes sont multipliés par 100. Le vrai coût à surveiller est le **stockage des images**.

**Pourquoi un DAG de surveillance séparé ?**
Un pipeline ne peut pas signaler qu'il **n'a pas tourné**. Si le DAG ETL est mis en pause par erreur, aucun de ses callbacks ne s'exécute. Le DAG horaire regarde l'âge des données de l'extérieur.

**Pourquoi le tableau de bord n'utilise-t-il pas le compte administrateur ?**
Moindre privilège : un tableau de bord n'a besoin que de lire. Avec le compte administrateur, un bug ou une fuite du mot de passe permettrait de supprimer des runs ou de lire les données personnelles. Le compte Viewer et le rôle `monitoring_reader` le rendent impossible (vérifié : 403 et `permission denied`).

**Pourquoi Streamlit plutôt que Grafana ?**
Streamlit est l'outil demandé ; il s'écrit en Python et réutilise directement les fonctions de calcul testées (`app/monitoring/kpi.py`). Grafana conviendrait mieux à des métriques en temps réel sur plusieurs machines (section 14), ce qui n'est pas le besoin d'un pipeline quotidien.

**Que se passe-t-il si une source du tableau de bord est arrêtée ?**
Chaque source est lue indépendamment. Si Airflow est arrêté, la barre latérale affiche « ⚠️ Airflow injoignable » et les KPI qui en dépendent (runs réussis, nouvelles tentatives) passent à « Pas de mesure ». Les autres restent calculés à partir des fichiers et de la base.
