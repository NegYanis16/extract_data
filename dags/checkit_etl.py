"""DAG ETL CheckIt.AI : extraction -> transformation -> chargement des publications multimodales.

    extraction                         transformation                                   chargement
    ┌ extraction_fakeddit  ┐
    ├ extraction_factcheck ┼─> lecture -> nettoyage -> labels -> images -> colonnes ─> controles_qualite
    └ extraction_rss       ┘                                                              │
                                                export_fichiers <─────────────────────────┘
                                                      │
                                                chargement_postgres -> verification_chargement

Principes :
- 1 tâche = 1 étape, avec un PythonOperator simple qui appelle les fonctions des étapes 2 et 3
  (app/extractors, app/transform) : le DAG ne réécrit aucune logique métier ;
- les tâches se transmettent les DONNÉES par des fichiers Parquet (data/interim/<run>/),
  et seulement de petits résumés par XCom (XCom n'est pas fait pour des tableaux de données) ;
- chaque tâche peut être relancée seule : l'extraction dédoublonne, la transformation repart
  du fichier de l'étape précédente, le chargement fait un upsert (pas de doublon en base) ;
- un contrôle qualité bloquant en échec arrête le DAG AVANT le chargement : la base ne reçoit
  jamais un jeu de données faux.

Connexion à la base : Connexion Airflow « checkit_db » (rôle etl_writer), définie dans
docker-compose.yaml à partir du .env. Clé de chiffrement : variable CHECKIT_ENCRYPTION_KEY.

Monitoring (étape 6) :
- chaque tâche mesure ses ressources (durée, CPU, mémoire, requêtes HTTP, Mo téléchargés) et les
  renvoie dans son XCom ; le bilan de fin de run (logs/etl_runs/) les regroupe ;
- une tâche en échec définitif écrit une ALERTE (logs/alertes/alertes.jsonl) et un bilan d'échec ;
  une nouvelle tentative écrit un signal « attention ».
"""

import functools
import json
import re
import shutil
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, TaskGroup

# Les imports du projet (pandas, app.*) sont faits DANS les fonctions : le dag-processor relit
# ce fichier toutes les 30 secondes environ, il doit rester léger à charger.

SOURCES = ["fakeddit", "factcheck", "rss"]
ETAPES_TRANSFORMATION = ["lecture", "nettoyage", "labels", "images", "colonnes"]
ID_CONNEXION = "checkit_db"


# =============================================================================
# Utilitaires communs aux tâches
# =============================================================================
def _dossier_intermediaire(run_id: str):
    """data/interim/<run_id> : fichiers échangés entre les tâches d'un même run.

    Le run_id contient « : » et « + », interdits dans un nom de fichier Windows
    (le dossier data/ est monté depuis Windows) : on les remplace.
    """
    from app.helpers.config import PROJECT_ROOT

    dossier = PROJECT_ROOT / "data" / "interim" / re.sub(r"[^A-Za-z0-9_-]", "_", run_id)
    dossier.mkdir(parents=True, exist_ok=True)
    return dossier


def _configs():
    """Configurations de l'extraction et de la transformation (les mêmes fichiers qu'en ligne de commande)."""
    from app.helpers.config import DEFAULT_CONFIG_PATH, PROJECT_ROOT, load_config

    return load_config(DEFAULT_CONFIG_PATH), load_config(PROJECT_ROOT / "config" / "transform.yaml")


def _lit(run_id: str, etape: str):
    import pandas as pd

    return pd.read_parquet(_dossier_intermediaire(run_id) / f"{etape}.parquet")


def _ecrit(df, run_id: str, etape: str) -> str:
    chemin = _dossier_intermediaire(run_id) / f"{etape}.parquet"
    df.to_parquet(chemin, index=False)
    return str(chemin)


# =============================================================================
# MONITORING (étape 6) : mesure des ressources et alertes
# =============================================================================
def _avec_mesure(fonction):
    """Enveloppe une fonction de tâche : mesure ses ressources et les ajoute à son résultat (XCom).

    Le résultat contient alors une clé « ressources » : durée, CPU, mémoire, requêtes HTTP, Mo
    téléchargés, et le temps maximal autorisé (execution_timeout) pour le KPI « proche de la limite ».
    """
    @functools.wraps(fonction)
    def tache(*args, **context):
        from app.monitoring.ressources import MesureRessources

        with MesureRessources() as mesure:
            resultat = fonction(*args, **context)
        ressources = mesure.resultat()
        timeout = context["task"].execution_timeout
        ressources["timeout_s"] = timeout.total_seconds() if timeout else None
        return {**resultat, "ressources": ressources}
    return tache


def _ecrit_alerte(context, niveau: str, type_alerte: str) -> None:
    """Callback commun : écrit l'alerte, sans JAMAIS faire échouer la tâche elle-même."""
    try:
        from app.helpers.config import PROJECT_ROOT
        from app.monitoring.alertes import ecrit_alerte

        ti = context["ti"]
        erreur = context.get("exception")
        message = f"{ti.task_id} : {type(erreur).__name__} : {erreur}" if erreur else ti.task_id
        alerte = ecrit_alerte(PROJECT_ROOT / "logs" / "alertes", niveau, type_alerte, message,
                              run_id=context["run_id"], tache=ti.task_id,
                              details={"tentative": ti.try_number})
        if type_alerte == "echec_tache":
            # Bilan d'échec : le run apparaît dans l'historique du tableau de bord même s'il n'a
            # jamais atteint verification_chargement (qui écrit le bilan d'un run réussi)
            dossier = PROJECT_ROOT / "logs" / "etl_runs"
            dossier.mkdir(parents=True, exist_ok=True)
            bilan = {"run_id": context["run_id"], "statut": "echec", "date": alerte["date"],
                     "tache_en_echec": ti.task_id, "erreur": alerte["message"], "tentative": ti.try_number}
            (dossier / f"echec_{datetime.now():%Y-%m-%d_%H-%M-%S}.json").write_text(
                json.dumps(bilan, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    except Exception as exc:   # le monitoring ne doit jamais masquer l'erreur d'origine
        print(f"Impossible d'écrire l'alerte : {exc}")


def _alerte_seuils_du_run(bilan: dict) -> None:
    """Fin de run : compare les KPI du run aux seuils (config/monitoring.yaml) et écrit les alertes.

    Un seuil dépassé ne fait PAS échouer le run (les données ont passé les contrôles bloquants) :
    il est signalé pour qu'un humain regarde. Une erreur du monitoring n'arrête jamais le run.
    """
    try:
        from app.helpers.config import PROJECT_ROOT
        from app.monitoring.alertes import alerte_seuils
        from app.monitoring.collecte import charge_config
        from app.monitoring.kpi import evalue_tous, kpi_du_run

        config = charge_config()
        resultats = evalue_tous(kpi_du_run(bilan), config)
        for alerte in alerte_seuils(PROJECT_ROOT / config["chemins"]["alertes"], resultats, bilan["run_id"]):
            print(f"ALERTE KPI : {alerte['message']}")
    except Exception as exc:
        print(f"Évaluation des seuils impossible : {exc}")


def alerte_echec(context) -> None:
    """Tâche en échec DÉFINITIF (toutes les tentatives épuisées) : niveau « alerte »."""
    _ecrit_alerte(context, "alerte", "echec_tache")


def alerte_nouvelle_tentative(context) -> None:
    """Tâche en échec qui va être relancée automatiquement : niveau « attention »."""
    _ecrit_alerte(context, "attention", "nouvelle_tentative")


# =============================================================================
# EXTRACTION (étape 2)
# =============================================================================
def extraction(source: str, **context) -> dict:
    """Extrait une source avec son extracteur de l'étape 2 (écrit data/raw/<source>/<date>.jsonl)."""
    from app.extractors import EXTRACTORS
    from app.helpers.config import project_path
    from app.helpers.http_client import build_http_client

    config, _ = _configs()
    http = build_http_client(config["general"])
    try:
        extracteur = EXTRACTORS[source](config["sources"][source], config["general"], http,
                                        project_path(config["paths"]["raw_dir"]))
        stats = extracteur.run()
    finally:
        http.close()

    bilan = {"source": stats.source, "recuperes": stats.fetched, "nouveaux": stats.written,
             "deja_connus": stats.already_known, "invalides": stats.invalid, "erreurs": stats.errors,
             "statuts_images": dict(stats.image_status), "duree_s": round(stats.duration_s, 1)}
    if stats.failed:
        # La tâche passe en échec : Airflow la relance automatiquement (retries)
        raise RuntimeError(f"Échec de l'extraction {source} : {bilan}")
    return bilan


# =============================================================================
# TRANSFORMATION (étape 3) : une tâche par étape du pipeline
# =============================================================================
def lecture(**context) -> dict:
    """Lecture des JSONL bruts, contrôle du schéma, aplatissement de `extra`."""
    from app.helpers.config import project_path
    from app.transform.journal import JournalTransformation
    from app.transform.reader import aplatit_extra, lit_donnees_brutes, verifie_schema

    _, config = _configs()
    journal = JournalTransformation()

    journal.demarre_etape()
    df, stats = lit_donnees_brutes(project_path(config["paths"]["raw_dir"]))
    journal.enregistre("lecture", len(df), len(df), {"ligne_json_corrompue": stats["lignes_corrompues"]},
                       {"fichiers": stats["fichiers_lus"]})
    journal.demarre_etape()
    lignes_brutes = len(df)
    df, rejets = verifie_schema(df, config["reading"]["required_fields"])
    journal.enregistre("controle_schema", lignes_brutes, len(df), rejets)
    journal.demarre_etape()
    df = aplatit_extra(df)
    journal.enregistre("aplatissement_extra", len(df), len(df), details={"colonnes": df.shape[1]})

    _ecrit(df, context["run_id"], "lecture")
    # lignes_brutes : dénominateur du KPI « entrées valides » (avant tout rejet)
    return {"lignes": len(df), "lignes_brutes": lignes_brutes, "journal": journal.to_dict()}


def nettoyage(**context) -> dict:
    """Nettoyage, normalisation, dédoublonnage."""
    from app.transform.cleaning import applique_nettoyage
    from app.transform.journal import JournalTransformation

    _, config = _configs()
    journal = JournalTransformation()
    df = applique_nettoyage(_lit(context["run_id"], "lecture"), config, journal)
    _ecrit(df, context["run_id"], "nettoyage")
    return {"lignes": len(df), "journal": journal.to_dict()}


def labels(**context) -> dict:
    """Harmonisation des verdicts : classe fine, label binaire, fiabilité."""
    from app.helpers.config import project_path
    from app.transform.journal import JournalTransformation
    from app.transform.labels import applique_labels, charge_regles

    _, config = _configs()
    journal = JournalTransformation()
    regles = charge_regles(project_path(config["paths"]["label_mapping"]))
    df = applique_labels(_lit(context["run_id"], "nettoyage"), regles, journal)
    _ecrit(df, context["run_id"], "labels")
    return {"lignes": len(df), "journal": journal.to_dict()}


def images(**context) -> dict:
    """Téléchargement des images (empreinte SHA-256) et validation de l'association texte-image."""
    from app.helpers.config import project_path
    from app.helpers.http_client import build_http_client
    from app.transform.images import applique_images
    from app.transform.journal import JournalTransformation

    config_extraction, config = _configs()
    journal = JournalTransformation()
    http = build_http_client(config_extraction["general"])
    try:
        df = applique_images(_lit(context["run_id"], "labels"), config, journal, http=http,
                             images_dir=project_path(config["paths"]["images_dir"]), telecharger=True)
    finally:
        http.close()
    _ecrit(df, context["run_id"], "images")
    return {"lignes": len(df), "journal": journal.to_dict()}


def colonnes(**context) -> dict:
    """Génération des colonnes dérivées (texte_modele, usage, est_multimodale…)."""
    from app.transform.features import genere_colonnes
    from app.transform.journal import JournalTransformation

    _, config = _configs()
    journal = JournalTransformation()
    df = genere_colonnes(_lit(context["run_id"], "images"), config, journal)
    _ecrit(df, context["run_id"], "colonnes")
    return {"lignes": len(df), "journal": journal.to_dict()}


def controles_qualite(**context) -> dict:
    """Contrôles qualité : un contrôle BLOQUANT en échec fait échouer la tâche (et arrête le DAG)."""
    from app.helpers.config import PROJECT_ROOT, project_path
    from app.transform.checks import applique_controles
    from app.transform.journal import JournalTransformation
    from app.transform.labels import charge_regles

    _, config = _configs()
    journal = JournalTransformation()
    regles = charge_regles(project_path(config["paths"]["label_mapping"]))
    # Lève ErreurQualite si un contrôle bloquant échoue
    controles = applique_controles(_lit(context["run_id"], "colonnes"), set(regles.classes), journal,
                                   racine_projet=PROJECT_ROOT)
    return {"reussis": sum(c.reussi for c in controles), "total": len(controles),
            # Les contrôles d'avertissement en échec (non bloquants) : KPI « avertissements qualité »
            "avertissements": {c.nom: c.lignes_en_echec for c in controles if not c.reussi},
            "journal": journal.to_dict()}


def export_fichiers(**context) -> dict:
    """Export Parquet + CSV (data/processed/) et rapport de transformation (logs/transform_runs/)."""
    from app.helpers.config import PROJECT_ROOT, project_path
    from app.transform.exporter import chemin_lisible, exporte, selectionne_colonnes

    _, config = _configs()
    df = selectionne_colonnes(_lit(context["run_id"], "colonnes"), config["drop_columns"])
    fichiers = exporte(df, project_path(config["paths"]["processed_dir"]), config["export"]["base_name"],
                       config["export"]["formats"], config["export"]["csv_separator"])

    # Rapport de transformation : même format que run_transformation.py, journaux de chaque tâche
    ti = context["ti"]
    etapes = []
    for tache in ETAPES_TRANSFORMATION + ["controles_qualite"]:
        etapes += ti.xcom_pull(task_ids=f"transformation.{tache}")["journal"]
    rapport = {
        "run_id": context["run_id"], "statut": "succes", "publications": len(df),
        "colonnes": list(df.columns), "usage": df["usage"].value_counts().to_dict(),
        "entrainement_multimodal": int((df["est_multimodale"] & (df["usage"] == "entrainement")).sum()),
        "label_binaire": df["label_binaire"].value_counts().to_dict(), "etapes": etapes,
    }
    dossier = project_path(config["paths"]["reports_dir"])
    dossier.mkdir(parents=True, exist_ok=True)
    chemin_rapport = dossier / f"transform_{datetime.now():%Y-%m-%d_%H-%M-%S}.json"
    chemin_rapport.write_text(json.dumps(rapport, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    # int() : XCom n'accepte pas les entiers numpy de value_counts()
    return {"publications": len(df), "label_binaire": {k: int(v) for k, v in rapport["label_binaire"].items()},
            "fichiers": [chemin_lisible(f, PROJECT_ROOT) for f in fichiers],
            "rapport": chemin_lisible(chemin_rapport, PROJECT_ROOT)}


# =============================================================================
# CHARGEMENT dans PostgreSQL
# =============================================================================
def _connexion():
    """Connexion psycopg2 avec le rôle etl_writer.

    Les identifiants viennent de la Connexion Airflow « checkit_db » (jamais écrits dans le code).
    On n'utilise pas PostgresHook.get_conn() : depuis le provider Postgres 7, il peut renvoyer une
    connexion psycopg 3, incompatible avec execute_values (psycopg2) utilisé par app/load.
    """
    import psycopg2
    from airflow.sdk import BaseHook

    c = BaseHook.get_connection(ID_CONNEXION)
    return psycopg2.connect(host=c.host, port=c.port or 5432, dbname=c.schema, user=c.login,
                            password=c.password, connect_timeout=10,
                            application_name="airflow_checkit_etl")   # visible dans les logs PostgreSQL


def _jeu_de_donnees():
    import pandas as pd

    from app.helpers.config import project_path

    _, config = _configs()
    return pd.read_parquet(project_path(config["paths"]["processed_dir"])
                           / f"{config['export']['base_name']}.parquet")


def chargement_postgres(**context) -> dict:
    """Découpe le jeu de données en tables normalisées et les charge (upsert, chiffrement)."""
    import os

    from app.load.postgres import charge, decoupe_en_tables

    tables = decoupe_en_tables(_jeu_de_donnees())
    conn = _connexion()
    try:
        bilan = charge(conn, tables, context["run_id"], os.environ["CHECKIT_ENCRYPTION_KEY"])
    finally:
        conn.close()
    bilan["lignes_par_table"] = tables.tailles()
    return bilan


def verification_chargement(**context) -> dict:
    """Vérifie la base après chargement, écrit le bilan de l'ETL, supprime les fichiers intermédiaires."""
    from app.helpers.config import PROJECT_ROOT
    from app.load.postgres import verifie_chargement

    ids = set(_jeu_de_donnees()["id"])
    conn = _connexion()
    try:
        verification = verifie_chargement(conn, ids, context["run_id"])
    finally:
        conn.close()

    # Bilan complet du run : la source de données du tableau de bord KPI (étape 6)
    ti = context["ti"]
    taches = ([f"extraction.extraction_{s}" for s in SOURCES]
              + [f"transformation.{t}" for t in ETAPES_TRANSFORMATION + ["controles_qualite"]]
              + ["chargement.export_fichiers", "chargement.chargement_postgres"])
    resultats = {t: ti.xcom_pull(task_ids=t) for t in taches}
    debut = context["dag_run"].start_date
    maintenant = datetime.now(timezone.utc)
    bilan = {
        "run_id": context["run_id"],
        "statut": "succes",
        "date": datetime.now().isoformat(timespec="seconds"),
        "debut": debut.isoformat(timespec="seconds") if debut else None,
        "duree_run_s": round((maintenant - debut).total_seconds(), 1) if debut else None,
        "extraction": [{k: v for k, v in resultats[f"extraction.extraction_{s}"].items() if k != "ressources"}
                       for s in SOURCES],
        "transformation": {t: resultats[f"transformation.{t}"]["lignes"] for t in ETAPES_TRANSFORMATION},
        "lignes_brutes": resultats["transformation.lecture"].get("lignes_brutes"),
        "controles_qualite": {k: v for k, v in resultats["transformation.controles_qualite"].items()
                              if k not in ("journal", "ressources")},
        "export": {k: v for k, v in resultats["chargement.export_fichiers"].items() if k != "ressources"},
        "chargement": {k: v for k, v in resultats["chargement.chargement_postgres"].items() if k != "ressources"},
        "verification": verification,
        # Ressources de chaque tâche (KPI de coût et de rapidité). La tâche de vérification
        # elle-même n'y figure pas : elle est encore en cours quand le bilan est écrit (~1 s).
        "ressources": {t: resultats[t].get("ressources") for t in taches},
    }
    dossier = PROJECT_ROOT / "logs" / "etl_runs"
    dossier.mkdir(parents=True, exist_ok=True)
    chemin = dossier / f"etl_{datetime.now():%Y-%m-%d_%H-%M-%S}.json"
    chemin.write_text(json.dumps(bilan, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    _alerte_seuils_du_run(bilan)

    # Les fichiers intermédiaires ne servent plus : le jeu de données est exporté et chargé
    shutil.rmtree(_dossier_intermediaire(context["run_id"]), ignore_errors=True)
    return verification


# =============================================================================
# Définition du DAG
# =============================================================================
default_args = {
    "owner": "checkit",
    "retries": 2,                               # nouvelle tentative sur erreur passagère (réseau, API)
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),  # une tâche bloquée ne bloque pas le DAG indéfiniment
    # Monitoring (étape 6) : journal des alertes logs/alertes/alertes.jsonl
    "on_failure_callback": alerte_echec,         # échec définitif -> alerte (rouge)
    "on_retry_callback": alerte_nouvelle_tentative,   # nouvelle tentative -> attention (orange)
}

with DAG(
    dag_id="checkit_etl",
    description="ETL des publications multimodales (texte + image) vers PostgreSQL",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",                          # une collecte par jour (les sources évoluent chaque jour)
    catchup=False,                              # pas de rattrapage des jours passés
    max_active_runs=1,                          # deux runs simultanés écriraient les mêmes fichiers
    default_args=default_args,
    dagrun_timeout=timedelta(hours=3),
    tags=["checkit", "etl"],
) as dag:

    with TaskGroup("extraction", tooltip="Étape 2 : collecte des sources") as groupe_extraction:
        taches_extraction = [
            PythonOperator(task_id=f"extraction_{source}", python_callable=_avec_mesure(extraction),
                           op_kwargs={"source": source},
                           execution_timeout=timedelta(minutes=60))   # Fact Check : 700 pages à visiter
            for source in SOURCES
        ]

    with TaskGroup("transformation", tooltip="Étape 3 : pipeline de transformation") as groupe_transformation:
        t_lecture = PythonOperator(task_id="lecture", python_callable=_avec_mesure(lecture))
        t_nettoyage = PythonOperator(task_id="nettoyage", python_callable=_avec_mesure(nettoyage))
        t_labels = PythonOperator(task_id="labels", python_callable=_avec_mesure(labels))
        t_images = PythonOperator(task_id="images", python_callable=_avec_mesure(images),
                                  execution_timeout=timedelta(minutes=60))   # téléchargement des images
        t_colonnes = PythonOperator(task_id="colonnes", python_callable=_avec_mesure(colonnes))
        t_controles = PythonOperator(task_id="controles_qualite",
                                     python_callable=_avec_mesure(controles_qualite), retries=0)   # un contrôle en échec ne se corrige pas en réessayant
        t_lecture >> t_nettoyage >> t_labels >> t_images >> t_colonnes >> t_controles

    with TaskGroup("chargement", tooltip="Export et chargement dans PostgreSQL") as groupe_chargement:
        t_export = PythonOperator(task_id="export_fichiers", python_callable=_avec_mesure(export_fichiers))
        t_chargement = PythonOperator(task_id="chargement_postgres",
                                      python_callable=_avec_mesure(chargement_postgres))
        t_verification = PythonOperator(task_id="verification_chargement",
                                        python_callable=_avec_mesure(verification_chargement), retries=0)
        t_export >> t_chargement >> t_verification

    taches_extraction >> t_lecture
    t_controles >> t_export
