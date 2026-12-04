"""DAG de surveillance CheckIt.AI (étape 6) : vérification HORAIRE de l'état du pipeline.

Pourquoi un DAG séparé ? Le DAG ETL écrit ses alertes quand il tourne. Mais certains problèmes
viennent justement de ce qu'il NE tourne PAS (DAG mis en pause, run bloqué, échecs répétés) :
seule une vérification extérieure, régulière, peut les voir.

Toutes les heures, une seule tâche :
- calcule les KPI « dans la durée » à partir des bilans (logs/etl_runs/) et du disque :
  fraîcheur des données, taux de succès des runs sur 7 jours, espace disque occupé ;
- écrit une alerte si un seuil rouge est franchi (config/monitoring.yaml), au plus une fois
  toutes les 24 h par KPI (delai_rappel_h) pour ne pas noyer les vraies alertes.

Elle ne lit que des fichiers locaux : aucun accès à la base ni à l'API, rien à configurer.
Limite assumée : si le scheduler Airflow lui-même est arrêté, ce DAG ne tourne pas non plus
(voir le plan de monitoring : contrôle quotidien du tableau de bord par un humain).
"""

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def verifie_pipeline(**context) -> dict:
    from app.helpers.config import PROJECT_ROOT
    from app.monitoring.alertes import alerte_seuils
    from app.monitoring.collecte import charge_config, lit_bilans, taille_dossiers_go
    from app.monitoring.kpi import evalue_tous, valeurs_courantes

    config = charge_config()
    chemins = config["chemins"]
    donnees = {"bilans": lit_bilans(PROJECT_ROOT / chemins["bilans_etl"]),
               "stockage_go": taille_dossiers_go(PROJECT_ROOT, chemins["stockage"])}
    valeurs = valeurs_courantes(donnees, config, datetime.now(timezone.utc))

    # Seuls les KPI « dans la durée » : ceux d'un run précis sont vérifiés par le DAG ETL lui-même
    a_verifier = {k: valeurs.get(k) for k in ("fraicheur_h", "taux_succes_runs", "stockage_total_go")}
    resultats = [r for r in evalue_tous(a_verifier, config) if r.cle in a_verifier]
    alertes = alerte_seuils(PROJECT_ROOT / chemins["alertes"], resultats, context["run_id"],
                            delai_rappel_h=config["delai_rappel_h"])
    for r in resultats:
        print(f"{r.libelle} : {r.valeur} {r.unite} -> {r.etat}")
    return {"kpi": {r.cle: {"valeur": r.valeur, "etat": r.etat} for r in resultats},
            "alertes_ecrites": len(alertes)}


with DAG(
    dag_id="checkit_surveillance",
    description="Vérification horaire de la fraîcheur, du taux de succès et du disque (monitoring)",
    start_date=datetime(2026, 12, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "checkit", "retries": 1, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(minutes=5)},
    tags=["checkit", "monitoring"],
) as dag:
    PythonOperator(task_id="verifie_pipeline", python_callable=verifie_pipeline)
