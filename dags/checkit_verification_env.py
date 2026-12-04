"""DAG de vérification de l'environnement Airflow (phase A de l'étape ETL).

Il ne traite aucune donnée : il prouve que l'environnement est prêt pour le vrai DAG ETL.
    1. verifie_imports  : les modules du projet (app/) sont importables dans le conteneur ;
    2. verifie_fichiers : config/ et data/ sont bien montés et accessibles.

Déclenchement manuel uniquement (schedule=None), depuis l'interface ou :
    docker compose exec airflow-scheduler airflow dags test checkit_verification_env
"""

from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def verifie_imports():
    """Importe les modules des étapes 2 et 3 : échoue si une dépendance manque dans l'image."""
    # Imports dans la fonction : ils ne sont exécutés qu'au lancement de la tâche,
    # pas à chaque lecture du fichier par le dag-processor (bonne pratique Airflow).
    from app.extractors import EXTRACTORS
    from app.helpers.config import PROJECT_ROOT
    import app.transform  # noqa: F401

    print(f"Racine du projet : {PROJECT_ROOT}")
    print(f"Extracteurs disponibles : {', '.join(EXTRACTORS)}")
    return sorted(EXTRACTORS)


def verifie_fichiers():
    """Vérifie que les dossiers montés par docker-compose sont présents."""
    from app.helpers.config import PROJECT_ROOT

    attendus = ["config/config.yaml", "config/transform.yaml", "config/label_mapping.yaml", "data"]
    manquants = [chemin for chemin in attendus if not (PROJECT_ROOT / chemin).exists()]
    if manquants:
        raise FileNotFoundError(f"Fichiers absents dans le conteneur : {manquants}")
    print("Tous les fichiers attendus sont présents.")


with DAG(
    dag_id="checkit_verification_env",
    description="Vérifie que l'environnement Airflow peut exécuter le code CheckIt.AI",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["checkit", "verification"],
) as dag:
    imports = PythonOperator(task_id="verifie_imports", python_callable=verifie_imports)
    fichiers = PythonOperator(task_id="verifie_fichiers", python_callable=verifie_fichiers)

    imports >> fichiers
