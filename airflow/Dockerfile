# Image Airflow du projet CheckIt.AI
# = image officielle Apache Airflow + dépendances des scripts d'extraction / transformation.
#
# Pourquoi une image sur mesure plutôt que _PIP_ADDITIONAL_REQUIREMENTS ?
# La documentation officielle réserve cette variable aux tests rapides : elle réinstalle
# les paquets à CHAQUE démarrage de conteneur. Ici, ils sont installés une seule fois au build.
ARG AIRFLOW_VERSION=3.3.1
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

# L'installation se fait avec l'utilisateur "airflow" (jamais root), comme le recommande la doc
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt

# Le code du projet (app/, config/) est MONTÉ par docker-compose, pas copié :
# une modification du code est visible immédiatement, sans reconstruire l'image.
ENV PYTHONPATH=/opt/airflow/project
