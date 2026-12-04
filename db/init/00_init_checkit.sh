#!/bin/bash
# =============================================================================
# Initialisation de la base CheckIt.AI (exécutée UNE SEULE FOIS par l'image postgres,
# à la création du volume : tout script de /docker-entrypoint-initdb.d est lancé).
#
# Exécute les fichiers SQL de db/sql/ dans l'ordre, en transmettant les mots de passe
# des rôles applicatifs comme variables psql : ils ne sont jamais écrits dans un fichier SQL.
# Pour rejouer l'initialisation : docker compose down -v (supprime les données !)
# =============================================================================
set -euo pipefail   # arrêt à la première erreur

for fichier in /checkit-sql/*.sql; do
    echo ">>> CheckIt : exécution de $(basename "$fichier")"
    psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
         --set ON_ERROR_STOP=1 \
         --set etl_password="$CHECKIT_ETL_PASSWORD" \
         --set ml_password="$CHECKIT_ML_PASSWORD" \
         --set monitoring_password="$CHECKIT_MONITORING_PASSWORD" \
         --file "$fichier"
done
echo ">>> CheckIt : base initialisée"
