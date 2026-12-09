#!/usr/bin/env bash
# Cree les trois bases du projet au premier demarrage de PostgreSQL :
#   airflow   : metadonnees Airflow (DAG, executions, logs)
#   superset  : metadonnees Superset (graphiques, tableaux de bord)
#   il05_gold : zone de restitution, copie des tables Gold pour Superset
set -euo pipefail

for db in "${AIRFLOW_DB_NAME:-airflow}" "${SUPERSET_DB_NAME:-superset}" "${IL05_GOLD_DB_NAME:-il05_gold}"; do
    if psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres -tAc \
        "SELECT 1 FROM pg_database WHERE datname = '$db'" | grep -q 1; then
        echo "Base $db deja presente"
    else
        psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
            -c "CREATE DATABASE \"$db\""
        echo "Base $db creee"
    fi
done
