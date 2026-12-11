#!/usr/bin/env bash
# Initialise Superset (base, compte admin) puis lance le serveur web.
# Le tableau de bord est cree ensuite par le DAG Airflow (tache
# etape4_restitution.publier_dashboard), une fois les donnees exportees.
set -euo pipefail

superset db upgrade

superset fab create-admin \
    --username "${SUPERSET_ADMIN_USER:-admin}" \
    --firstname IL05 \
    --lastname Admin \
    --email "${SUPERSET_ADMIN_EMAIL:-admin@il05.local}" \
    --password "${SUPERSET_ADMIN_PASSWORD:-admin}" || true

superset init

exec gunicorn \
    --bind 0.0.0.0:8088 \
    --workers 2 \
    --worker-class gthread \
    --threads 4 \
    --timeout 120 \
    --limit-request-line 0 \
    --limit-request-field_size 0 \
    "superset.app:create_app()"
