"""Configuration commune de l'etape 4 (Airflow et tableau de bord).

Toutes les valeurs viennent des variables d'environnement definies dans
docker-compose.yml (et .env). Les valeurs par defaut correspondent aux
noms des services Docker Compose.
"""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

# ----------------------------------------------
# Zone Gold de l'etape 3 (tables Parquet dans MinIO)
# ----------------------------------------------
GOLD_ETAPE3_PATH = os.getenv(
    "IL05_GOLD_ETAPE3_PATH", "s3a://github-lakehouse/gold/etape3/"
)

# Nombre d'evenements attendus dans les tables Gold (meme valeur que
# scripts/etape3/common_stage3.py : EXPECTED).
EXPECTED_GOLD_EVENTS = int(os.getenv("IL05_EXPECTED_GOLD_EVENTS", "130432"))
EXPECTED_HOURS = 23

# ----------------------------------------------
# Tables exportees vers PostgreSQL pour Superset
# nom Parquet (etape 3) -> (table PostgreSQL, cle unique)
# ----------------------------------------------
EXPORTED_TABLES = {
    "github_hourly_activity": ("gold_hourly_activity", ["hour_start"]),
    "github_language_stats": ("gold_language_stats", ["language"]),
    "github_language_hourly": ("gold_language_hourly", ["language", "hour_start"]),
    "github_language_trends": ("gold_language_trends", ["language", "hour_start"]),
    "github_language_repo_stats": ("gold_language_repo_stats", ["language", "repo_name"]),
    "github_repo_stats": ("gold_repo_stats", ["repo_name"]),
    "github_contributor_stats": ("gold_contributor_stats", ["actor_login"]),
    "top_repositories": ("gold_top_repositories", ["repo_name"]),
    "top_languages": ("gold_top_languages", ["language"]),
    "top_contributors": ("gold_top_contributors", ["actor_login"]),
    "top_growing_language": ("gold_top_growing_language", ["language", "hour_start"]),
    "top_growing_repo": ("gold_top_growing_repo", ["repo_name", "hour_start"]),
    "github_repo_clusters": ("gold_repo_clusters", ["repo_name"]),
    "github_cluster_profiles": ("gold_cluster_profiles", ["cluster_id"]),
}

# ----------------------------------------------
# Base PostgreSQL de restitution (zone de service)
# ----------------------------------------------
GOLD_DB = {
    "host": os.getenv("IL05_GOLD_DB_HOST", "postgres"),
    "port": int(os.getenv("IL05_GOLD_DB_PORT", "5432")),
    "dbname": os.getenv("IL05_GOLD_DB_NAME", "il05_gold"),
    "user": os.getenv("IL05_GOLD_DB_USER", "il05"),
    "password": os.getenv("IL05_GOLD_DB_PASSWORD", "il05"),
}


def gold_db_sqlalchemy_uri():
    """URI utilisee par Superset pour lire la base Gold."""
    from urllib.parse import quote_plus

    return (
        "postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}".format(
            user=quote_plus(GOLD_DB["user"]),
            password=quote_plus(GOLD_DB["password"]),
            host=GOLD_DB["host"],
            port=GOLD_DB["port"],
            dbname=GOLD_DB["dbname"],
        )
    )


def connect_gold_db():
    import psycopg2

    return psycopg2.connect(connect_timeout=10, **GOLD_DB)


# ----------------------------------------------
# Superset
# ----------------------------------------------
SUPERSET_URL = os.getenv("SUPERSET_URL", "http://superset:8088").rstrip("/")
SUPERSET_USER = os.getenv("SUPERSET_ADMIN_USER", "admin")
SUPERSET_PASSWORD = os.getenv("SUPERSET_ADMIN_PASSWORD", "admin")

# ----------------------------------------------
# Rapports
# ----------------------------------------------
REPORTS_DIR = Path(os.getenv("IL05_REPORTS", "/app/reports")) / "etape4"


def write_report(name, payload):
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    payload = {"generated_at": datetime.now(timezone.utc).isoformat(), **payload}
    path = REPORTS_DIR / name
    tmp = path.with_suffix(".tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    tmp.replace(path)
    return path


def read_report(name):
    path = REPORTS_DIR / name
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))
