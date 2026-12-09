"""Configuration Superset du projet IL-05 (chargee via SUPERSET_CONFIG_PATH)."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Metadonnees Superset (utilisateurs, graphiques, tableaux de bord) dans PostgreSQL.
SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}".format(
        user=os.getenv("POSTGRES_USER", "il05"),
        password=os.getenv("POSTGRES_PASSWORD", "il05"),
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        db=os.getenv("SUPERSET_DB_NAME", "superset"),
    )
)

BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {
    "fr": {"flag": "fr", "name": "French"},
    "en": {"flag": "us", "name": "English"},
}

FEATURE_FLAGS = {
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
}

# Cache simple en memoire : suffisant pour une demonstration locale.
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
DATA_CACHE_CONFIG = CACHE_CONFIG

# Projet local : pas de HTTPS.
TALISMAN_ENABLED = False
WTF_CSRF_TIME_LIMIT = None
SUPERSET_WEBSERVER_TIMEOUT = 120
