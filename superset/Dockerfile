# ==============================================
# IMAGE SUPERSET DU PROJET IL-05 (ETUDIANT 4)
# ==============================================
FROM apache/superset:4.1.2

USER root
# Pilote PostgreSQL : base de metadonnees Superset et base Gold.
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
USER superset
