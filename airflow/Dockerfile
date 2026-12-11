# ==============================================
# IMAGE AIRFLOW DU PROJET IL-05 (ETUDIANT 4)
# ==============================================
# Airflow 2.10 + Java 17 + PySpark 3.5.3 : les taches du DAG lancent les
# memes scripts et les memes spark-submit que le conteneur "pipeline",
# avec les memes chemins (/app/scripts, /app/data, /app/reports).

FROM python:3.12-slim-bookworm

ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.12

ENV DEBIAN_FRONTEND=noninteractive \
    PIP_NO_CACHE_DIR=1 \
    AIRFLOW_HOME=/opt/airflow \
    JAVA_HOME=/usr/lib/jvm/default-java \
    TZ=UTC \
    PYTHONUNBUFFERED=1

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        default-jre-headless \
        procps \
        curl \
        ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Airflow installe avec le fichier de contraintes officiel (versions testees).
RUN pip install \
        "apache-airflow[postgres]==${AIRFLOW_VERSION}" \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY requirements.txt /tmp/requirements-pipeline.txt
RUN pip install -r /tmp/requirements-pipeline.txt

RUN mkdir -p ${AIRFLOW_HOME}/dags ${AIRFLOW_HOME}/logs /app/scripts /app/data /app/reports

WORKDIR ${AIRFLOW_HOME}

CMD ["airflow", "version"]
