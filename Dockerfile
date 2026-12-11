FROM python:3.12-slim-bookworm

# Java 17 : obligatoire pour spark-submit (PySpark lance une JVM).
# Sans Java, les jobs Spark des etapes 2 et 3 echouent avec
# "JAVA_HOME is not set" sur une machine qui construit l'image pour la
# premiere fois.
ENV DEBIAN_FRONTEND=noninteractive \
    JAVA_HOME=/usr/lib/jvm/default-java

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        default-jre-headless \
        procps && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
COPY scripts/ ./scripts/

RUN pip install --no-cache-dir -r requirements.txt

COPY scripts/ ./scripts/

CMD ["python", "scripts/etape1/download_gharchive.py"]
