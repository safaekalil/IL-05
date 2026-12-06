
# ==========================================
# BASE : PYTHON 3.12 + JAVA 17
# ==========================================
FROM python:3.12-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive

# ==========================================
# INSTALLATION JAVA ET OUTILS
# ==========================================
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        curl \
        procps \
        bash \
        ca-certificates && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# ==========================================
# INSTALLATION APACHE SPARK 3.5.3
# ==========================================
ENV SPARK_VERSION=3.5.3
ENV HADOOP_VERSION=3

RUN curl -fSL \
    "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
    -o /tmp/spark.tgz && \
    tar -xzf /tmp/spark.tgz -C /opt && \
    mv "/opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}" /opt/spark && \
    rm /tmp/spark.tgz

ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"
ENV PYSPARK_PYTHON=python
ENV PYSPARK_DRIVER_PYTHON=python

# ==========================================
# INSTALLATION CONNECTEUR MINIO / S3A
# Hadoop embarqué : 3.3.4
# ==========================================
RUN curl -fSL \
    https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    -o ${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar && \
    curl -fSL \
    https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.11.901/aws-java-sdk-bundle-1.11.901.jar \
    -o ${SPARK_HOME}/jars/aws-java-sdk-bundle-1.11.901.jar

# ==========================================
# PROJET PYTHON
# ==========================================
WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# ==========================================
# DOSSIERS DE TRAVAIL
# ==========================================
RUN mkdir -p /app/scripts /app/data /app/reports

# ==========================================
# VARIABLES MINIO
# ==========================================
ENV AWS_REGION=us-east-1

CMD ["bash", "-c", "sleep infinity"]
