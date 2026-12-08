
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count


# ============================================================
# 1. CONFIGURATION
# ============================================================

SILVER_PATH = os.environ.get(
    "IL05_SILVER_PATH",
    "s3a://github-lakehouse/silver/github_events_hudi/"
)

HUDI_JAR = (
    "/root/.ivy2/jars/"
    "org.apache.hudi_hudi-spark3.5-bundle_2.12-1.0.2.jar"
)


# ============================================================
# 2. CREATION SESSION SPARK + HUDI
# ============================================================

def create_spark_session():

    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")

    if not access_key or not secret_key:
        raise RuntimeError("Identifiants MinIO manquants.")

    if not os.path.isfile(HUDI_JAR):
        raise FileNotFoundError(
            f"JAR Hudi introuvable : {HUDI_JAR}"
        )

    spark = (
        SparkSession.builder
        .appName("Check-Silver-GitHub")

        # Apache Hudi
        .config("spark.jars", HUDI_JAR)
        .config(
            "spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog"
        )

        # MinIO / S3A
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
        )
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )

        # Spark
        .config(
            "spark.serializer",
            "org.apache.spark.serializer.KryoSerializer"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# ============================================================
# 3. DIAGNOSTIC SILVER
# ============================================================

def main():

    spark = create_spark_session()

    try:

        print("\n======================================")
        print("       DIAGNOSTIC COUCHE SILVER")
        print("======================================")

        print(f"\nSource : {SILVER_PATH}")

        # Lecture Hudi
        df = (
            spark.read
            .format("hudi")
            .load(SILVER_PATH)
        )

        # ----------------------------------------------------
        # SCHEMA
        # ----------------------------------------------------

        print("\n[1] SCHEMA SILVER")
        df.printSchema()

        # ----------------------------------------------------
        # NOMBRE D'EVENEMENTS
        # ----------------------------------------------------

        print("\n[2] STATISTIQUES GENERALES")

        total = df.count()

        print(f"Nombre total d'événements : {total}")

        # ----------------------------------------------------
        # VERIFICATION DES COLONNES
        # ----------------------------------------------------

        print("\n[3] COLONNES DISPONIBLES")

        print(df.columns)

        required = [
            "repo_name",
            "event_type",
            "actor_login"
        ]

        missing = [
            c for c in required if c not in df.columns
        ]

        if missing:
            raise RuntimeError(
                f"Colonnes manquantes : {missing}"
            )

        # ----------------------------------------------------
        # DEPOTS DISTINCTS
        # ----------------------------------------------------

        print("\n[4] DEPOTS DISTINCTS")

        repositories = (
            df.select("repo_name")
            .where(
                col("repo_name").isNotNull()
                & (col("repo_name") != "")
            )
            .distinct()
        )

        repo_count = repositories.count()

        print(f"Nombre de dépôts distincts : {repo_count}")

        repositories.show(20, truncate=False)

        # ----------------------------------------------------
        # DEPOTS INVALIDES
        # ----------------------------------------------------

        print("\n[5] VERIFICATION DES DEPOTS")

        invalid_repos = df.filter(
            col("repo_name").isNull()
            | (col("repo_name") == "")
        ).count()

        print(f"Dépôts NULL ou vides : {invalid_repos}")

        # ----------------------------------------------------
        # LANGAGE EXISTANT
        # ----------------------------------------------------

        print("\n[6] VERIFICATION DU LANGAGE")

        if "language" in df.columns:

            df.groupBy("language") \
                .agg(count("*").alias("total")) \
                .orderBy(col("total").desc()) \
                .show(20, truncate=False)

        else:
            print(
                "La colonne language n'existe pas dans Silver."
            )

        # ----------------------------------------------------
        # TOP TYPES
        # ----------------------------------------------------

        print("\n[7] TYPES D'EVENEMENTS")

        df.groupBy("event_type") \
            .count() \
            .orderBy(col("count").desc()) \
            .show(20, truncate=False)

        print("\n======================================")
        print("DIAGNOSTIC SILVER TERMINE")
        print("======================================")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
