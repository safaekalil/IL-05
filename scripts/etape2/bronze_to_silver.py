import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    get_json_object,
    to_timestamp,
    to_date,
    unix_timestamp,
    row_number,
    count,
    lit
)
from pyspark.sql.window import Window


# ============================================================
# CONFIGURATION
# ============================================================

BRONZE_PATH = os.environ.get(
    "IL05_BRONZE_PATH",
    "s3a://github-lakehouse/bronze/github_events/year=2015/month=01/day=01/"
)

SILVER_PATH = os.environ.get(
    "IL05_SILVER_PATH",
    "s3a://github-lakehouse/silver/github_events_hudi/"
)

TABLE_NAME = "github_events_hudi"

SUPPORTED_TYPES = [
    "PushEvent",
    "PullRequestEvent",
    "IssuesEvent"
]


# ============================================================
# MAIN
# ============================================================

def main():

    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")

    if not access_key or not secret_key:
        raise RuntimeError(
            "AWS_ACCESS_KEY_ID ou AWS_SECRET_ACCESS_KEY manquant."
        )

    spark = (
        SparkSession.builder
        .appName("Bronze-To-Silver-Hudi")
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
        .config(
            "spark.serializer",
            "org.apache.spark.serializer.KryoSerializer"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("\n========== BRONZE -> SILVER ==========")
        print(f"Source BRONZE : {BRONZE_PATH}")
        print(f"Destination   : {SILVER_PATH}")

        # ----------------------------------------------------
        # 1. LECTURE BRONZE
        # ----------------------------------------------------

        print("\n[1] Lecture des données Bronze...")

        bronze_df = spark.read.json(BRONZE_PATH)

        required_columns = {"raw_json", "partition", "offset"}
        missing_columns = required_columns - set(bronze_df.columns)

        if missing_columns:
            raise RuntimeError(
                f"Colonnes Bronze manquantes : {missing_columns}"
            )

        bronze_count = bronze_df.count()
        print(f"Lignes Bronze : {bronze_count}")

        if bronze_count == 0:
            raise RuntimeError("Le dossier Bronze est vide.")

        # ----------------------------------------------------
        # 2. EXTRACTION DES CHAMPS JSON
        # ----------------------------------------------------

        print("\n[2] Extraction des champs JSON...")

        extracted_df = bronze_df.select(
            get_json_object(col("raw_json"), "$.id").alias("event_id"),
            get_json_object(col("raw_json"), "$.type").alias("event_type"),
            get_json_object(col("raw_json"), "$.repo.name").alias("repo_name"),
            get_json_object(col("raw_json"), "$.actor.login").alias("actor_login"),
            get_json_object(col("raw_json"), "$.created_at").alias("created_at"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset")
        )

        # ----------------------------------------------------
        # 3. VALIDATION DES DONNEES
        # ----------------------------------------------------

        print("\n[3] Validation des événements...")

        parsed_df = extracted_df.withColumn(
            "event_ts",
            to_timestamp(col("created_at"))
        )

        valid_condition = (
            col("event_id").isNotNull()
            & (col("event_id") != "")
            & col("event_type").isNotNull()
            & (col("event_type") != "")
            & col("repo_name").isNotNull()
            & (col("repo_name") != "")
            & col("actor_login").isNotNull()
            & (col("actor_login") != "")
            & col("event_ts").isNotNull()
            & col("kafka_partition").isNotNull()
            & col("kafka_offset").isNotNull()
        )

        invalid_count = parsed_df.filter(
            ~valid_condition
        ).count()

        valid_df = parsed_df.filter(valid_condition)

        print(f"Événements invalides : {invalid_count}")

        # ----------------------------------------------------
        # 4. TYPES NON SUPPORTES
        # ----------------------------------------------------

        print("\n[4] Analyse des types d'événements...")

        unsupported_df = (
            valid_df
            .filter(~col("event_type").isin(SUPPORTED_TYPES))
            .groupBy("event_type")
            .agg(count("*").alias("total"))
            .orderBy(col("total").desc())
        )

        unsupported_df.show(50, truncate=False)

        unsupported_count = valid_df.filter(
            ~col("event_type").isin(SUPPORTED_TYPES)
        ).count()

        # ----------------------------------------------------
        # 5. FILTRAGE
        # ----------------------------------------------------

        print("\n[5] Filtrage des événements...")

        filtered_df = valid_df.filter(
            col("event_type").isin(SUPPORTED_TYPES)
        )

        filtered_count = filtered_df.count()

        print(f"Événements après filtrage : {filtered_count}")

        # ----------------------------------------------------
        # 6. SUPPRESSION DES DOUBLONS
        # ----------------------------------------------------

        print("\n[6] Suppression des doublons...")

        window_spec = (
            Window
            .partitionBy("event_id")
            .orderBy(
                col("event_ts").desc(),
                col("kafka_partition").desc(),
                col("kafka_offset").desc()
            )
        )

        deduplicated_df = (
            filtered_df
            .withColumn("row_num", row_number().over(window_spec))
            .filter(col("row_num") == 1)
            .drop("row_num")
        )

        deduplicated_count = deduplicated_df.count()
        duplicates_count = filtered_count - deduplicated_count

        print(f"Doublons supprimés : {duplicates_count}")
        print(f"Événements uniques : {deduplicated_count}")

        # ----------------------------------------------------
        # 7. CONSTRUCTION DU SCHEMA SILVER
        # ----------------------------------------------------

        print("\n[7] Construction du schéma Silver...")

        silver_df = deduplicated_df.select(
            col("event_id").cast("string").alias("event_id"),
            col("event_type").cast("string").alias("event_type"),
            col("repo_name").cast("string").alias("repo_name"),
            col("actor_login").cast("string").alias("actor_login"),
            col("event_ts"),
            to_date(col("event_ts")).alias("event_date"),
            (unix_timestamp(col("event_ts")) * 1000)
                .cast("long").alias("event_epoch_ms"),
            lit(None).cast("string").alias("repo_language_observed")
        )

        # ----------------------------------------------------
        # 8. CONFIGURATION HUDI
        # ----------------------------------------------------

        print("\n[8] Configuration Apache Hudi...")

        hudi_options = {
            "hoodie.table.name": TABLE_NAME,
            "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
            "hoodie.datasource.write.operation": "upsert",
            "hoodie.datasource.write.recordkey.field": "event_id",
            "hoodie.datasource.write.partitionpath.field": "event_date",
            "hoodie.datasource.write.precombine.field": "event_epoch_ms",
            "hoodie.datasource.write.keygenerator.class":
                "org.apache.hudi.keygen.SimpleKeyGenerator",
            "hoodie.datasource.write.hive_style_partitioning": "true"
        }

        # ----------------------------------------------------
        # 9. ECRITURE HUDI DANS MINIO
        # ----------------------------------------------------

        print("\n[9] Écriture Apache Hudi dans MinIO...")

        (
            silver_df.write
            .format("hudi")
            .options(**hudi_options)
            .mode("append")
            .save(SILVER_PATH)
        )

        print("Écriture Hudi terminée.")

        # ----------------------------------------------------
        # 10. RELECTURE SILVER
        # ----------------------------------------------------

        print("\n[10] Relecture de la table Silver...")

        result_df = (
            spark.read
            .format("hudi")
            .load(SILVER_PATH)
        )

        silver_count = result_df.count()

        distinct_count = (
            result_df.select("event_id").distinct().count()
        )

        null_id_count = result_df.filter(
            col("event_id").isNull()
        ).count()

        null_required_count = result_df.filter(
            col("event_type").isNull()
            | col("repo_name").isNull()
            | col("actor_login").isNull()
            | col("event_ts").isNull()
            | col("event_date").isNull()
        ).count()

        # ----------------------------------------------------
        # 11. VALIDATION FINALE
        # ----------------------------------------------------

        print("\n========== RESULTATS BRONZE -> SILVER ==========")

        print(f"Bronze total           : {bronze_count}")
        print(f"Événements invalides   : {invalid_count}")
        print(f"Types non retenus      : {unsupported_count}")
        print(f"Événements filtrés     : {filtered_count}")
        print(f"Doublons supprimés     : {duplicates_count}")
        print(f"Événements uniques     : {deduplicated_count}")
        print(f"Lignes Silver          : {silver_count}")
        print(f"Identifiants distincts : {distinct_count}")
        print(f"Identifiants NULL      : {null_id_count}")
        print(f"Lignes avec champs obligatoires NULL : {null_required_count}")

        print("\nSchéma Silver :")
        result_df.printSchema()

        print("\nExemples Silver :")
        result_df.select(
            "event_id",
            "event_type",
            "repo_name",
            "actor_login",
            "event_ts",
            "event_date",
            "event_epoch_ms",
            "repo_language_observed"
        ).show(5, truncate=False)

        if (
            silver_count != deduplicated_count
            or silver_count != distinct_count
            or null_id_count != 0
            or null_required_count != 0
        ):
            raise RuntimeError(
                "Échec de validation de la table Silver."
            )

        print("\nSUCCESS : validation Silver réussie !")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()