
import os

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, get_json_object

KAFKA_TOPIC = "github_events"
EXPECTED_COUNT = 207_338

BRONZE_PATH = os.environ.get(
    "IL05_BRONZE_PATH",
    "s3a://github-lakehouse/bronze/github_events/year=2015/month=01/day=01",
)

KAFKA_KEY = ["topic", "partition", "offset"]


def validate_batch(events):
    required_columns = {"raw_json", *KAFKA_KEY}
    missing = required_columns - set(events.columns)
    if missing:
        raise RuntimeError(f"Colonnes Bronze manquantes : {sorted(missing)}")

    events_with_ids = events.withColumn(
        "event_id", get_json_object(col("raw_json"), "$.id")
    )
    count = events_with_ids.count()
    unique_ids = events_with_ids.select("event_id").distinct().count()
    unique_offsets = events_with_ids.select(*KAFKA_KEY).distinct().count()
    invalid = events_with_ids.filter(
        col("event_id").isNull()
        | (col("event_id") == "")
        | col("topic").isNull()
        | (col("topic") != KAFKA_TOPIC)
        | col("partition").isNull()
        | col("offset").isNull()
    ).count()

    if count != EXPECTED_COUNT or unique_ids != count or unique_offsets != count or invalid:
        raise RuntimeError(
            f"Lot invalide : {count} lignes ({EXPECTED_COUNT} attendues), "
            f"{unique_ids} IDs distincts, {unique_offsets} clés Kafka distinctes, "
            f"{invalid} lignes invalides."
        )


def main():
    spark = (
        SparkSession.builder
        .appName("IL05-Kafka-To-Bronze")

        # Connexion MinIO / S3A
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.environ["AWS_ACCESS_KEY_ID"]
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.environ["AWS_SECRET_ACCESS_KEY"]
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false"
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint.region",
            "us-east-1"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    try:
        path = spark._jvm.org.apache.hadoop.fs.Path(BRONZE_PATH)
        filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
        if filesystem.exists(path):
            validate_batch(spark.read.json(BRONZE_PATH))
            print(f"Bronze existant validé : {EXPECTED_COUNT} événements dans {BRONZE_PATH}")
            return

        events = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .option("failOnDataLoss", "true")
            .load()
            .selectExpr("topic", "partition", "offset", "CAST(value AS STRING) AS raw_json")
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        validate_batch(events)
        events.write.mode("errorifexists").json(BRONZE_PATH)
        validate_batch(spark.read.json(BRONZE_PATH))
        print(f"Bronze enregistré : {EXPECTED_COUNT} événements dans {BRONZE_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
