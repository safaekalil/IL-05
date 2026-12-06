"""Build a historical language reference using only evidence from the Bronze archive."""
import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from kafka_to_bronze import BRONZE_PATH

HISTORICAL_PATH = "s3a://github-lakehouse/silver/repository_languages_historical/"


def create_spark(name):
    return (SparkSession.builder.appName(name)
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
            .getOrCreate())


def main():
    spark = create_spark("IL05-Historical-Languages")
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = spark.read.json(BRONZE_PATH)
        # Repository metadata embedded in historical public events.
        # Never assign the language of a fork/head to the base repository.
        pairs = []
        for node in ("$.payload.pull_request.base.repo",
                     "$.payload.pull_request.head.repo",
                     "$.payload.repository", "$.repository"):
            pairs.append(F.struct(
                F.get_json_object("raw_json", node + ".full_name").alias("repo"),
                F.get_json_object("raw_json", node + ".language").alias("language")
            ))
        evidence = (
            raw.select(F.get_json_object("raw_json", "$.id").alias("event_id"),
                       F.explode(F.array(*pairs)).alias("pair"))
            .select("event_id", F.lower(F.trim("pair.repo")).alias("repo_name"),
                    F.trim("pair.language").alias("primary_language"))
            .filter(F.col("event_id").isNotNull() &
                    F.col("repo_name").rlike(r"^[^/]+/[^/]+$") &
                    F.col("primary_language").isNotNull() &
                    (F.col("primary_language") != ""))
            .dropDuplicates(["event_id", "repo_name", "primary_language"])
        )
        ranked = evidence.groupBy("repo_name", "primary_language").agg(
            F.count("*").alias("evidence_count"))
        window = Window.partitionBy("repo_name").orderBy(
            F.desc("evidence_count"), F.asc("primary_language"))
        result = ranked.withColumn("rank", F.row_number().over(window)).filter(
            F.col("rank") == 1).drop("rank").cache()
        count = result.count()
        if count == 0:
            raise RuntimeError("Aucune preuve historique trouvée; vérifier les archives Bronze.")
        result.write.mode("overwrite").parquet(HISTORICAL_PATH)
        assert spark.read.parquet(HISTORICAL_PATH).count() == count
        print(f"PASS: {count} dépôts avec langage historique observé. Les autres restent Unknown.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
