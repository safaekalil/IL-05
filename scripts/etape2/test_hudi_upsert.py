import os
from uuid import uuid4

from pyspark.sql import SparkSession


table_path = f"s3a://github-lakehouse/tests/hudi_upsert/{uuid4().hex}"

spark = (
    SparkSession.builder.appName("IL05-Hudi-Upsert-Test")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

hudi_options = {
    "hoodie.table.name": "il05_hudi_upsert_test",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.recordkey.field": "event_id",
    "hoodie.datasource.write.precombine.field": "version",
    "hoodie.datasource.write.keygenerator.class":
        "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
    "hoodie.upsert.shuffle.parallelism": "2",
    "hoodie.insert.shuffle.parallelism": "2",
}


def write_event(status, version, operation, mode):
    event = spark.createDataFrame(
        [("evt-hudi-001", status, version)],
        "event_id string, status string, version long",
    )
    (
        event.write.format("hudi")
        .options(**hudi_options)
        .option("hoodie.datasource.write.operation", operation)
        .mode(mode)
        .save(table_path)
    )


try:
    write_event("initial", 1, "insert", "errorifexists")
    write_event("modifie", 2, "upsert", "append")

    rows = (
        spark.read.format("hudi")
        .load(table_path)
        .select("event_id", "status", "version")
        .collect()
    )
    actual = [tuple(row) for row in rows]
    expected = [("evt-hudi-001", "modifie", 2)]

    if actual != expected:
        raise AssertionError(f"Attendu : {expected}, obtenu : {actual}")

    print(f"PASS upsert Hudi — 1 ligne : {actual[0]}")
    print(f"Table de test : {table_path}")
finally:
    spark.stop()