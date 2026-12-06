import sys
import time

from pyspark.sql import SparkSession


run_id = sys.argv[1]
phase = sys.argv[2]

expected_by_phase = {
    "1": ["evt-test-001"],
    "2": ["evt-test-001", "evt-test-002"],
}
expected = expected_by_phase[phase]

topic = f"github_events_stream_test_{run_id}"
base_path = f"/app/data/tests/kafka_streaming/{run_id}"
output_path = f"{base_path}/bronze"
checkpoint_path = f"{base_path}/checkpoint"

spark = SparkSession.builder.appName("IL05-Kafka-Streaming-Test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", topic)
    .option("startingOffsets", "earliest")
    .load()
    .selectExpr("CAST(value AS STRING) AS event_id", "partition", "offset")
)

query = (
    events.writeStream.format("parquet")
    .outputMode("append")
    .option("path", output_path)
    .option("checkpointLocation", checkpoint_path)
    .trigger(processingTime="5 seconds")
    .start()
)

try:
    print(f"STREAM DEMARRE — phase {phase} — topic {topic}", flush=True)
    deadline = time.monotonic() + 300

    while time.monotonic() < deadline:
        if not query.isActive:
            raise RuntimeError(f"Le stream s'est arrêté : {query.exception()}")

        progress = query.lastProgress
        if any(batch["numInputRows"] > 0 for batch in query.recentProgress):
            rows = spark.read.parquet(output_path).select("event_id").collect()
            actual = sorted(row.event_id for row in rows)

            if actual != expected:
                raise AssertionError(f"Attendu : {expected}, obtenu : {actual}")

            print(f"PASS phase {phase} — événements Bronze : {actual}", flush=True)
            break

        time.sleep(2)
    else:
        raise TimeoutError("Aucun nouveau lot Kafka traité dans les 5 minutes.")
finally:
    query.stop()
    spark.stop()