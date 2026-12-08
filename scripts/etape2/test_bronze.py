"""Read-only validation of the existing Bronze zone."""
from kafka_to_bronze import BRONZE_PATH, validate_batch
from extract_historical_repo_languages import create_spark

if __name__ == "__main__":
    spark = create_spark("IL05-Test-Bronze")
    try:
        validate_batch(spark.read.json(BRONZE_PATH))
        print("PASS: Bronze count, event IDs and Kafka keys.")
    finally:
        spark.stop()
