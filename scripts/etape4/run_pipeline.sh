
#!/usr/bin/env bash
set -euo pipefail

# ==============================================
# 1. CONFIGURATION
# ==============================================

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

MASTER="${SPARK_MASTER:-local[2]}"
MEMORY="${SPARK_DRIVER_MEMORY:-2g}"

AWS="org.apache.hadoop:hadoop-aws:${IL05_HADOOP_AWS:-3.3.4}"
HUDI="org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2"
KAFKA="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

export MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"
export PYTHONUNBUFFERED=1

: "${AWS_ACCESS_KEY_ID:?AWS_ACCESS_KEY_ID manquant}"
: "${AWS_SECRET_ACCESS_KEY:?AWS_SECRET_ACCESS_KEY manquant}"

mkdir -p /app/data/raw /app/reports

trap 'echo "ERREUR PIPELINE - ligne $LINENO" >&2' ERR

run_python() {
    echo "=== Execution : $1 ==="
    python3 "$ROOT/$1" "${@:2}"
}

run_spark() {
    echo "=== Spark : $2 ==="

    spark-submit \
        --master "$MASTER" \
        --driver-memory "$MEMORY" \
        --conf spark.network.timeout=300s \
        --conf spark.executor.heartbeatInterval=30s \
        --conf spark.sql.shuffle.partitions=8 \
        --conf spark.default.parallelism=2 \
        --packages "$1" \
        "$ROOT/$2"
}

echo "=========================================="
echo "         PIPELINE BIG DATA IL-05"
echo "=========================================="

# ==============================================
# 2. ETAPE 1 : TELECHARGEMENT GH ARCHIVE
# ==============================================

echo "=== ETAPE 1 : INGESTION ==="

for hour in $(seq 0 22); do
    run_python etape1/download_gharchive.py \
        --date 2015-01-01 \
        --hour "$hour" \
        --output-dir /app/data/raw
done

# Lecture des archives
run_python etape1/read_gharchive.py

# Validation des archives
run_python etape1/validate_events.py

python3 - <<'PY'
import json

with open("/app/reports/validation_report.json") as f:
    r = json.load(f)

assert r["archives_processed"] == 23
assert r["total_events"] == 207338
assert r["valid_events"] == 207338
assert r["invalid_events"] == 0
assert r["duplicate_events"] == 0
assert r["unique_event_ids"] == 207338

print("PASS : Archives GH Archive valides")
PY

# ==============================================
# 3. CREATION DU TOPIC KAFKA
# ==============================================

echo "=== Initialisation Kafka ==="

python3 - <<'PY'
import time
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

for attempt in range(30):
    try:
        admin = KafkaAdminClient(
            bootstrap_servers="kafka:9092"
        )
        break
    except Exception:
        time.sleep(5)
else:
    raise RuntimeError("Kafka indisponible")

try:
    admin.create_topics([
        NewTopic(
            name="github_events",
            num_partitions=3,
            replication_factor=1
        )
    ])
    print("Topic github_events cree")
except TopicAlreadyExistsError:
    print("Topic github_events deja existant")
finally:
    admin.close()
PY

# ==============================================
# 4. INGESTION KAFKA SANS DOUBLONS
# ==============================================

echo "=== Verification des offsets Kafka ==="

KAFKA_COUNT="$(python3 - <<'PY'
import time
from kafka import KafkaConsumer, TopicPartition

consumer = KafkaConsumer(
    bootstrap_servers="kafka:9092",
    enable_auto_commit=False
)

try:
    for attempt in range(30):
        partitions = consumer.partitions_for_topic(
            "github_events"
        )
        if partitions:
            break
        time.sleep(2)
    else:
        raise RuntimeError("Topic Kafka indisponible")

    tp = [
        TopicPartition("github_events", p)
        for p in sorted(partitions)
    ]

    start = consumer.beginning_offsets(tp)
    end = consumer.end_offsets(tp)

    print(sum(end[p] - start[p] for p in tp))
finally:
    consumer.close()
PY
)"

echo "Messages Kafka existants : $KAFKA_COUNT"

if [[ "$KAFKA_COUNT" == "0" ]]; then

    run_python etape1/kafka_producer.py

elif [[ "$KAFKA_COUNT" == "207338" ]]; then

    echo "Ingestion deja effectuee : on ne reinjecte pas."

else

    echo "ERREUR : nombre inattendu de messages Kafka."
    echo "Attendu : 0 ou 207338"
    echo "Obtenu  : $KAFKA_COUNT"
    exit 1

fi

# Test du consumer Kafka
run_python etape1/kafka_consumer_test.py

python3 - <<'PY'
import json

with open("/app/reports/consumer_report.json") as f:
    r = json.load(f)

assert r["messages_received"] == 207338
assert r["unique_event_ids"] == 207338
assert r["duplicates"] == 0
assert r["missing_messages"] == 0
assert r["errors_count"] == 0
assert r["validation"] == "SUCCESS"

print("PASS : Kafka valide")
PY

echo "=== ETAPE 1 TERMINEE ==="

# ==============================================
# 5. ETAPE 2 : BRONZE
# ==============================================

echo "=== ETAPE 2 : BRONZE ==="

run_spark "$KAFKA,$AWS" \
    etape2/kafka_to_bronze.py

run_spark "$AWS" \
    etape2/test_bronze.py

# ==============================================
# 6. ETAPE 2 : SILVER HUDI
# ==============================================

echo "=== ETAPE 2 : SILVER ==="

run_spark "$HUDI,$AWS" \
    etape2/bronze_to_silver.py

run_spark "$HUDI,$AWS" \
    etape2/check_silver.py

# ==============================================
# 7. EXTRACTION DES LANGAGES HISTORIQUES
# ==============================================

echo "=== EXTRACTION DES LANGAGES ==="

run_spark "$HUDI,$AWS" \
    etape2/extract_historical_repo_languages.py

# ==============================================
# 8. ETAPE 2 : GOLD
# ==============================================

echo "=== ETAPE 2 : GOLD ==="

run_spark "$HUDI,$AWS" \
    etape2/gold_historical_repo_languages.py

run_spark "$HUDI,$AWS" \
    etape2/test_gold.py

# ==============================================
# 9. TESTS HUDI
# ==============================================

if [[ "${RUN_HUDI_TESTS:-1}" == "1" ]]; then

    echo "=== TEST HUDI UPSERT ==="

    run_spark "$HUDI,$AWS" \
        etape2/test_hudi_upsert.py

    echo "=== TEST HUDI INCREMENTAL ==="

    run_spark "$HUDI,$AWS" \
        etape2/test_hudi_incremental.py

fi

echo "=== ETAPE 2 TERMINEE ==="

# ==============================================
# 10. ETAPE 3 : OPTIONNELLE
# ==============================================

if [[ "${RUN_ETAPE3:-0}" == "1" ]]; then

    echo "=== ETAPE 3 : ANALYTICS ==="

    run_spark "$HUDI,$AWS" \
        etape3/silver_to_gold_analytics.py

fi

# ==============================================
# 11. FIN DU PIPELINE
# ==============================================

echo "=========================================="
echo "       PIPELINE IL-05 : SUCCESS"
echo "=========================================="
echo "Etape 1 : SUCCESS"
echo "Etape 2 : SUCCESS"
echo "Bronze, Silver et Gold disponibles dans MinIO"
echo "Rapports disponibles dans /app/reports"
echo "=========================================="
