
#!/usr/bin/env bash
set -Eeuo pipefail

# ==============================================
# 1. CONFIGURATION
# ==============================================

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

MASTER="${SPARK_MASTER:-local[2]}"
MEMORY="${SPARK_DRIVER_MEMORY:-2g}"

AWS="org.apache.hadoop:hadoop-aws:${IL05_HADOOP_AWS:-3.3.4}"
HUDI="org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2"
KAFKA="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

RAW_DIR="/app/data/raw"
REPORTS="/app/reports"
STATE="$REPORTS/pipeline_state"

EXPECTED_EVENTS=207338

export MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"
export PYTHONUNBUFFERED=1

: "${AWS_ACCESS_KEY_ID:?AWS_ACCESS_KEY_ID manquant}"
: "${AWS_SECRET_ACCESS_KEY:?AWS_SECRET_ACCESS_KEY manquant}"

mkdir -p "$RAW_DIR" "$REPORTS" "$STATE"

trap 'echo "[ERROR] PIPELINE - ligne $LINENO" >&2' ERR

# ==============================================
# 2. FONCTIONS UTILITAIRES
# ==============================================

section() {
    echo ""
    echo "=========================================="
    echo "$1"
    echo "=========================================="
}

run_python() {
    echo "=== Python : $1 ==="
    python3 "$ROOT/$1" "${@:2}"
}

run_spark() {
    echo "=== Spark : $2 ==="

    spark-submit \
        --master "$MASTER" \
        --driver-memory "$MEMORY" \
        --conf spark.network.timeout=600s \
        --conf spark.executor.heartbeatInterval=60s \
        --conf spark.sql.shuffle.partitions=8 \
        --conf spark.default.parallelism=2 \
        --conf spark.sql.session.timeZone=UTC \
        --repositories https://repo.maven.apache.org/maven2 \
        --packages "$1" \
        "$ROOT/$2"
}

mark_done() {
    date -u > "$STATE/$1.tmp"
    mv "$STATE/$1.tmp" "$STATE/$1.done"
    echo "[SUCCESS] $1"
}

invalidate() {
    local step

    for step in "$@"; do
        rm -f "$STATE/$step.done"
    done
}

run_once() {
    local step="$1"
    shift

    if [[ -f "$STATE/$step.done" ]]; then
        echo "[SKIP] $step deja termine"
    else
        echo "[RUN] $step"
        "$@"
        mark_done "$step"
    fi
}

# ==============================================
# 3. VALIDATION DES RAPPORTS
# ==============================================

validate_archive_report() {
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
}

validate_consumer_report() {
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
}

# ==============================================
# 4. ETAPE 1 : TELECHARGEMENT
# ==============================================

section "PIPELINE BIG DATA IL-05"

section "ETAPE 1 : GH ARCHIVE"

for hour in $(seq 0 22); do

    FILE="$RAW_DIR/2015-01-01-$hour.json.gz"

    if [[ -s "$FILE" ]] && gzip -t "$FILE"; then

        echo "[SKIP] Archive existante : $(basename "$FILE")"

    else

        echo "[RUN] Telechargement heure $hour"

        rm -f "$FILE"

        run_python etape1/download_gharchive.py \
            --date 2015-01-01 \
            --hour "$hour" \
            --output-dir "$RAW_DIR"

    fi

    [[ -s "$FILE" ]]
    gzip -t "$FILE"

done

ARCHIVE_SIGNATURE="$(
    for hour in $(seq 0 22); do
        sha256sum "$RAW_DIR/2015-01-01-$hour.json.gz"
    done | sha256sum | cut -d ' ' -f 1
)"

if [[ -f "$STATE/archives.sha256" ]] \
    && [[ "$(cat "$STATE/archives.sha256")" == "$ARCHIVE_SIGNATURE" ]] \
    && validate_archive_report; then

    echo "[SKIP] Archives deja validees"

else

    echo "[RUN] Validation des archives"

    run_python etape1/read_gharchive.py
    run_python etape1/validate_events.py

    validate_archive_report

    invalidate bronze silver languages gold \
        hudi_upsert hudi_incremental analytics

    rm -f "$STATE/kafka_offsets.json"

    printf '%s\n' "$ARCHIVE_SIGNATURE" \
        > "$STATE/archives.sha256"

fi

mark_done archives

# ==============================================
# 5. CREATION DU TOPIC KAFKA
# ==============================================

section "INITIALISATION KAFKA"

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

    print("[SUCCESS] Topic github_events cree")

except TopicAlreadyExistsError:

    print("[SKIP] Topic github_events existe")

finally:
    admin.close()
PY

# ==============================================
# 6. VERIFICATION DES OFFSETS KAFKA
# ==============================================

get_kafka_offsets() {
    python3 - <<'PY'
import json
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

    offsets = {
        str(p.partition): {
            "start": start[p],
            "end": end[p]
        }
        for p in tp
    }

    result = {
        "total": sum(end[p] - start[p] for p in tp),
        "offsets": offsets
    }

    print(json.dumps(result, sort_keys=True))

finally:
    consumer.close()
PY
}

get_kafka_count() {
    python3 -c \
        'import json,sys; print(json.loads(sys.argv[1])["total"])' \
        "$1"
}

section "VERIFICATION DES DONNEES KAFKA"

KAFKA_OFFSETS="$(get_kafka_offsets)"
KAFKA_COUNT="$(get_kafka_count "$KAFKA_OFFSETS")"

echo "Messages Kafka existants : $KAFKA_COUNT"

if [[ "$KAFKA_COUNT" == "0" ]]; then

    echo "[RUN] Ingestion Kafka"

    # Les anciens resultats ne sont plus reutilisables.
    invalidate kafka_consumer bronze silver \
        languages gold hudi_upsert hudi_incremental analytics

    rm -f "$STATE/kafka_offsets.json"

    run_python etape1/kafka_producer.py

    KAFKA_OFFSETS="$(get_kafka_offsets)"
    KAFKA_COUNT="$(get_kafka_count "$KAFKA_OFFSETS")"

elif [[ "$KAFKA_COUNT" == "$EXPECTED_EVENTS" ]]; then

    echo "[SKIP] Kafka Producer deja execute"

else

    echo "[ERROR] Nombre inattendu de messages Kafka"
    echo "Attendu : $EXPECTED_EVENTS"
    echo "Obtenu  : $KAFKA_COUNT"
    exit 1

fi

if [[ "$KAFKA_COUNT" != "$EXPECTED_EVENTS" ]]; then

    echo "[ERROR] Ingestion Kafka incomplete"
    exit 1

fi

# ==============================================
# 7. KAFKA CONSUMER : REPRISE AUTOMATIQUE
# ==============================================

section "VALIDATION KAFKA CONSUMER"

if [[ -f "$STATE/kafka_offsets.json" ]] \
    && [[ "$(cat "$STATE/kafka_offsets.json")" == "$KAFKA_OFFSETS" ]] \
    && validate_consumer_report; then

    echo "[SKIP] Kafka Consumer deja valide"
    echo "[SKIP] Offsets Kafka inchanges"

else

    echo "[RUN] Validation Kafka Consumer"

    invalidate bronze silver languages gold \
        hudi_upsert hudi_incremental analytics

    rm -f "$STATE/kafka_offsets.json"

    run_python etape1/kafka_consumer_test.py

    validate_consumer_report

    NEW_OFFSETS="$(get_kafka_offsets)"

    if [[ "$NEW_OFFSETS" != "$KAFKA_OFFSETS" ]]; then

        echo "[ERROR] Offsets modifies pendant la validation"
        exit 1

    fi

    printf '%s\n' "$NEW_OFFSETS" \
        > "$STATE/kafka_offsets.tmp"

    mv "$STATE/kafka_offsets.tmp" \
        "$STATE/kafka_offsets.json"

fi

mark_done kafka_consumer

echo "=== ETAPE 1 : SUCCESS ==="

# ==============================================
# 8. ETAPE 2 : BRONZE
# ==============================================

section "ETAPE 2 : BRONZE"

if [[ -f "$STATE/bronze.done" ]] \
    && run_spark "$AWS" etape2/test_bronze.py; then

    echo "[SKIP] Bronze deja valide"

elif run_spark "$AWS" etape2/test_bronze.py; then

    echo "[SUCCESS] Bronze existant valide"

    mark_done bronze

else

    echo "[RUN] Creation ou reconstruction Bronze"

    invalidate bronze silver languages gold \
        hudi_upsert hudi_incremental analytics

    run_spark "$KAFKA,$AWS" \
        etape2/kafka_to_bronze.py

    run_spark "$AWS" \
        etape2/test_bronze.py

    mark_done bronze

fi

# ==============================================
# 9. ETAPE 2 : SILVER
# ==============================================

section "ETAPE 2 : SILVER HUDI"

if [[ -f "$STATE/silver.done" ]] \
    && run_spark "$HUDI,$AWS" etape2/check_silver.py; then

    echo "[SKIP] Silver deja valide"

else

    echo "[RUN] Verification Silver existant"

    # Pas de reutilisation apres reconstruction Bronze.
    if [[ -f "$STATE/silver.done" ]]; then
        invalidate silver languages gold \
            hudi_upsert hudi_incremental analytics
    fi

    run_spark "$HUDI,$AWS" \
        etape2/bronze_to_silver.py

    run_spark "$HUDI,$AWS" \
        etape2/check_silver.py

    invalidate languages gold \
        hudi_upsert hudi_incremental analytics

    mark_done silver

fi

# ==============================================
# 10. EXTRACTION DES LANGAGES HISTORIQUES
# ==============================================

section "EXTRACTION DES LANGAGES"

run_once languages \
    run_spark "$HUDI,$AWS" \
    etape2/extract_historical_repo_languages.py

# ==============================================
# 11. ETAPE 2 : GOLD
# ==============================================

section "ETAPE 2 : GOLD"

if [[ -f "$STATE/gold.done" ]] \
    && run_spark "$HUDI,$AWS" etape2/test_gold.py; then

    echo "[SKIP] Gold deja valide"

else

    echo "[RUN] Creation Gold"

    invalidate gold hudi_upsert \
        hudi_incremental analytics

    run_spark "$HUDI,$AWS" \
        etape2/gold_historical_repo_languages.py

    run_spark "$HUDI,$AWS" \
        etape2/test_gold.py

    mark_done gold

fi

# ==============================================
# 12. TESTS HUDI
# ==============================================

if [[ "${RUN_HUDI_TESTS:-1}" == "1" ]]; then

    section "TEST HUDI UPSERT"

    run_once hudi_upsert \
        run_spark "$HUDI,$AWS" \
        etape2/test_hudi_upsert.py

    section "TEST HUDI INCREMENTAL"

    run_once hudi_incremental \
        run_spark "$HUDI,$AWS" \
        etape2/test_hudi_incremental.py

else

    echo "[SKIP] Tests Hudi desactives"

fi

echo "=== ETAPE 2 : SUCCESS ==="

# ==============================================
# 13. ETAPE 3 : OPTIONNELLE
# ==============================================

if [[ "${RUN_ETAPE3:-0}" == "1" ]]; then

    section "ETAPE 3 : ANALYTICS"

    run_once analytics \
        run_spark "$HUDI,$AWS" \
        etape3/silver_to_gold_analytics.py

    echo "=== ETAPE 3 : SUCCESS ==="

else

    echo "[SKIP] Etape 3 desactivee"

fi

# ==============================================
# 14. FIN DU PIPELINE
# ==============================================

section "PIPELINE IL-05 : SUCCESS"

echo "Etape 1 : SUCCESS"
echo "Etape 2 : SUCCESS"
echo "Bronze, Silver et Gold disponibles dans MinIO"
echo "Rapports : $REPORTS"
echo "Checkpoints : $STATE"

if [[ "${RUN_ETAPE3:-0}" == "1" ]]; then
    echo "Etape 3 : SUCCESS"
fi

echo "=========================================="