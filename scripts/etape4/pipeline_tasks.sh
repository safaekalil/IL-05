#!/usr/bin/env bash
# ==============================================
# ETAPE 4 - TACHES UNITAIRES DU PIPELINE IL-05
# ==============================================
# Chaque tache du DAG Airflow appelle ce script avec un nom de tache :
#
#   bash pipeline_tasks.sh <tache> [argument]
#
# Les scripts des etapes 1, 2 et 3 ne sont pas modifies : ce fichier les
# appelle un par un, avec les memes options Spark et les memes points de
# reprise (reports/pipeline_state/*.done) que scripts/run_pipeline.sh.
# Une tache deja terminee est donc sautee, et relancer le DAG ne duplique
# jamais les messages Kafka ni les tables du lakehouse.

set -Eeuo pipefail

# ==============================================
# 1. CONFIGURATION
# ==============================================

SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

MASTER="${SPARK_MASTER:-local[2]}"
MEMORY="${SPARK_DRIVER_MEMORY:-2g}"

AWS="org.apache.hadoop:hadoop-aws:${IL05_HADOOP_AWS:-3.3.4}"
HUDI="org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2"
KAFKA="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

RAW_DIR="/app/data/raw"
REPORTS="/app/reports"
STATE="$REPORTS/pipeline_state"

DATE="2015-01-01"
LAST_HOUR=22
EXPECTED_EVENTS=207338

export MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"
export PYTHONUNBUFFERED=1

mkdir -p "$RAW_DIR" "$REPORTS" "$STATE" "$REPORTS/etape4"

trap 'echo "[ERROR] tache ${TASK:-?} - ligne $LINENO" >&2' ERR

# ==============================================
# 2. FONCTIONS UTILITAIRES
# ==============================================

require_minio_credentials() {
    : "${AWS_ACCESS_KEY_ID:?AWS_ACCESS_KEY_ID manquant}"
    : "${AWS_SECRET_ACCESS_KEY:?AWS_SECRET_ACCESS_KEY manquant}"
}

run_python() {
    echo "=== Python : $1 ==="
    python3 "$SCRIPTS/$1" "${@:2}"
}

run_spark() {
    require_minio_credentials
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
        "$SCRIPTS/$2"
}

is_done() {
    [[ -f "$STATE/$1.done" ]]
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

skip() {
    echo "[SKIP] $*"
}

# Parametre "force_refresh" du DAG : recalcule les etapes 3 et 4.
# Applique uniquement par la premiere tache de l'etape 3 et par l'export,
# pour ne pas effacer un point de reprise pose plus tot dans le meme run.
forced() {
    [[ "${IL05_FORCE_REFRESH:-false}" == "true" ]]
}

# ==============================================
# 3. VALIDATIONS (identiques a run_pipeline.sh)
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

archive_signature() {
    local hour
    for hour in $(seq 0 "$LAST_HOUR"); do
        sha256sum "$RAW_DIR/$DATE-$hour.json.gz"
    done | sha256sum | cut -d ' ' -f 1
}

get_kafka_offsets() {
    python3 - <<'PY'
import json
import os
import time

from kafka import KafkaConsumer, TopicPartition

consumer = KafkaConsumer(
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    enable_auto_commit=False
)

try:
    for attempt in range(30):
        partitions = consumer.partitions_for_topic("github_events")
        if partitions:
            break
        time.sleep(2)
    else:
        raise RuntimeError("Topic Kafka indisponible")

    tp = [TopicPartition("github_events", p) for p in sorted(partitions)]
    start = consumer.beginning_offsets(tp)
    end = consumer.end_offsets(tp)

    offsets = {
        str(p.partition): {"start": start[p], "end": end[p]}
        for p in tp
    }

    print(json.dumps(
        {"total": sum(end[p] - start[p] for p in tp), "offsets": offsets},
        sort_keys=True
    ))
finally:
    consumer.close()
PY
}

get_kafka_count() {
    python3 -c \
        'import json,sys; print(json.loads(sys.argv[1])["total"])' \
        "$1"
}

# ==============================================
# 4. ETAPE 1 : GH ARCHIVE ET KAFKA
# ==============================================

task_telecharger() {
    local hour file

    for hour in $(seq 0 "$LAST_HOUR"); do
        file="$RAW_DIR/$DATE-$hour.json.gz"

        if [[ -s "$file" ]] && gzip -t "$file"; then
            skip "Archive existante : $(basename "$file")"
        else
            echo "[RUN] Telechargement heure $hour"
            rm -f "$file"
            run_python etape1/download_gharchive.py \
                --date "$DATE" --hour "$hour" --output-dir "$RAW_DIR"
        fi

        [[ -s "$file" ]]
        gzip -t "$file"
    done

    echo "[SUCCESS] $((LAST_HOUR + 1)) archives horaires disponibles"
}

task_valider_archives() {
    local signature
    signature="$(archive_signature)"

    if [[ -f "$STATE/archives.sha256" ]] \
        && [[ "$(cat "$STATE/archives.sha256")" == "$signature" ]] \
        && validate_archive_report; then
        skip "Archives deja validees"
    else
        echo "[RUN] Validation des archives"
        run_python etape1/read_gharchive.py
        run_python etape1/validate_events.py
        validate_archive_report

        invalidate bronze silver languages gold \
            hudi_upsert hudi_incremental analytics export
        rm -f "$STATE/kafka_offsets.json"
        printf '%s\n' "$signature" > "$STATE/archives.sha256"
    fi

    mark_done archives
}

task_creer_topic() {
    python3 - <<'PY'
import os
import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

for attempt in range(30):
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        )
        break
    except Exception:
        time.sleep(5)
else:
    raise RuntimeError("Kafka indisponible")

try:
    admin.create_topics([
        NewTopic(name="github_events", num_partitions=3, replication_factor=1)
    ])
    print("[SUCCESS] Topic github_events cree")
except TopicAlreadyExistsError:
    print("[SKIP] Topic github_events existe")
finally:
    admin.close()
PY
}

task_produire_kafka() {
    local offsets count
    offsets="$(get_kafka_offsets)"
    count="$(get_kafka_count "$offsets")"

    echo "Messages Kafka existants : $count"

    if [[ "$count" == "0" ]]; then
        echo "[RUN] Ingestion Kafka"
        invalidate kafka_consumer bronze silver languages gold \
            hudi_upsert hudi_incremental analytics export
        rm -f "$STATE/kafka_offsets.json"

        run_python etape1/kafka_producer.py

        offsets="$(get_kafka_offsets)"
        count="$(get_kafka_count "$offsets")"
    elif [[ "$count" == "$EXPECTED_EVENTS" ]]; then
        skip "Producteur Kafka deja execute"
    else
        echo "[ERROR] Nombre inattendu de messages Kafka : $count (attendu $EXPECTED_EVENTS)" >&2
        exit 1
    fi

    if [[ "$count" != "$EXPECTED_EVENTS" ]]; then
        echo "[ERROR] Ingestion Kafka incomplete" >&2
        exit 1
    fi
}

task_valider_kafka() {
    local offsets new_offsets
    offsets="$(get_kafka_offsets)"

    if [[ -f "$STATE/kafka_offsets.json" ]] \
        && [[ "$(cat "$STATE/kafka_offsets.json")" == "$offsets" ]] \
        && validate_consumer_report; then
        skip "Consommateur Kafka deja valide, offsets inchanges"
    else
        echo "[RUN] Validation du consommateur Kafka"
        invalidate bronze silver languages gold \
            hudi_upsert hudi_incremental analytics export
        rm -f "$STATE/kafka_offsets.json"

        run_python etape1/kafka_consumer_test.py
        validate_consumer_report

        new_offsets="$(get_kafka_offsets)"
        if [[ "$new_offsets" != "$offsets" ]]; then
            echo "[ERROR] Offsets modifies pendant la validation" >&2
            exit 1
        fi

        printf '%s\n' "$new_offsets" > "$STATE/kafka_offsets.tmp"
        mv "$STATE/kafka_offsets.tmp" "$STATE/kafka_offsets.json"
    fi

    mark_done kafka_consumer
}

# ==============================================
# 5. ETAPE 2 : BRONZE, SILVER, GOLD (HUDI)
# ==============================================

task_bronze() {
    if is_done bronze && run_spark "$AWS" etape2/test_bronze.py; then
        skip "Bronze deja valide"
    elif run_spark "$AWS" etape2/test_bronze.py; then
        echo "[SUCCESS] Bronze existant valide"
        mark_done bronze
    else
        echo "[RUN] Creation ou reconstruction Bronze"
        invalidate bronze silver languages gold \
            hudi_upsert hudi_incremental analytics export
        run_spark "$KAFKA,$AWS" etape2/kafka_to_bronze.py
        run_spark "$AWS" etape2/test_bronze.py
        mark_done bronze
    fi
}

task_silver() {
    if is_done silver && run_spark "$HUDI,$AWS" etape2/check_silver.py; then
        skip "Silver deja valide"
    else
        echo "[RUN] Construction Silver"
        run_spark "$HUDI,$AWS" etape2/bronze_to_silver.py
        run_spark "$HUDI,$AWS" etape2/check_silver.py
        invalidate languages gold hudi_upsert hudi_incremental analytics export
        mark_done silver
    fi
}

task_langages() {
    if is_done languages; then
        skip "Langages historiques deja extraits"
    else
        run_spark "$HUDI,$AWS" etape2/extract_historical_repo_languages.py
        mark_done languages
    fi
}

task_gold() {
    if is_done gold && run_spark "$HUDI,$AWS" etape2/test_gold.py; then
        skip "Gold deja valide"
    else
        echo "[RUN] Construction Gold"
        invalidate gold hudi_upsert hudi_incremental analytics export
        run_spark "$HUDI,$AWS" etape2/gold_historical_repo_languages.py
        run_spark "$HUDI,$AWS" etape2/test_gold.py
        mark_done gold
    fi
}

task_tests_hudi() {
    if [[ "${RUN_HUDI_TESTS:-1}" != "1" ]]; then
        skip "Tests Hudi desactives (RUN_HUDI_TESTS=0)"
        return
    fi

    if is_done hudi_upsert; then
        skip "Test upsert Hudi deja reussi"
    else
        run_spark "$HUDI,$AWS" etape2/test_hudi_upsert.py
        mark_done hudi_upsert
    fi

    if is_done hudi_incremental; then
        skip "Test incremental Hudi deja reussi"
    else
        run_spark "$HUDI,$AWS" etape2/test_hudi_incremental.py
        mark_done hudi_incremental
    fi
}

# ==============================================
# 6. ETAPE 3 : SPARK ANALYTICS ET KMEANS
# ==============================================
# Un seul point de reprise "analytics" pour les cinq scripts : il est pose
# par le dernier (test_etape3.py) et supprime des que Gold est reconstruit.

task_etape3() {
    local script="${1:?Script etape 3 manquant}"

    if [[ "$script" == "check_gold_inputs.py" ]] && forced; then
        echo "[FORCE] Recalcul des etapes 3 et 4 demande"
        invalidate analytics export
    fi

    if is_done analytics; then
        skip "Etape 3 deja validee ($script)"
        return
    fi

    if [[ "$script" == "check_gold_inputs.py" ]]; then
        rm -f "$REPORTS/etape3/validation_etape3.json"
    fi

    run_spark "$HUDI,$AWS" "etape3/$script"

    if [[ "$script" == "test_etape3.py" ]]; then
        invalidate export
        mark_done analytics
    fi
}

# ==============================================
# 7. ETAPE 4 : RESTITUTION
# ==============================================

task_exporter() {
    if forced; then
        invalidate export
    fi

    if is_done export; then
        skip "Tables Gold deja exportees vers PostgreSQL"
    else
        run_spark "$AWS" etape4/export_gold_to_postgres.py
        mark_done export
    fi
}

task_controle_qualite() {
    run_python etape4/quality_checks.py
}

task_dashboard() {
    run_python etape4/superset_dashboard.py
}

task_verifier_services() {
    run_python etape4/check_services.py
}

# ==============================================
# 8. AIGUILLAGE
# ==============================================

TASK="${1:-}"

case "$TASK" in
    verifier_services)  task_verifier_services ;;
    telecharger)        task_telecharger ;;
    valider_archives)   task_valider_archives ;;
    creer_topic)        task_creer_topic ;;
    produire_kafka)     task_produire_kafka ;;
    valider_kafka)      task_valider_kafka ;;
    bronze)             task_bronze ;;
    silver)             task_silver ;;
    langages)           task_langages ;;
    gold)               task_gold ;;
    tests_hudi)         task_tests_hudi ;;
    etape3)             task_etape3 "${2:-}" ;;
    exporter)           task_exporter ;;
    controle_qualite)   task_controle_qualite ;;
    dashboard)          task_dashboard ;;
    *)
        echo "Usage : $0 <tache> [argument]" >&2
        echo "Taches : verifier_services telecharger valider_archives creer_topic" >&2
        echo "         produire_kafka valider_kafka bronze silver langages gold" >&2
        echo "         tests_hudi etape3 <script.py> exporter controle_qualite dashboard" >&2
        exit 2
        ;;
esac
