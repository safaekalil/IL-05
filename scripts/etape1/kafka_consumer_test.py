
import json
from pathlib import Path
from collections import Counter, defaultdict

from kafka import KafkaConsumer, TopicPartition

# ==========================================
# 1. CONFIGURATION
# ==========================================

KAFKA_SERVER = "kafka:9092"
TOPIC_NAME = "github_events"

REPORT_DIR = Path("/app/reports")
REPORT_DIR.mkdir(parents=True, exist_ok=True)

REPORT_PATH = REPORT_DIR / "consumer_report.json"

# ==========================================
# 2. INITIALISATION DU CONSUMER
# ==========================================

print("\n========== KAFKA CONSUMER ==========")
print("Connexion à Kafka...")

consumer = KafkaConsumer(
    bootstrap_servers=[KAFKA_SERVER],
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    ),
    key_deserializer=lambda key: (
        key.decode("utf-8") if key else None
    ),
    max_poll_records=5000,
    request_timeout_ms=40000
)

try:
    # Récupération des partitions
    available_partitions = consumer.partitions_for_topic(
        TOPIC_NAME
    )

    if not available_partitions:
        raise RuntimeError(
            f"Aucune partition trouvée pour {TOPIC_NAME}"
        )

    partitions = [
        TopicPartition(TOPIC_NAME, p)
        for p in sorted(available_partitions)
    ]

    print("Partitions :", len(partitions))

    # Affectation explicite des partitions
    consumer.assign(partitions)

    # Récupération des offsets
    start_offsets = consumer.beginning_offsets(partitions)
    end_offsets = consumer.end_offsets(partitions)

    # Lecture depuis le début de chaque partition
    consumer.seek_to_beginning(*partitions)

    expected_messages = sum(
        end_offsets[p] - start_offsets[p]
        for p in partitions
    )

    print("\nOffsets de début et de fin :")

    for partition in partitions:
        print(
            f"Partition {partition.partition} : "
            f"début={start_offsets[partition]}, "
            f"fin={end_offsets[partition]}"
        )

    print("\nMessages attendus :", expected_messages)

    # ==========================================
    # 3. INITIALISATION DES COMPTEURS
    # ==========================================

    total = 0
    event_ids = set()
    duplicates = 0

    event_types = Counter()
    partition_counts = Counter()

    errors = []
    errors_count = 0
    examples = []

    # ==========================================
    # 4. LECTURE COMPLETE DE KAFKA
    # ==========================================

    print("\nDébut de la lecture...\n")

    while True:

        records = consumer.poll(
            timeout_ms=1000,
            max_records=5000
        )

        for topic_partition, messages in records.items():

            for message in messages:

                total += 1

                partition_counts[
                    message.partition
                ] += 1

                event = message.value

                if not isinstance(event, dict):
                    errors_count += 1

                    if len(errors) < 100:
                        errors.append(
                            "Message JSON invalide"
                        )
                    continue

                event_id = str(event.get("id", ""))

                # Vérification de l'identifiant
                if not event_id:
                    errors_count += 1

                    if len(errors) < 100:
                        errors.append(
                            f"Événement sans ID, "
                            f"partition={message.partition}, "
                            f"offset={message.offset}"
                        )

                else:
                    if event_id in event_ids:
                        duplicates += 1
                    else:
                        event_ids.add(event_id)

                # Vérification de la clé Kafka
                if message.key != event_id:
                    errors_count += 1

                    if len(errors) < 100:
                        errors.append(
                            f"Clé incorrecte : {event_id}"
                        )

                # Comptage des types
                event_types[
                    event.get("type", "Unknown")
                ] += 1

                # Exemples
                if len(examples) < 5:
                    examples.append({
                        "id": event_id,
                        "type": event.get("type"),
                        "repo": event.get("repo", {}).get("name"),
                        "partition": message.partition,
                        "offset": message.offset
                    })

        # Vérifier que chaque partition a atteint
        # son offset de fin au moment du démarrage
        completed = True

        for partition in partitions:
            current_position = consumer.position(partition)

            if current_position < end_offsets[partition]:
                completed = False
                break

        if total % 10000 == 0 and total > 0:
            print(
                f"Messages reçus : {total} / "
                f"{expected_messages}"
            )

        if completed:
            break

    # ==========================================
    # 5. FERMETURE
    # ==========================================

finally:
    consumer.close()

# ==========================================
# 6. RAPPORT FINAL
# ==========================================

unique_ids = len(event_ids)

missing_messages = expected_messages - total

print("\n========== RAPPORT CONSOMMATEUR ==========")

print("Messages attendus :", expected_messages)
print("Messages reçus :", total)
print("Identifiants uniques :", unique_ids)
print("Doublons :", duplicates)
print("Messages manquants :", missing_messages)
print("Erreurs :", errors_count)

print("\nRépartition par partition :")

for partition_id, count in sorted(partition_counts.items()):
    print(f"Partition {partition_id} : {count}")

print("\nRépartition par type :")

for event_type, count in event_types.most_common():
    print(f"{event_type}: {count}")

print("\nExemples :")

for example in examples:
    print(example)

# ==========================================
# 7. VALIDATION
# ==========================================

validation = (
    total == expected_messages
    and missing_messages == 0
    and duplicates == 0
    and errors_count == 0
)

print("\n========== VALIDATION ==========")

if validation:
    print("SUCCESS : Consumer valide !")
else:
    print("WARNING : Vérification incomplète ou anomalies détectées.")

# ==========================================
# 8. GENERATION DU RAPPORT JSON
# ==========================================

report = {
    "kafka_server": KAFKA_SERVER,
    "topic": TOPIC_NAME,
    "partitions": len(partitions),
    "start_offsets": {
        str(p.partition): start_offsets[p]
        for p in partitions
    },
    "end_offsets": {
        str(p.partition): end_offsets[p]
        for p in partitions
    },
    "expected_messages": expected_messages,
    "messages_received": total,
    "unique_event_ids": unique_ids,
    "duplicates": duplicates,
    "missing_messages": missing_messages,
    "errors_count": errors_count,
    "errors": errors,
    "partition_counts": {
        str(k): v for k, v in partition_counts.items()
    },
    "event_types": dict(event_types),
    "examples": examples,
    "validation": "SUCCESS" if validation else "WARNING"
}

with REPORT_PATH.open("w", encoding="utf-8") as output:
    json.dump(
        report,
        output,
        indent=4,
        ensure_ascii=False
    )

print("\nRapport enregistré :", REPORT_PATH)
print("==========================================")
