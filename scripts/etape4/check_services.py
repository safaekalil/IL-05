"""Verifie que les services necessaires au pipeline repondent.

Premiere tache du DAG : si Kafka, MinIO ou PostgreSQL ne repondent pas,
le DAG s'arrete tout de suite avec un message clair au lieu d'echouer
plus loin au milieu d'un job Spark.
"""
import os
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from il05_config import SUPERSET_URL, connect_gold_db, write_report  # noqa: E402

TIMEOUT_SECONDS = int(os.getenv("IL05_SERVICES_TIMEOUT", "300"))


def check_kafka():
    from kafka.admin import KafkaAdminClient

    admin = KafkaAdminClient(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        request_timeout_ms=10000,
    )
    try:
        topics = sorted(admin.list_topics())
        return "topics : " + (", ".join(topics) if topics else "aucun")
    finally:
        admin.close()


def check_http(url):
    with urllib.request.urlopen(url, timeout=10) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")
    return "HTTP 200"


def check_minio():
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000").rstrip("/")
    return check_http(endpoint + "/minio/health/live")


def check_postgres():
    with connect_gold_db() as conn, conn.cursor() as cur:
        cur.execute("SELECT version()")
        return cur.fetchone()[0].split(",")[0]


def check_superset():
    return check_http(SUPERSET_URL + "/health")


# (nom, fonction, obligatoire)
CHECKS = [
    ("Kafka", check_kafka, True),
    ("MinIO", check_minio, True),
    ("PostgreSQL Gold", check_postgres, True),
    ("Superset", check_superset, False),
]


def wait_for(name, check, required):
    deadline = time.monotonic() + (TIMEOUT_SECONDS if required else 30)
    last_error = None

    while time.monotonic() < deadline:
        try:
            detail = check()
            print(f"[OK] {name} : {detail}")
            return {"status": "OK", "detail": detail}
        except Exception as error:  # noqa: BLE001 - on affiche toute erreur
            last_error = error
            time.sleep(5)

    level = "ERROR" if required else "WARN"
    print(f"[{level}] {name} indisponible : {last_error}")
    return {"status": level, "detail": str(last_error)}


def main():
    results = {name: wait_for(name, check, required) for name, check, required in CHECKS}
    failed = [name for name, result in results.items() if result["status"] == "ERROR"]

    write_report(
        "services_report.json",
        {"status": "FAIL" if failed else "PASS", "services": results},
    )

    if failed:
        raise SystemExit("Services indisponibles : " + ", ".join(failed))

    print("PASS : services disponibles")


if __name__ == "__main__":
    main()
