#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
PACKAGES="org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2,org.apache.hadoop:hadoop-aws:3.3.4"
mkdir -p /app/reports/etape3
rm -f /app/reports/etape3/validation_etape3.json
for file in check_gold_inputs.py gold_analytics.py trends_analytics.py kmeans_clustering.py test_etape3.py; do
  echo "=== $file ==="
  spark-submit --master "${SPARK_MASTER:-local[2]}" --driver-memory "${SPARK_DRIVER_MEMORY:-2g}" --conf spark.network.timeout=300s --conf spark.executor.heartbeatInterval=30s --conf spark.sql.shuffle.partitions=8 --conf spark.sql.session.timeZone=UTC --repositories https://repo.maven.apache.org/maven2 --packages "$PACKAGES" "$file"
done
echo 'PASS: Etape 3 terminée'
