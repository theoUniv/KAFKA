#!/usr/bin/env bash
# Lance un job Spark Structured Streaming avec le connecteur Kafka.
#   ./scripts/run_spark.sh src/exercice4_weather_transform.py [options...]
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="${PYTHON:-$PROJECT_ROOT/.venv/bin/python}"
PACKAGE="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

export PYSPARK_PYTHON="$PYTHON"
export PYSPARK_DRIVER_PYTHON="$PYTHON"

exec "$PROJECT_ROOT/.venv/bin/spark-submit" \
  --packages "$PACKAGE" \
  --conf spark.jars.ivy="$PROJECT_ROOT/.ivy2" \
  "$@"
