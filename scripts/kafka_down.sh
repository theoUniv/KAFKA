#!/usr/bin/env bash
# Arrête le broker Kafka démarré par kafka_up.sh.
set -uo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="$(find "$PROJECT_ROOT/.kafka" -maxdepth 1 -type d -name 'kafka_*' | head -1)"

if [ -n "$KAFKA_HOME" ] && [ -x "$KAFKA_HOME/bin/kafka-server-stop.sh" ]; then
  "$KAFKA_HOME/bin/kafka-server-stop.sh" || true
fi
echo "==> Broker arrêté"
