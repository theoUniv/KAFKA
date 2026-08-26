#!/usr/bin/env bash
# Démarre un broker Kafka mono-nœud en mode KRaft (sans ZooKeeper).
# Télécharge la distribution Apache Kafka au premier lancement.
set -euo pipefail

KAFKA_VERSION="${KAFKA_VERSION:-3.9.0}"
SCALA_VERSION="${SCALA_VERSION:-2.13}"
DIST="kafka_${SCALA_VERSION}-${KAFKA_VERSION}"

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_DIR="$PROJECT_ROOT/.kafka"
KAFKA_HOME="$KAFKA_DIR/$DIST"
DATA_DIR="$PROJECT_ROOT/data"
LOG_DIRS="$DATA_DIR/kraft-logs"
SERVER_PROPERTIES="$DATA_DIR/server.properties"

mkdir -p "$KAFKA_DIR" "$LOG_DIRS"

if [ ! -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]; then
  if [ ! -s "$KAFKA_DIR/$DIST.tgz" ]; then
    echo "==> Téléchargement d'Apache Kafka $KAFKA_VERSION (~120 Mo)"
    # Téléchargement dans un fichier temporaire, renommé une fois complet :
    # une interruption ne laisse pas d'archive tronquée en place.
    curl -fL -C - --retry 3 -o "$KAFKA_DIR/$DIST.tgz.part" \
      "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/$DIST.tgz"
    mv "$KAFKA_DIR/$DIST.tgz.part" "$KAFKA_DIR/$DIST.tgz"
  fi
  echo "==> Extraction de $DIST"
  tar xzf "$KAFKA_DIR/$DIST.tgz" -C "$KAFKA_DIR"
fi

if nc -z localhost 9092 2>/dev/null; then
  echo "==> Un broker écoute déjà sur localhost:9092"
  exit 0
fi

# Configuration dérivée de celle de la distribution, avec les données du projet
# plutôt que /tmp. `kafka-storage.sh format` n'accepte pas de --override : le
# formatage et le démarrage doivent partager exactement le même fichier.
if [ ! -f "$SERVER_PROPERTIES" ]; then
  echo "==> Génération de $SERVER_PROPERTIES"
  sed -e "s|^log.dirs=.*|log.dirs=$LOG_DIRS|" \
      "$KAFKA_HOME/config/kraft/server.properties" > "$SERVER_PROPERTIES"
  echo "auto.create.topics.enable=true" >> "$SERVER_PROPERTIES"
fi

# Formatage du répertoire de stockage KRaft (une seule fois).
if [ ! -f "$LOG_DIRS/meta.properties" ]; then
  CLUSTER_ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
  echo "==> Formatage du stockage KRaft (cluster id $CLUSTER_ID)"
  "$KAFKA_HOME/bin/kafka-storage.sh" format \
    -t "$CLUSTER_ID" -c "$SERVER_PROPERTIES" --ignore-formatted > /dev/null
fi

echo "==> Démarrage du broker Kafka"
"$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$SERVER_PROPERTIES"

for _ in $(seq 1 60); do
  if nc -z localhost 9092 2>/dev/null; then
    echo "==> Broker prêt sur localhost:9092"
    exit 0
  fi
  sleep 1
done

echo "!! Le broker n'a pas démarré ; voir $KAFKA_HOME/logs/server.log" >&2
exit 1
