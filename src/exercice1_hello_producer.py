"""Exercice 1 — Mise en place de Kafka et d'un producteur simple.

1. Crée le topic Kafka `weather_stream`.
2. Y envoie un message statique : {"msg": "Hello Kafka"}

Usage :
    python src/exercice1_hello_producer.py
    python src/exercice1_hello_producer.py --topic weather_stream --partitions 3
"""

import argparse
import json

from kafka import KafkaProducer
from kafka.serializer import JsonSerializer

from common import BOOTSTRAP_SERVERS, TOPIC_RAW, ensure_topic


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", default=TOPIC_RAW)
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--partitions", type=int, default=1)
    parser.add_argument("--message", default='{"msg": "Hello Kafka"}',
                        help="message JSON à envoyer")
    args = parser.parse_args()

    # 1. Création du topic (idempotent)
    ensure_topic(args.topic, num_partitions=args.partitions,
                 bootstrap_servers=args.bootstrap_servers)

    # 2. Envoi du message statique
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=JsonSerializer(),
        acks="all",
    )
    payload = json.loads(args.message)
    metadata = producer.send(args.topic, payload).get(timeout=10)
    producer.flush()
    producer.close()

    print(f"[producer] envoyé {payload} -> topic={metadata.topic} "
          f"partition={metadata.partition} offset={metadata.offset}")


if __name__ == "__main__":
    main()
