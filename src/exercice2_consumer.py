"""Exercice 2 — Écriture d'un consommateur Kafka.

Lit les messages d'un topic Kafka passé en argument et les affiche
en temps réel, au fil de leur arrivée.

Usage :
    python src/exercice2_consumer.py weather_stream
    python src/exercice2_consumer.py weather_transformed --from-beginning
    python src/exercice2_consumer.py weather_stream --max-messages 5
"""

import argparse
import json
import sys
from datetime import datetime, timezone

from kafka import KafkaConsumer
from kafka.serializer import Deserializer

from common import BOOTSTRAP_SERVERS


class JsonOrTextDeserializer(Deserializer):
    """Décode la valeur du message : JSON si possible, texte brut sinon.

    Le consommateur devant marcher sur n'importe quel topic du pipeline, il ne
    peut pas présumer que toutes les valeurs sont du JSON.
    """

    def deserialize(self, topic, headers, data):
        if data is None:
            return None
        text = data.decode("utf-8", errors="replace")
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topic", help="topic Kafka à consommer")
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--group-id", default=None,
                        help="groupe de consommateurs (None = lecture indépendante)")
    parser.add_argument("--from-beginning", action="store_true",
                        help="relire le topic depuis le début")
    parser.add_argument("--max-messages", type=int, default=0,
                        help="s'arrêter après N messages (0 = sans limite)")
    parser.add_argument("--timeout-ms", type=int, default=0,
                        help="quitter après N ms sans message (0 = attendre indéfiniment)")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        enable_auto_commit=args.group_id is not None,
        consumer_timeout_ms=args.timeout_ms or float("inf"),
        value_deserializer=JsonOrTextDeserializer(),
    )

    print(f"[consumer] écoute du topic '{args.topic}' sur {args.bootstrap_servers} "
          f"({'depuis le début' if args.from_beginning else 'nouveaux messages'}) — Ctrl+C pour arrêter")

    count = 0
    try:
        for message in consumer:
            count += 1
            ts = datetime.fromtimestamp(message.timestamp / 1000, tz=timezone.utc)
            key = message.key.decode("utf-8") if message.key else None
            value = message.value
            if isinstance(value, (dict, list)):
                value = json.dumps(value, ensure_ascii=False)
            print(f"[{ts.isoformat()}] p{message.partition}@{message.offset} "
                  f"key={key} -> {value}", flush=True)
            if args.max_messages and count >= args.max_messages:
                break
    except KeyboardInterrupt:
        print("\n[consumer] interruption clavier", file=sys.stderr)
    finally:
        consumer.close()
        print(f"[consumer] {count} message(s) reçu(s)")


if __name__ == "__main__":
    main()
