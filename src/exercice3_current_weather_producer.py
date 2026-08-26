"""Exercice 3 — Streaming de données météo en direct.

Producteur `current_weather` : interroge l'API Open-Meteo pour une
latitude/longitude passées en argument et envoie les données reçues
dans le topic Kafka `weather_stream`.

Usage :
    python src/exercice3_current_weather_producer.py --lat 48.8566 --lon 2.3522
    python src/exercice3_current_weather_producer.py --lat 48.8566 --lon 2.3522 \
        --city Paris --country France --interval 10 --count 20

Remarque : Open-Meteo renvoie `windspeed` en km/h. Le message publié
transporte la valeur brute *et* son unité (`windspeed_unit`) ; la
conversion en m/s est faite côté Spark (exercice 4), conformément à
« temperature et windspeed transformés si nécessaire ».
"""

import argparse
import json
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer

from common import BOOTSTRAP_SERVERS, TOPIC_RAW, ensure_topic

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


def fetch_current_weather(lat, lon, timeout=10):
    """Appelle Open-Meteo et renvoie le bloc `current_weather` + ses unités."""
    response = requests.get(
        OPEN_METEO_URL,
        params={
            "latitude": lat,
            "longitude": lon,
            "current_weather": "true",
            "timezone": "UTC",
        },
        timeout=timeout,
    )
    response.raise_for_status()
    return response.json()


def build_message(payload, lat, lon, city, country):
    """Met la réponse Open-Meteo à plat dans un message Kafka."""
    current = payload["current_weather"]
    units = payload.get("current_weather_units", {})

    # `time` est de la forme 2026-08-26T13:30 (UTC) -> on normalise en ISO 8601.
    event_time = datetime.fromisoformat(current["time"]).replace(tzinfo=timezone.utc)

    return {
        "city": city,
        "country": country,
        "latitude": payload.get("latitude", lat),
        "longitude": payload.get("longitude", lon),
        "event_time": event_time.isoformat().replace("+00:00", "Z"),
        "temperature": current.get("temperature"),
        "temperature_unit": units.get("temperature", "°C"),
        "windspeed": current.get("windspeed"),
        "windspeed_unit": units.get("windspeed", "km/h"),
        "winddirection": current.get("winddirection"),
        "weathercode": current.get("weathercode"),
        "is_day": current.get("is_day"),
        "ingested_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lat", type=float, required=True, help="latitude")
    parser.add_argument("--lon", type=float, required=True, help="longitude")
    # city/country sont optionnels ici : ils servent aux agrégats par ville/pays
    # de l'exercice 5. L'exercice 6 les remplira automatiquement via le geocoding.
    parser.add_argument("--city", default=None)
    parser.add_argument("--country", default=None)
    parser.add_argument("--topic", default=TOPIC_RAW)
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--interval", type=float, default=15.0,
                        help="secondes entre deux appels API")
    parser.add_argument("--count", type=int, default=0,
                        help="nombre de messages à produire (0 = infini)")
    args = parser.parse_args()

    city = args.city or f"{args.lat},{args.lon}"
    country = args.country or "unknown"

    ensure_topic(args.topic, bootstrap_servers=args.bootstrap_servers)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=DefaultSerializer(),
        value_serializer=JsonSerializer(),
        acks="all",
    )

    print(f"[current_weather] lat={args.lat} lon={args.lon} city={city} "
          f"country={country} -> topic '{args.topic}' (intervalle {args.interval}s)")

    sent = 0
    try:
        while True:
            try:
                message = build_message(
                    fetch_current_weather(args.lat, args.lon),
                    args.lat, args.lon, city, country,
                )
            except (requests.RequestException, KeyError, ValueError) as exc:
                print(f"[current_weather] appel API en échec : {exc}")
                time.sleep(args.interval)
                continue

            # La clé de partitionnement est la ville : tous les relevés d'une
            # même ville atterrissent dans la même partition (ordre garanti).
            metadata = producer.send(args.topic, key=city, value=message).get(timeout=10)
            sent += 1
            print(f"[current_weather] #{sent} offset={metadata.offset} "
                  f"{message['event_time']} temp={message['temperature']}"
                  f"{message['temperature_unit']} vent={message['windspeed']}"
                  f"{message['windspeed_unit']}", flush=True)

            if args.count and sent >= args.count:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\n[current_weather] arrêt demandé")
    finally:
        producer.flush()
        producer.close()
        print(f"[current_weather] {sent} message(s) publié(s)")


if __name__ == "__main__":
    main()
