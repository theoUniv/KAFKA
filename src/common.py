"""Constantes et petits utilitaires partagés par les exercices 1 à 5."""

import os

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPIC_RAW = "weather_stream"
TOPIC_TRANSFORMED = "weather_transformed"
TOPIC_AGGREGATES = "weather_aggregates"

# Connecteur Kafka pour Spark Structured Streaming.
# pyspark 3.5.3 est compilé avec Scala 2.12 -> suffixe _2.12.
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

# Seuils d'alerte de l'exercice 4.
WIND_LEVEL_1_MS = 10.0   # vent modéré à partir de 10 m/s
WIND_LEVEL_2_MS = 20.0   # vent fort au-delà de 20 m/s
HEAT_LEVEL_1_C = 25.0    # chaleur modérée à partir de 25 °C
HEAT_LEVEL_2_C = 35.0    # canicule au-delà de 35 °C


def ensure_topic(name, num_partitions=1, replication_factor=1, bootstrap_servers=None):
    """Crée le topic s'il n'existe pas déjà. Idempotent."""
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers or BOOTSTRAP_SERVERS,
        client_id="weather-admin",
    )
    try:
        admin.create_topics(
            [NewTopic(name=name, num_partitions=num_partitions,
                      replication_factor=replication_factor)]
        )
        print(f"[admin] topic '{name}' créé "
              f"(partitions={num_partitions}, replication={replication_factor})")
    except TopicAlreadyExistsError:
        print(f"[admin] topic '{name}' existe déjà")
    finally:
        admin.close()


def wind_alert_level(windspeed_ms):
    """< 10 m/s -> level_0 | 10-20 m/s -> level_1 | > 20 m/s -> level_2"""
    if windspeed_ms < WIND_LEVEL_1_MS:
        return "level_0"
    if windspeed_ms <= WIND_LEVEL_2_MS:
        return "level_1"
    return "level_2"


def heat_alert_level(temperature_c):
    """< 25 °C -> level_0 | 25-35 °C -> level_1 | > 35 °C -> level_2"""
    if temperature_c < HEAT_LEVEL_1_C:
        return "level_0"
    if temperature_c <= HEAT_LEVEL_2_C:
        return "level_1"
    return "level_2"
