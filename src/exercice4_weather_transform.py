"""Exercice 4 — Transformation des données et détection d'alertes.

Traite le flux `weather_stream` en temps réel avec Spark Structured
Streaming et produit le topic `weather_transformed` contenant :

  * event_time          (timestamp)
  * temperature (°C) et windspeed (m/s) — transformés si nécessaire
  * wind_alert_level    : < 10 m/s -> level_0 | 10-20 -> level_1 | > 20 -> level_2
  * heat_alert_level    : < 25 °C  -> level_0 | 25-35  -> level_1 | > 35 -> level_2

Usage :
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        src/exercice4_weather_transform.py

    # ou, plus simplement :
    ./scripts/run_spark.sh src/exercice4_weather_transform.py
"""

import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (BOOTSTRAP_SERVERS, HEAT_LEVEL_1_C, HEAT_LEVEL_2_C,  # noqa: E402
                    TOPIC_RAW, TOPIC_TRANSFORMED, WIND_LEVEL_1_MS,
                    WIND_LEVEL_2_MS, ensure_topic)

# Schéma des messages produits par l'exercice 3.
WEATHER_SCHEMA = StructType([
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("event_time", StringType()),
    StructField("temperature", DoubleType()),
    StructField("temperature_unit", StringType()),
    StructField("windspeed", DoubleType()),
    StructField("windspeed_unit", StringType()),
    StructField("winddirection", DoubleType()),
    StructField("weathercode", IntegerType()),
    StructField("is_day", IntegerType()),
    StructField("ingested_at", StringType()),
])


def normalize_windspeed(speed_col, unit_col):
    """Ramène la vitesse du vent en m/s quelle que soit l'unité de l'API."""
    return (
        F.when(unit_col == "km/h", speed_col / 3.6)
         .when(unit_col == "mph", speed_col * 0.44704)
         .when(unit_col == "kn", speed_col * 0.514444)
         .otherwise(speed_col)  # déjà en m/s
    )


def normalize_temperature(temp_col, unit_col):
    """Ramène la température en °C (Open-Meteo peut renvoyer des °F)."""
    return F.when(unit_col == "°F", (temp_col - 32.0) * 5.0 / 9.0).otherwise(temp_col)


def wind_alert_level(windspeed_ms):
    return (
        F.when(windspeed_ms < F.lit(WIND_LEVEL_1_MS), F.lit("level_0"))
         .when(windspeed_ms <= F.lit(WIND_LEVEL_2_MS), F.lit("level_1"))
         .otherwise(F.lit("level_2"))
    )


def heat_alert_level(temperature_c):
    return (
        F.when(temperature_c < F.lit(HEAT_LEVEL_1_C), F.lit("level_0"))
         .when(temperature_c <= F.lit(HEAT_LEVEL_2_C), F.lit("level_1"))
         .otherwise(F.lit("level_2"))
    )


def transform(raw_df):
    """weather_stream (bytes Kafka) -> DataFrame enrichi et typé."""
    parsed = (
        raw_df
        .select(F.from_json(F.col("value").cast("string"), WEATHER_SCHEMA).alias("d"))
        .select("d.*")
        .where(F.col("temperature").isNotNull() & F.col("windspeed").isNotNull())
    )

    normalized = (
        parsed
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("ingested_at", F.to_timestamp("ingested_at"))
        .withColumn("temperature",
                    normalize_temperature(F.col("temperature"), F.col("temperature_unit")))
        .withColumn("windspeed",
                    normalize_windspeed(F.col("windspeed"), F.col("windspeed_unit")))
    )

    return (
        normalized
        .withColumn("temperature", F.round("temperature", 2))
        .withColumn("windspeed", F.round("windspeed", 2))
        .withColumn("wind_alert_level", wind_alert_level(F.col("windspeed")))
        .withColumn("heat_alert_level", heat_alert_level(F.col("temperature")))
        .select(
            "city", "country", "latitude", "longitude",
            "event_time",
            "temperature",
            F.lit("°C").alias("temperature_unit"),
            "windspeed",
            F.lit("m/s").alias("windspeed_unit"),
            "winddirection", "weathercode", "is_day",
            "wind_alert_level", "heat_alert_level",
            # conservé pour l'exercice 5 : Open-Meteo arrondit `event_time` au
            # quart d'heure, l'horodatage d'ingestion permet des fenêtres plus fines.
            "ingested_at",
        )
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--source-topic", default=TOPIC_RAW)
    parser.add_argument("--target-topic", default=TOPIC_TRANSFORMED)
    parser.add_argument("--starting-offsets", default="latest",
                        choices=["latest", "earliest"])
    parser.add_argument("--checkpoint", default="checkpoints/exercice4")
    parser.add_argument("--console", action="store_true",
                        help="afficher aussi le résultat dans la console")
    parser.add_argument("--timeout", type=int, default=0,
                        help="arrêter le job après N secondes (0 = sans limite)")
    args = parser.parse_args()

    ensure_topic(args.target_topic, bootstrap_servers=args.bootstrap_servers)

    spark = (SparkSession.builder
             .appName("exercice4-weather-transform")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap_servers)
           .option("subscribe", args.source_topic)
           .option("startingOffsets", args.starting_offsets)
           .load())

    transformed = transform(raw)

    to_kafka = transformed.select(
        F.col("city").cast("string").alias("key"),
        F.to_json(F.struct("*")).alias("value"),
    )

    kafka_query = (to_kafka.writeStream
                   .format("kafka")
                   .option("kafka.bootstrap.servers", args.bootstrap_servers)
                   .option("topic", args.target_topic)
                   .option("checkpointLocation", args.checkpoint)
                   .outputMode("append")
                   .start())

    queries = [kafka_query]
    if args.console:
        queries.append(transformed.writeStream
                       .format("console")
                       .option("truncate", "false")
                       .outputMode("append")
                       .start())

    print(f"[exercice4] {args.source_topic} -> {args.target_topic} (Ctrl+C pour arrêter)")
    try:
        if args.timeout:
            for query in queries:
                query.awaitTermination(args.timeout)
            for query in queries:
                query.stop()
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        for query in queries:
            query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
