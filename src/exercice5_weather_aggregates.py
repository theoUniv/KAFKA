"""Exercice 5 — Agrégats en temps réel avec Spark.

Calcule des agrégats sur des fenêtres glissantes du flux
`weather_transformed` :

  * nombre d'alertes level_1 / level_2 par type d'alerte (vent, chaleur)
  * moyenne, min et max de la température
  * nombre total d'alertes par ville et par pays

Usage :
    ./scripts/run_spark.sh src/exercice5_weather_aggregates.py
    ./scripts/run_spark.sh src/exercice5_weather_aggregates.py \
        --window "5 minutes" --slide "1 minute" --sink kafka
"""

import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (BOOTSTRAP_SERVERS, TOPIC_AGGREGATES,  # noqa: E402
                    TOPIC_TRANSFORMED, ensure_topic)

# Schéma produit par l'exercice 4.
TRANSFORMED_SCHEMA = StructType([
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("event_time", TimestampType()),
    StructField("temperature", DoubleType()),
    StructField("temperature_unit", StringType()),
    StructField("windspeed", DoubleType()),
    StructField("windspeed_unit", StringType()),
    StructField("winddirection", DoubleType()),
    StructField("weathercode", IntegerType()),
    StructField("is_day", IntegerType()),
    StructField("wind_alert_level", StringType()),
    StructField("heat_alert_level", StringType()),
    StructField("ingested_at", TimestampType()),
])


def count_level(column, level):
    """Compte les lignes dont `column` vaut `level` dans le groupe courant."""
    return F.sum(F.when(F.col(column) == level, 1).otherwise(0))


def aggregate(df, time_column, window, slide, watermark):
    """Agrégats par fenêtre glissante et par (pays, ville)."""
    windowed = (
        df.withWatermark(time_column, watermark)
          .groupBy(
              F.window(F.col(time_column), window, slide).alias("window"),
              F.col("country"),
              F.col("city"),
          )
    )

    aggregated = windowed.agg(
        F.count("*").alias("measurements"),

        # Nombre d'alertes level_1 / level_2 par type d'alerte
        count_level("wind_alert_level", "level_1").alias("wind_alerts_level_1"),
        count_level("wind_alert_level", "level_2").alias("wind_alerts_level_2"),
        count_level("heat_alert_level", "level_1").alias("heat_alerts_level_1"),
        count_level("heat_alert_level", "level_2").alias("heat_alerts_level_2"),

        # Statistiques de température
        F.round(F.avg("temperature"), 2).alias("temp_avg"),
        F.round(F.min("temperature"), 2).alias("temp_min"),
        F.round(F.max("temperature"), 2).alias("temp_max"),

        # Statistiques de vent (m/s)
        F.round(F.avg("windspeed"), 2).alias("wind_avg"),
        F.round(F.min("windspeed"), 2).alias("wind_min"),
        F.round(F.max("windspeed"), 2).alias("wind_max"),
    )

    return (
        aggregated
        # Nombre total d'alertes (level_1 + level_2, vent + chaleur) par ville/pays
        .withColumn(
            "total_alerts",
            F.col("wind_alerts_level_1") + F.col("wind_alerts_level_2")
            + F.col("heat_alerts_level_1") + F.col("heat_alerts_level_2"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "country", "city", "measurements",
            "wind_alerts_level_1", "wind_alerts_level_2",
            "heat_alerts_level_1", "heat_alerts_level_2",
            "total_alerts",
            "temp_avg", "temp_min", "temp_max",
            "wind_avg", "wind_min", "wind_max",
        )
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--source-topic", default=TOPIC_TRANSFORMED)
    parser.add_argument("--target-topic", default=TOPIC_AGGREGATES)
    parser.add_argument("--window", default="5 minutes",
                        help="taille de la fenêtre glissante (ex. '1 minute')")
    parser.add_argument("--slide", default="1 minute",
                        help="pas de glissement de la fenêtre")
    parser.add_argument("--watermark", default="10 minutes")
    parser.add_argument("--time-column", default="event_time",
                        choices=["event_time", "ingested_at"],
                        help="Open-Meteo arrondit event_time au quart d'heure ; "
                             "ingested_at donne des fenêtres plus fines en démo")
    parser.add_argument("--sink", default="console", choices=["console", "kafka", "both"])
    parser.add_argument("--starting-offsets", default="earliest",
                        choices=["latest", "earliest"])
    parser.add_argument("--checkpoint", default="checkpoints/exercice5")
    parser.add_argument("--timeout", type=int, default=0,
                        help="arrêter le job après N secondes (0 = sans limite)")
    args = parser.parse_args()

    if args.sink in ("kafka", "both"):
        ensure_topic(args.target_topic, bootstrap_servers=args.bootstrap_servers)

    spark = (SparkSession.builder
             .appName("exercice5-weather-aggregates")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap_servers)
           .option("subscribe", args.source_topic)
           .option("startingOffsets", args.starting_offsets)
           .load())

    parsed = (raw
              .select(F.from_json(F.col("value").cast("string"),
                                  TRANSFORMED_SCHEMA).alias("d"))
              .select("d.*")
              .where(F.col(args.time_column).isNotNull()))

    aggregates = aggregate(parsed, args.time_column, args.window,
                           args.slide, args.watermark)

    queries = []
    if args.sink in ("console", "both"):
        queries.append(aggregates.writeStream
                       .format("console")
                       .option("truncate", "false")
                       .outputMode("update")
                       .start())
    if args.sink in ("kafka", "both"):
        queries.append(
            aggregates
            .select(F.concat_ws("|", F.col("country"), F.col("city")).alias("key"),
                    F.to_json(F.struct("*")).alias("value"))
            .writeStream
            .format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("topic", args.target_topic)
            .option("checkpointLocation", args.checkpoint)
            .outputMode("update")
            .start()
        )

    print(f"[exercice5] fenêtre {args.window} / pas {args.slide} sur "
          f"'{args.source_topic}' (colonne temporelle : {args.time_column})")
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
