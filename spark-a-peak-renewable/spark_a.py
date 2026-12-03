"""
Spark A (member 4): peak usage hours + renewable vs consumption.

Pipeline:  Kafka (energy-clean) -> Spark Structured Streaming -> PostgreSQL

1. Read JSON events from the topic `energy-clean`.
2. Normalize them to one shape (the producer and the NiFi flow use different field names).
3. Group events into 1-hour event-time windows (window aggregation).
4. Each micro-batch, upsert the window totals into two PostgreSQL tables:
   - peak_usage                (total consumption per hour)
   - renewable_vs_consumption  (renewable output vs consumption per hour)

Run (from your machine, Kafka is on localhost:9092, PostgreSQL on localhost:5432):
    python spark_a.py
"""
import argparse

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

# Fields from both possible shapes of the cleaned event:
#   producer shape: device_type, metric_type, energy_wh, location
#   NiFi shape:     device, type, energy_kwh, site_id
EVENT_SCHEMA = StructType([
    StructField("timestamp", StringType()),
    StructField("metric_type", StringType()),
    StructField("type", StringType()),
    StructField("energy_wh", DoubleType()),
    StructField("energy_kwh", DoubleType()),
    StructField("location", StringType()),
    StructField("site_id", StringType()),
])


def parse_events(raw):
    """Turn raw JSON strings into clean (site_id, event_time, metric, energy_kwh) rows."""
    events = raw.select(F.from_json("value", EVENT_SCHEMA).alias("e")).select("e.*")
    return (
        events.select(
            F.coalesce("site_id", "location", F.lit("unknown")).alias("site_id"),
            F.to_timestamp(F.trim("timestamp")).alias("event_time"),
            F.lower(F.trim(F.coalesce("metric_type", "type"))).alias("metric"),
            F.coalesce(F.col("energy_kwh"), F.col("energy_wh") / 1000.0).alias("energy_kwh"),
        )
        .filter(F.col("event_time").isNotNull())
        .filter(F.col("metric").isin("consumption", "generation"))
        .filter(F.col("energy_kwh") >= 0)
    )


def hourly_totals(events, window_size="1 hour", watermark="1 day"):
    """Window aggregation: consumption and renewable generation per site per hour."""
    return (
        events.withWatermark("event_time", watermark)
        .groupBy("site_id", F.window("event_time", window_size))
        .agg(
            F.sum(F.when(F.col("metric") == "consumption", F.col("energy_kwh")).otherwise(0.0))
            .alias("consumption_kwh"),
            F.sum(F.when(F.col("metric") == "generation", F.col("energy_kwh")).otherwise(0.0))
            .alias("renewable_kwh"),
        )
        .select(
            "site_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "consumption_kwh",
            "renewable_kwh",
        )
    )


UPSERT_PEAK = """
    INSERT INTO peak_usage (site_id, window_start, window_end, consumption_kwh)
    VALUES %s
    ON CONFLICT (site_id, window_start) DO UPDATE SET
        window_end = EXCLUDED.window_end,
        consumption_kwh = EXCLUDED.consumption_kwh
"""

UPSERT_RENEWABLE = """
    INSERT INTO renewable_vs_consumption
        (site_id, window_start, window_end, consumption_kwh, renewable_kwh, renewable_pct, net_grid_kwh)
    VALUES %s
    ON CONFLICT (site_id, window_start) DO UPDATE SET
        window_end = EXCLUDED.window_end,
        consumption_kwh = EXCLUDED.consumption_kwh,
        renewable_kwh = EXCLUDED.renewable_kwh,
        renewable_pct = EXCLUDED.renewable_pct,
        net_grid_kwh = EXCLUDED.net_grid_kwh
"""


def make_writer(db):
    """Return the function Spark calls for every micro-batch."""

    def write_batch(batch_df, batch_id):
        rows = batch_df.collect()  # a batch only holds the changed windows, so it is small
        if not rows:
            return
        peak = [(r.site_id, r.window_start, r.window_end, r.consumption_kwh) for r in rows]
        renewable = [
            (
                r.site_id, r.window_start, r.window_end, r.consumption_kwh, r.renewable_kwh,
                round(r.renewable_kwh / r.consumption_kwh * 100, 2) if r.consumption_kwh else None,
                r.consumption_kwh - r.renewable_kwh,
            )
            for r in rows
        ]
        with psycopg2.connect(**db) as conn, conn.cursor() as cur:
            execute_values(cur, UPSERT_PEAK, peak)
            execute_values(cur, UPSERT_RENEWABLE, renewable)
        print(f"batch {batch_id}: wrote {len(rows)} hourly windows")

    return write_batch


def main():
    p = argparse.ArgumentParser(description="Spark A: peak usage + renewable vs consumption")
    p.add_argument("--kafka", default="localhost:9092")
    p.add_argument("--topic", default="energy-clean")
    p.add_argument("--db-host", default="localhost")
    p.add_argument("--db-port", type=int, default=5432)
    p.add_argument("--db-name", default="energy_db")
    p.add_argument("--db-user", default="energy")
    p.add_argument("--db-password", default="energy123")
    p.add_argument("--checkpoint", default="./checkpoint_spark_a")
    p.add_argument("--from-beginning", action="store_true", help="read the topic from the start")
    p.add_argument("--json-dir", help="testing only: read JSON lines from a folder instead of Kafka")
    args = p.parse_args()

    db = dict(host=args.db_host, port=args.db_port, dbname=args.db_name,
              user=args.db_user, password=args.db_password)

    builder = SparkSession.builder.appName("SparkA-Peak-Renewable").master("local[2]")
    builder = builder.config("spark.sql.shuffle.partitions", "4")
    if not args.json_dir:
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if args.json_dir:
        raw = spark.readStream.schema("value STRING").text(args.json_dir)
    else:
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.kafka)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest" if args.from_beginning else "latest")
            .load()
            .select(F.col("value").cast("string").alias("value"))
        )

    totals = hourly_totals(parse_events(raw))
    query = (
        totals.writeStream.outputMode("update")
        .foreachBatch(make_writer(db))
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime="10 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
