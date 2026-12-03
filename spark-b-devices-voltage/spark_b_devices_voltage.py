#!/usr/bin/env python3
"""
Spark B: Devices + Voltage  (Structured Streaming)

Reads JSON events from Kafka, then:
  1. Device breakdown : energy / power per device per time window  -> device_consumption
  2. Voltage stats    : avg/min/max voltage + violation count      -> voltage_stats
  3. Voltage alerts   : every reading outside the normal range     -> voltage_alerts
Results are written to PostgreSQL with foreachBatch (idempotent upserts).
"""
import argparse
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("device_id", StringType()),
    StructField("device_type", StringType()),
    StructField("metric_type", StringType()),
    StructField("power_w", DoubleType()),
    StructField("voltage_v", DoubleType()),
    StructField("current_a", DoubleType()),
    StructField("energy_wh", DoubleType()),
    StructField("location", StringType()),
    StructField("row_number", IntegerType()),
])


def get_args():
    p = argparse.ArgumentParser()
    p.add_argument("--broker", default="kafka:29092")
    p.add_argument("--topic", default="energy-raw")
    p.add_argument("--starting-offsets", default="earliest")
    p.add_argument("--window", default="1 hour", help="Aggregation window, e.g. '10 minutes'")
    p.add_argument("--watermark", default="2 hours")
    p.add_argument("--time-source", choices=["event", "kafka"], default="event",
                   help="event = use event timestamp; kafka = use ingestion time (useful with producer --loop)")
    p.add_argument("--v-min", type=float, default=207.0, help="Lowest normal voltage (230V -10%%)")
    p.add_argument("--v-max", type=float, default=253.0, help="Highest normal voltage (230V +10%%)")
    p.add_argument("--max-energy-wh", type=float, default=5000.0,
                   help="Readings above this are treated as outliers and excluded from device totals")
    p.add_argument("--pg-host", default="postgres")
    p.add_argument("--pg-port", type=int, default=5432)
    p.add_argument("--pg-db", default="energy_db")
    p.add_argument("--pg-user", default="energy")
    p.add_argument("--pg-password", default="energy123")
    p.add_argument("--checkpoint", default="/tmp/checkpoints/spark_b")
    return p.parse_args()


def make_writer(args, sql, columns):
    """Return a foreachBatch function that upserts the batch into PostgreSQL."""
    def write(batch_df, batch_id):
        rows = [tuple(r[c] for c in columns) for r in batch_df.select(*columns).collect()]
        if not rows:
            return
        conn = psycopg2.connect(host=args.pg_host, port=args.pg_port, dbname=args.pg_db,
                                user=args.pg_user, password=args.pg_password)
        try:
            with conn, conn.cursor() as cur:
                execute_values(cur, sql, rows)
        finally:
            conn.close()
        print(f"[batch {batch_id}] wrote {len(rows)} rows")
    return write


def main():
    args = get_args()
    spark = (SparkSession.builder.appName("SparkB-Devices-Voltage")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.broker)
           .option("subscribe", args.topic)
           .option("startingOffsets", args.starting_offsets)
           .option("failOnDataLoss", "false")
           .load())

    parsed = (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"),
                         F.col("timestamp").alias("kafka_ts"))
              .select("e.*", "kafka_ts")
              .where(F.col("event_id").isNotNull()))   # drop unparsable messages

    ev = parsed.withColumn(
        "event_time",
        F.col("kafka_ts") if args.time_source == "kafka" else F.col("timestamp").cast("timestamp"),
    ).where(F.col("event_time").isNotNull()).withWatermark("event_time", args.watermark)

    # ---------- 1) Device consumption ----------
    consumption = ev.where(
        (F.col("metric_type") == "consumption")
        & F.col("energy_wh").isNotNull()
        & (F.col("energy_wh") >= 0)
        & (F.col("energy_wh") <= args.max_energy_wh)      # drop outliers like 99999
    )
    device_agg = (consumption
                  .groupBy(F.window("event_time", args.window), "device_id", "device_type")
                  .agg(F.sum("energy_wh").alias("total_energy_wh"),
                       F.avg("power_w").alias("avg_power_w"),
                       F.max("power_w").alias("max_power_w"),
                       F.count("*").cast("int").alias("event_count"))
                  .select(F.col("window.start").alias("window_start"),
                          F.col("window.end").alias("window_end"),
                          "device_id", "device_type", "total_energy_wh",
                          "avg_power_w", "max_power_w", "event_count"))

    # ---------- 2) Voltage classification ----------
    status = (F.when(F.col("voltage_v").isNull() | (F.col("voltage_v") <= 0), "INVALID")
              .when(F.col("voltage_v") < args.v_min, "LOW")
              .when(F.col("voltage_v") > args.v_max, "HIGH"))
    volt = ev.withColumn("status", status)

    voltage_agg = (volt.where(F.col("voltage_v") > 0)
                   .groupBy(F.window("event_time", args.window), "device_id")
                   .agg(F.avg("voltage_v").alias("avg_voltage_v"),
                        F.min("voltage_v").alias("min_voltage_v"),
                        F.max("voltage_v").alias("max_voltage_v"),
                        F.count("*").cast("int").alias("readings"),
                        F.sum(F.when(F.col("status").isNotNull(), 1).otherwise(0)).cast("int").alias("violations"))
                   .select(F.col("window.start").alias("window_start"),
                           F.col("window.end").alias("window_end"),
                           "device_id", "avg_voltage_v", "min_voltage_v",
                           "max_voltage_v", "readings", "violations"))

    alerts = (volt.where(F.col("status").isNotNull())
              .select("event_id", F.col("event_time"), "device_id", "device_type", "voltage_v", "status",
                      F.lit(args.v_min).alias("min_allowed"), F.lit(args.v_max).alias("max_allowed"),
                      "row_number"))

    # ---------- Sinks ----------
    q1 = (device_agg.writeStream.outputMode("update")
          .foreachBatch(make_writer(args, """
              INSERT INTO device_consumption (window_start, window_end, device_id, device_type,
                  total_energy_wh, avg_power_w, max_power_w, event_count) VALUES %s
              ON CONFLICT (window_start, device_id) DO UPDATE SET
                  total_energy_wh = EXCLUDED.total_energy_wh, avg_power_w = EXCLUDED.avg_power_w,
                  max_power_w = EXCLUDED.max_power_w, event_count = EXCLUDED.event_count, updated_at = now()
              """, ["window_start", "window_end", "device_id", "device_type",
                    "total_energy_wh", "avg_power_w", "max_power_w", "event_count"]))
          .option("checkpointLocation", f"{args.checkpoint}/devices").start())

    q2 = (voltage_agg.writeStream.outputMode("update")
          .foreachBatch(make_writer(args, """
              INSERT INTO voltage_stats (window_start, window_end, device_id, avg_voltage_v,
                  min_voltage_v, max_voltage_v, readings, violations) VALUES %s
              ON CONFLICT (window_start, device_id) DO UPDATE SET
                  avg_voltage_v = EXCLUDED.avg_voltage_v, min_voltage_v = EXCLUDED.min_voltage_v,
                  max_voltage_v = EXCLUDED.max_voltage_v, readings = EXCLUDED.readings,
                  violations = EXCLUDED.violations, updated_at = now()
              """, ["window_start", "window_end", "device_id", "avg_voltage_v",
                    "min_voltage_v", "max_voltage_v", "readings", "violations"]))
          .option("checkpointLocation", f"{args.checkpoint}/voltage_stats").start())

    q3 = (alerts.writeStream.outputMode("append")
          .foreachBatch(make_writer(args, """
              INSERT INTO voltage_alerts (event_id, event_time, device_id, device_type, voltage_v,
                  status, min_allowed, max_allowed, row_number) VALUES %s
              ON CONFLICT (event_id) DO NOTHING
              """, ["event_id", "event_time", "device_id", "device_type", "voltage_v",
                    "status", "min_allowed", "max_allowed", "row_number"]))
          .option("checkpointLocation", f"{args.checkpoint}/voltage_alerts").start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
