import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]
import psycopg2
from psycopg2.extras import execute_values

PG = dict(host="localhost", port=5432, dbname="energy_db",
          user="energy", password="energy123")
from collections import defaultdict, deque
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

TOPIC = os.getenv("TOPIC", "energy-raw")     # غيّره لـ energy-clean لما NiFi يجهز
KAFKA = "localhost:9092"
JDBC_URL = "jdbc:postgresql://localhost:5432/energy_db"
JDBC_PROPS = {"user": "energy", "password": "energy123",
              "driver": "org.postgresql.Driver"}

WINDOW = 20        # عدد القراءات السابقة لكل جهاز
MIN_HISTORY = 5    # أقل عدد قراءات قبل ما نبدأ نحكم
Z_THRESHOLD = 3.0  # فوق كده = anomaly

spark = (SparkSession.builder.appName("AnomalyDetection")
         .config("spark.jars.packages",
                 "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
                 "org.postgresql:postgresql:42.7.3")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("timestamp", StringType()),
    StructField("device_id", StringType()),
    StructField("device_type", StringType()),
    StructField("metric_type", StringType()),
    StructField("power_w", DoubleType()),
    StructField("voltage_v", DoubleType()),
    StructField("energy_wh", DoubleType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .load())

events = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
          .select("e.*")
          .filter(F.col("metric_type") == "consumption")
          .withColumn("ts", F.to_timestamp("timestamp"))
          .dropna(subset=["ts", "device_id", "power_w"]))

history = defaultdict(lambda: deque(maxlen=WINDOW))

def save_anomalies(found):
    sql = ("INSERT INTO anomalies (event_time, device_id, power_w, baseline_mean, "
           "baseline_std, z_score, severity) VALUES %s")
    values = [(a["event_time"], a["device_id"], a["power_w"], a["baseline_mean"],
               a["baseline_std"], a["z_score"], a["severity"]) for a in found]
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            execute_values(cur, sql, values)
    finally:
        conn.close()

def process_batch(df, batch_id):
    rows = df.select("ts", "device_id", "power_w").orderBy("ts").collect()
    found = []
    for r in rows:
        h = history[r.device_id]
        z = 0.0
        if len(h) >= MIN_HISTORY:
            mean = sum(h) / len(h)
            std = (sum((x - mean) ** 2 for x in h) / len(h)) ** 0.5
            std_eff = max(std, 0.1 * abs(mean), 1.0)   # حد أدنى للـ std
            z = (r.power_w - mean) / std_eff
            if z > Z_THRESHOLD:
                found.append({
                    "event_time": r.ts,
                    "device_id": r.device_id,
                    "power_w": float(r.power_w),
                    "baseline_mean": float(mean),
                    "baseline_std": float(std_eff),
                    "z_score": float(z),
                    "severity": "high" if z > 5 else "medium",
                })
        if z <= 10:                      # بس القيم المتطرفة جدًا تتستبعد من الـ baseline
            h.append(r.power_w)
    print(f"batch {batch_id}: {len(rows)} readings, {len(found)} anomalies", flush=True)
    if found:
        save_anomalies(found)

query = (events.writeStream
         .foreachBatch(process_batch)
         .trigger(processingTime="10 seconds")
         .start())

print("Streaming started, waiting for data... (Ctrl+C to stop)", flush=True)
query.awaitTermination()