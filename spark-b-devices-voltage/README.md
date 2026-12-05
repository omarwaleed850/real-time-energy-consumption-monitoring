# Spark B: Devices + Voltage

## Setup
```bash
# 1) create tables
docker exec -i postgres psql -U energy -d energy_db < schema_spark_b.sql

# 2) run the job on the same Docker network (network name = <compose-folder>_energy-net)
docker run --rm -it --network real-time-energy-consumption-monitoring_energy-net -v "$PWD":/app -u root bitnamilegacy/spark:3.5.1 bash -c \
 "pip install psycopg2-binary && spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /app/spark_b_devices_voltage.py --broker kafka:29092 --topic energy-raw"

# 3) start the producer (from the host)
python producer.py --broker localhost:9092 --topic energy-raw --interval 2 --loop
```
Note: with `--loop` the producer replays the same timestamps, so the watermark drops the repeated
rows. For demos with looping add `--time-source kafka`.

## Useful queries
```sql
SELECT * FROM device_share ORDER BY window_start, device_id;
SELECT * FROM voltage_stats ORDER BY window_start;
SELECT * FROM voltage_alerts ORDER BY event_time DESC;
```
Test alerts by narrowing the range: `--v-min 225 --v-max 235`
(the producer generates 220-240 V, so with the default 207-253 V range there will be no alerts).
