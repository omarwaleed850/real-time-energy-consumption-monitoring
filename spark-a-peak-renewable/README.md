# Spark A (member 4): Peak usage + Renewable vs consumption

Reads `energy-clean` from Kafka, aggregates by 1-hour windows, writes to PostgreSQL.

## Files
- `spark_a.py` the Spark Structured Streaming job
- `schema.sql` the two tables + one view
- `requirements.txt` Python packages

## Run
1. Infrastructure is up (`docker compose up -d`), topics created, NiFi flow running, producer sending.
2. Create the tables once:
   ```
   docker exec -i postgres psql -U energy -d energy_db < schema.sql
   ```
3. Install packages (needs Java 8/11/17 for Spark):
   ```
   pip install -r requirements.txt
   ```
4. Start the job (Kafka from your machine = `localhost:9092`):
   ```
   python spark_a.py --from-beginning
   ```
   The first run downloads the Spark-Kafka connector (needs internet, once).
5. Check results:
   ```
   docker exec -it postgres psql -U energy -d energy_db -c "SELECT * FROM peak_hours_ranked ORDER BY peak_rank LIMIT 5;"
   docker exec -it postgres psql -U energy -d energy_db -c "SELECT * FROM renewable_vs_consumption ORDER BY window_start;"
   ```

## Tables
- `peak_usage(site_id, window_start, window_end, consumption_kwh)`; view `peak_hours_ranked` adds `peak_rank` (1 = busiest hour).
- `renewable_vs_consumption(site_id, window_start, window_end, consumption_kwh, renewable_kwh, renewable_pct, net_grid_kwh)`.

## Input it accepts
Both event shapes in the team repo: the producer's (`device_type`, `metric_type`, `energy_wh`, `location`) and the NiFi flow's (`device`, `type`, `energy_kwh`, `site_id`). `metric` must be `consumption` or `generation`. Rows with a bad timestamp, other metric or negative energy are dropped.

## Notes for the team
- The NiFi flow in `nifi/flow.json.gz` currently reads `energy-input` and publishes valid rows to `energy-raw`, not `energy-clean`. It needs to read `energy-raw` and write `energy-clean` for this job to receive data.
- The raw CSV has an outlier (`appliances_wh = 99999`). If NiFi does not remove it, it shows up as a fake peak hour.
