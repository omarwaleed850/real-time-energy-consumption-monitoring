# Review notes: how the parts fit together

Checked by running the producer and replaying its real output through the Spark A
and Spark B logic (PySpark 3.5.3, local mode) and through the anomaly-detection
algorithm, plus a static read of the NiFi flow.

## What works

- **Producer -> Spark B (topic `energy-raw`): works.** Field names match exactly
  (`event_id`, `timestamp`, `device_id`, `device_type`, `metric_type`, `power_w`,
  `voltage_v`, `energy_wh`, `location`). All 245 test events from the sample CSV
  parsed; device windows, voltage stats and alerts compute correctly. Spark B also
  drops the planted `99999` Wh outlier (its `--max-energy-wh` filter).
- **Producer -> anomaly detection (`energy-raw`): works.** Replaying the z-score
  logic over the producer stream flagged the planted outlier rows as anomalies and
  nothing else. `anomalies.sql` matches the columns the job writes.
- **Producer -> Spark A: works at the schema level.** Spark A accepts both the
  producer shape and the NiFi shape, and its hourly aggregation ran correctly on
  real producer output (9 hourly windows from the sample data).
- **Infrastructure is consistent.** One `docker-compose.yml` covers everything;
  credentials (`energy` / `energy123`, db `energy_db`) and ports match what every
  part expects. Postgres tables across the three jobs don't conflict.

## What was broken, now fixed in `nifi/flow.json.gz` (minimal edit, same processors)

1. **Wrong topics.** The flow consumed `energy-input` and published valid rows to
   `energy-raw`. Now it consumes `energy-raw` and publishes valid rows to
   `energy-clean`, so Spark A receives data. Invalid rows still go to
   `energy-invalid`.
2. **Schema mismatch.** The flow used to validate a `site_id`/`device`/`type`/
   `energy_kwh`/`voltage` shape the producer never sends. The reader schema and the
   cleaning query now take the producer's fields and map them
   (`location` -> `site_id`, `metric_type` -> `type`, `energy_wh` / 1000 ->
   `energy_kwh`, `voltage_v` -> `voltage`, device types mapped to the canonical
   names, with `Washing Machine` added to the allowed device list).
3. **No outlier guard.** Validation now rejects events above 5 kWh per 10-minute
   reading (the same 5000 Wh ceiling Spark B uses), so the planted `99999` Wh
   outlier goes to `energy-invalid` instead of becoming a fake peak hour in
   Spark A.

Note: `spark-a-peak-renewable/README.md` still describes the old broken wiring in
its "Notes for the team" section; that note is stale after this fix.

## Missing pieces

- **Topic creation is manual** (documented in README step 2). Fine, but a small
  `create-topics.sh` would remove a setup step.
- **No dashboard/visualization part yet.** The SQL views are ready for one
  (`device_share`, `peak_hours_ranked`).
- `anomaly-detection/anomaly_detection.py` hardcodes `C:\hadoop` (Windows) and
  `localhost:9092`; fine on this PC, not portable. Its comment says to switch
  `TOPIC` to `energy-clean` once NiFi is fixed.
- `spark_out.txt` in `anomaly-detection/` is a captured Windows test run, kept as
  evidence. The PyCharm `.idea/` folder and sample `main.py` from the original
  archive were left out on purpose.

## Minor

- `spark-a-peak-renewable/schema.sql` uses `TIMESTAMP`; the other two schemas use
  `TIMESTAMPTZ`. Both work; aligning them would be tidier.
- The producer's `--dry-run` still sleeps `--interval` seconds between rows; pass
  `--interval 0` for a quick test.
