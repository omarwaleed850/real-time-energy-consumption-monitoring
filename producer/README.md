# Real-Time Energy Data Producer (Task 3)

## Goal
Read energy measurements from a CSV dataset, simulate individual electrical devices
and solar generation, then publish JSON events to the Kafka topic `energy-raw`.

## Project files
- `producer.py` — converts each CSV row into device-level events and publishes them.
- `data/household_power_consumption.csv`: household electric power consumption, 10,080 rows of
  one-minute readings (7 days, 2010-11-19 21:03 to 2010-11-26 21:02). This is the dataset the
  pipeline runs on.
- `data/energy_uncleaned.csv`: small 49-row sample with deliberate data-quality issues (missing
  cells, `unknown` / `N/A` text, a duplicate row, a `not-a-date` timestamp, a 99999 Wh outlier,
  negative values, padded whitespace). Kept as the dirty input for the cleaning demo.
- `requirements.txt` — Python dependency.

## Event format
Each Kafka message is one JSON event. Example:

```json
{
  "event_id": "unique-id",
  "timestamp": "2026-11-01T12:00:00+00:00",
  "device_id": "fridge-01",
  "device_type": "refrigerator",
  "metric_type": "consumption",
  "power_w": 850.4,
  "voltage_v": 230.1,
  "current_a": 3.696,
  "energy_wh": 141.733,
  "outdoor_temp_c": 24.5,
  "location": "home-01",
  "source": "household_power_dataset",
  "row_number": 1
}
```

Solar messages use `metric_type: "generation"` and `device_type: "solar_panel"`.
This distinction lets downstream Spark jobs separate consumption from renewable generation.

## 1. Requirements
- Python 3.9+
- A running Kafka broker reachable at `localhost:9092`
- Kafka topic named `energy-raw`

The Kafka broker and topic are expected to be provided by the infrastructure task.
Create the topic if it does not already exist, using your Kafka environment's topic tool.

## Run it as a Docker service (optional)

The team `docker-compose.yml` already runs this producer, so you do not need a Python
environment for the demo:

```bash
docker compose up -d          # from the repo root; starts the producer with the stack
docker compose logs -f producer
docker compose stop producer  # stop only the producer
```

That service uses `Dockerfile` + `docker-entrypoint.sh` in this folder. The entrypoint waits
for Kafka and for the `energy-raw` topic (bounded retries) before it starts sending, and the
dataset is mounted at `/app/data`. The rest of this README is the plain-Python route, which
still works unchanged and is what you use when running the producer outside Docker.

## 2. Install Python dependency
From this folder:

```bash
python -m venv .venv
```

Windows:
```bash
.venv\Scripts\activate
```

macOS/Linux:
```bash
source .venv/bin/activate
```

Then:
```bash
pip install -r requirements.txt
```

## 3. Test the data transformation without Kafka
```bash
python producer.py --dry-run
```
This prints the JSON events that would be sent.

## 4. Send events to Kafka
```bash
python producer.py --csv data/household_power_consumption.csv --broker localhost:9092 --topic energy-raw --interval 0.02
```
- `--csv`: which dataset to stream. The default is `data/energy_uncleaned.csv` (the 49-row dirty
  sample); pass the household file to run on the full dataset.
- `--interval 0.02`: wait 0.02 seconds after each source row, so the whole 10,080-row dataset
  streams in about 3.5 minutes. Use `--interval 1` for a slower live-feed look (about 2.8 hours),
  or `--interval 0` to push it all in seconds.
- `--loop`: replay the CSV continuously after the last row.
- Stop with `Ctrl+C`.
- Each CSV row becomes five Kafka events, so one full pass of the household dataset is 50,400 events (10,080 rows x 5).

To stream the dirty sample instead:
```bash
python producer.py --csv data/energy_uncleaned.csv --broker localhost:9092 --topic energy-raw --interval 2 --loop
```

## 5. Verify messages
With Kafka's console consumer (command depends on your Kafka installation), read from
the topic `energy-raw`, for example:

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic energy-raw --from-beginning
```

On Windows, the script may be named `kafka-console-consumer.bat`.

## 6. Dataset format
`data/household_power_consumption.csv` has one reading per minute with these columns:
- `Date` (dd/mm/yyyy) and `Time` (hh:mm:ss): combined into the event `timestamp` (treated as UTC)
- `Global_active_power` (kW): converted to energy per minute, Wh = kW x 1000 / 60
- `Voltage` (V): `voltage_v`
- `Global_intensity` (A): split across devices in proportion to their energy
- `Sub_metering_1/2/3` (Wh per minute): device readings, mapped as below

| Source | Device in the pipeline | device_type |
|---|---|---|
| Sub_metering_1 (kitchen) | fridge-01 | refrigerator |
| Sub_metering_2 (laundry) | washing-machine-01 | washing_machine |
| Sub_metering_3 (water heater and AC) | ac-01 | air_conditioner |
| Active energy not covered by the three sub-meters | lights-01 | lighting |

The device names are the project's existing ones (the NiFi flow only accepts these device types),
so the mapping is an approximation: the kitchen circuit stands in for the refrigerator and the
unmetered remainder stands in for lighting. The four consumption events add up to the household's
total active energy for that minute. Rows with missing values (`?`) are skipped.

The dataset has no solar column, so the producer simulates solar output with an approximate
daylight curve (12 m2 panel, 19% efficiency).

`data/energy_uncleaned.csv` is generated sample data with deliberate quality issues. It keeps its
own format (10-minute readings, 5 events per row, 245 events per pass) and is used for the NiFi
cleaning demo.

## Notes for integration
- Topic: `energy-raw`
- Message value: UTF-8 JSON
- Message key: `device_id`
- Consumption and solar production are distinguished by `metric_type`.
- `power_w`, `voltage_v`, `current_a`, and `energy_wh` are numeric fields.
- The producer sends four consumption events and one solar-generation event per CSV row.


## Raw / uncleaned dataset notes
The default file `data/energy_uncleaned.csv` is intentionally **not cleaned**.
It includes representative data-quality issues for the project pipeline to detect
and handle downstream:
- Missing values (empty cells).
- Invalid text in numeric columns (`unknown`, `N/A`).
- One exact duplicate row.
- A malformed timestamp (`not-a-date`).
- Physically implausible values (negative irradiance and negative lighting energy).
- An extreme appliance-energy outlier (`99999`).
- Inconsistent whitespace in a numeric value.

These issues are deliberate, not accidental omissions in the project. Keep this raw
file unchanged as the input layer; perform cleaning/validation in a separate downstream
stage so the team can compare raw and cleaned data. The producer currently applies
basic fallback behavior for missing or non-numeric values and does not deduplicate
records; therefore, some raw quality issues are preserved or represented through
fallback values in the emitted events.
