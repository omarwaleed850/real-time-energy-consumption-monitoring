# Real-Time Energy Data Producer (Task 3)

## Goal
Read energy measurements from a CSV dataset, simulate individual electrical devices
and solar generation, then publish JSON events to the Kafka topic `energy-raw`.

## Project files
- `producer.py` — converts each CSV row into device-level events and publishes them.
- `data/energydata_complete.csv`: the full UCI Appliances Energy Prediction dataset (19,735 rows of
  10-minute readings, 2016-01-11 to 2016-05-27). This is the dataset the pipeline runs on.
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
  "source": "uci_or_demo_dataset",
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
python producer.py --csv data/energydata_complete.csv --broker localhost:9092 --topic energy-raw --interval 0.2
```
- `--csv`: which dataset to stream. The default is `data/energy_uncleaned.csv` (the 49-row dirty
  sample); pass the UCI file to run on the full dataset.
- `--interval 0.2`: wait 0.2 seconds after each source row, so the whole 19,735-row dataset
  streams in about an hour like a live feed. Use `--interval 0` to push it all in seconds.
- `--loop`: replay the CSV continuously after the last row.
- Stop with `Ctrl+C`.
- Each CSV row becomes five Kafka events, so one full pass of the UCI dataset is 98,675 events.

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
`data/energydata_complete.csv` is the UCI **Appliances Energy Prediction** dataset
(19,735 rows, 10-minute intervals, from 2016-01-11 to 2016-05-27), downloaded from
https://archive.ics.uci.edu/dataset/374/appliances+energy+prediction
The code reads these columns:
- `date` — timestamp
- `Appliances` — appliance energy in Wh per 10-minute interval
- `lights` — lighting energy in Wh per 10-minute interval
- `T_out` — outdoor temperature (optional)

Run it with `--csv data/energydata_complete.csv` (see step 4).

The UCI dataset does not contain solar generation readings. The producer therefore simulates
solar output using an approximate daylight curve when `solar_irradiance_wm2` is absent.
The small `data/energy_uncleaned.csv` file is generated sample data with deliberate quality
issues, not an original UCI download.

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
