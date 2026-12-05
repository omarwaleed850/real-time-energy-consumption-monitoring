# Real-time Energy Consumption Monitoring

A real-time big data pipeline that monitors and analyzes energy usage data from homes, buildings, or factories. The system collects data such as energy usage, voltage levels, device-level consumption, and renewable energy output, then identifies peak usage hours, breaks down consumption by device, and detects sudden increases in energy use.

## Architecture

```
Data Source -> Kafka (energy-raw) -> NiFi (ETL) -> Kafka (energy-clean) -> Spark Streaming -> PostgreSQL
```

| Component | Role |
|-----------|------|
| Kafka | Message broker; receives raw data and transformed data via topics |
| NiFi | Consumes raw data from Kafka and performs ETL |
| Spark Streaming | Real-time analytics and processing |
| PostgreSQL | Stores processed results |

## Repository layout

| Folder | Part |
|--------|------|
| `docker-compose.yml` | Infrastructure: Zookeeper, Kafka, PostgreSQL, NiFi, and the producer service |
| `nifi/` | NiFi flow definition (`flow.json`) |
| `producer/` | Data producer: CSV -> JSON events -> Kafka `energy-raw` (also runs as the `producer` service) |
| `spark-a-peak-renewable/` | Spark A: peak usage hours + renewable vs consumption |
| `spark-b-devices-voltage/` | Spark B: per-device consumption + voltage stats and alerts |
| `anomaly-detection/` | Anomaly detection: z-score spikes per device |

See `REVIEW_NOTES.md` for how the parts fit together and known gaps.

## Analytics

- **Peak usage hours**: window aggregation to find when consumption is highest
- **Renewable vs. consumption**: comparing renewable energy output with usage
- **Device breakdown**: energy usage per device (AC, refrigerator, lights, TV, computers)
- **Voltage monitoring**: detecting readings outside the normal range
- **Anomaly detection**: spotting sudden increases in energy use

## Dataset

`producer/data/household_power_consumption.csv` is the household electric power consumption data:
10,080 one-minute readings (2010-11-19 21:03 to 2010-11-26 21:02). Each row becomes five Kafka
events (four device consumption events and one simulated solar event), so one full pass is
50,400 events.

`producer/data/energy_uncleaned.csv` is a 49-row sample with deliberate data-quality issues
(missing cells, `unknown` / `N/A` text, a duplicate row, a bad timestamp, a 99999 Wh outlier),
used to demonstrate the cleaning stage.

## Prerequisites

- Docker Desktop (with WSL 2 on Windows)
- Python 3.x
- Java 8/11/17 (for the Spark jobs)
- Git

## Getting Started

### 1. Start the stack

```bash
docker compose up -d
docker ps
```

You should see 5 running containers: `zookeeper`, `kafka`, `postgres`, `nifi`, `producer`.

This one command starts everything, including the producer that streams
`producer/data/household_power_consumption.csv` into `energy-raw`. The producer container
waits for Kafka and for the `energy-raw` topic before it sends anything (up to about two
minutes each), so do step 2 next and it will start on its own. See
[Producer as a service](#producer-as-a-service-docker) for what it does and how to control it.

### 2. Create the Kafka topics

```bash
docker exec kafka kafka-topics --create --topic energy-raw --bootstrap-server kafka:29092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --topic energy-clean --bootstrap-server kafka:29092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --list --bootstrap-server kafka:29092
```

### 3. Verify PostgreSQL

```bash
docker exec -it postgres psql -U energy -d energy_db -c "SELECT 1;"
```

### 4. Open NiFi

NiFi takes 2-3 minutes to start: http://localhost:8080/nifi
Import `nifi/flow.json` as a new process group.

Before the flow moves any data, enable its controller services: inside the new process group,
right-click the canvas, choose **Configure**, open the **Controller Services** tab, select
`JsonTreeReader`, `JsonTreeReader (cleaned events)` and `JsonRecordSetWriter`, and click **Enable**.
Then right-click the canvas and **Start** the process group.

### 5. Create the database tables

```bash
docker exec -i postgres psql -U energy -d energy_db < spark-a-peak-renewable/schema.sql
docker exec -i postgres psql -U energy -d energy_db < spark-b-devices-voltage/schema_spark_b.sql
docker exec -i postgres psql -U energy -d energy_db < anomaly-detection/anomalies.sql
```

### 6. Run the parts

Each part has its own README with exact commands:

- `producer/README.md`: how to send events by hand (`python producer.py --csv data/household_power_consumption.csv --broker localhost:9092 --topic energy-raw --interval 0.02`). Not needed for the demo: the `producer` service already streams the dataset into `energy-raw`. Stop it first (`docker compose stop producer`) if you want to run the producer by hand instead.
- `spark-a-peak-renewable/README.md` — `python spark_a.py --from-beginning`
- `spark-b-devices-voltage/README.md` — spark-submit inside a Docker container on `energy-net`
- `anomaly-detection/anomaly_detection.py` — `python anomaly_detection.py` (runs locally)

## Producer as a service (Docker)

The `producer` service in `docker-compose.yml` builds `producer/Dockerfile` and runs
`producer.py` on the household dataset, so the pipeline feeds itself without a second terminal.

- **Dataset:** `producer/data/household_power_consumption.csv`, mounted read-only at `/app/data`.
  The dataset is not baked into the image, so editing the CSV only needs a container restart.
- **Broker:** `kafka:29092` (the in-network listener), topic `energy-raw`.
- **Interval:** `--interval 1` (one dataset row per second, the live-feed pace from
  `producer/README.md`; one full pass takes about 2.8 hours).
- **Start-up wait:** the container waits for the broker, then for the `energy-raw` topic,
  before it sends. Both waits are bounded (60 attempts, 2s apart) and log each attempt, so a
  cold start recovers instead of crashing, and a broken broker fails with a clear message.
- **Exit:** the container stops when the CSV ends (`restart: "no"`). It does not loop.

```bash
docker compose logs -f producer        # watch it produce
docker compose stop producer           # stop just the producer, keep the rest running
docker compose restart producer        # replay the dataset from the top
docker compose up -d producer          # start it again
```

Change the pace or the file without editing the compose file:

```bash
# full 10,080 rows in about 3.5 minutes
docker compose run --rm producer --csv data/household_power_consumption.csv --broker kafka:29092 --topic energy-raw --interval 0.02

# keep replaying the dataset forever
docker compose run --rm producer --csv data/household_power_consumption.csv --broker kafka:29092 --topic energy-raw --interval 1 --loop

# the dirty 49-row sample for the NiFi cleaning demo
docker compose run --rm producer --csv data/energy_uncleaned.csv --broker kafka:29092 --topic energy-raw --interval 2 --loop
```

To change the default permanently, edit the `command:` list of the `producer` service in
`docker-compose.yml`.

### Running the producer outside Docker

Docker is optional for the producer. The plain Python route documented in
`producer/README.md` still works exactly as before and talks to the host port `9092`:

```bash
cd producer
python -m venv .venv && .venv\Scripts\activate      # source .venv/bin/activate on macOS/Linux
pip install -r requirements.txt
python producer.py --csv data/household_power_consumption.csv --broker localhost:9092 --topic energy-raw --interval 0.02
```

Do not run both at once on the same topic unless you want double data.

## Connection Settings

| Service | From your machine (Python, Spark) | From inside Docker (NiFi) |
|---------|-----------------------------------|---------------------------|
| Kafka | `localhost:9092` | `kafka:29092` |
| PostgreSQL | `localhost:5432` | `postgres:5432` |
| NiFi UI | `http://localhost:8080/nifi` | - |

**Kafka topics**
- `energy-raw`: raw data from the producer
- `energy-clean`: data after NiFi transformation

**PostgreSQL**
- Database: `energy_db`
- User: `energy`
- Password: `energy123`

## Useful Commands

```bash
docker compose down          # stop everything (data is kept)
docker compose up -d         # start again
docker compose logs kafka    # view Kafka logs
docker compose logs nifi     # view NiFi logs
docker compose logs -f producer   # watch the producer send events
docker compose stop producer      # stop only the producer
docker compose restart producer   # replay the dataset
```
