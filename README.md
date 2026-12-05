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
| `docker-compose.yml` | Infrastructure: Zookeeper, Kafka, PostgreSQL, NiFi |
| `nifi/` | NiFi flow (`flow.json.gz`) |
| `producer/` | Data producer: CSV -> JSON events -> Kafka `energy-raw` |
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

### 1. Start the infrastructure

```bash
docker compose up -d
docker ps
```

You should see 4 running containers: `zookeeper`, `kafka`, `postgres`, `nifi`.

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
Import `nifi/flow.json.gz` as a new process group.

### 5. Create the database tables

```bash
docker exec -i postgres psql -U energy -d energy_db < spark-a-peak-renewable/schema.sql
docker exec -i postgres psql -U energy -d energy_db < spark-b-devices-voltage/schema_spark_b.sql
docker exec -i postgres psql -U energy -d energy_db < anomaly-detection/anomalies.sql
```

### 6. Run the parts

Each part has its own README with exact commands:

- `producer/README.md`: start sending events (`python producer.py --csv data/household_power_consumption.csv --broker localhost:9092 --topic energy-raw --interval 0.02`)
- `spark-a-peak-renewable/README.md` — `python spark_a.py --from-beginning`
- `spark-b-devices-voltage/README.md` — spark-submit inside a Docker container on `energy-net`
- `anomaly-detection/anomaly_detection.py` — `python anomaly_detection.py` (runs locally)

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
```
