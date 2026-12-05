# Producer service: streams the household power CSV to Kafka topic `energy-raw`.
# Started by docker-compose.yml; the dataset is mounted at /app/data by the compose file.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py docker-entrypoint.sh ./

# Waits for Kafka (bounded), then runs: python producer.py <command args>
ENTRYPOINT ["sh", "/app/docker-entrypoint.sh"]
CMD ["--csv", "data/household_power_consumption.csv", "--broker", "kafka:29092", "--topic", "energy-raw", "--interval", "1"]
