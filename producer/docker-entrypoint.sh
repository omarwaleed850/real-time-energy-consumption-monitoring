#!/bin/sh
# Entrypoint for the producer container: wait for Kafka, wait for the topic, then run producer.py.
# Both waits are bounded, so a cold start either recovers or fails loudly instead of hanging.
set -e

HOST="${KAFKA_WAIT_HOST:-kafka}"
PORT="${KAFKA_WAIT_PORT:-29092}"
TOPIC="${KAFKA_WAIT_TOPIC:-energy-raw}"
BROKER_ATTEMPTS="${KAFKA_WAIT_ATTEMPTS:-60}"
TOPIC_ATTEMPTS="${KAFKA_TOPIC_ATTEMPTS:-60}"
SLEEP_SECONDS="${KAFKA_WAIT_SLEEP_SECONDS:-2}"

broker_up() {
  python - "$HOST" "$PORT" <<'PY'
import socket, sys
host, port = sys.argv[1], int(sys.argv[2])
sock = socket.socket()
sock.settimeout(3)
sys.exit(0 if sock.connect_ex((host, port)) == 0 else 1)
PY
}

topic_exists() {
  python - "$HOST" "$PORT" "$TOPIC" <<'PY'
import sys
from kafka import KafkaConsumer
host, port, topic = sys.argv[1], int(sys.argv[2]), sys.argv[3]
consumer = KafkaConsumer(
    bootstrap_servers=[f"{host}:{port}"],
    request_timeout_ms=5000,
    api_version_auto_timeout_ms=5000,
)
try:
    sys.exit(0 if topic in consumer.topics() else 1)
finally:
    consumer.close()
PY
}

# 1. Kafka broker reachable (TCP). Kafka itself needs a few seconds on a cold start.
attempt=1
while [ "$attempt" -le "$BROKER_ATTEMPTS" ]; do
  if broker_up; then
    echo "producer: Kafka is reachable at $HOST:$PORT (attempt $attempt)"
    break
  fi
  echo "producer: waiting for Kafka at $HOST:$PORT (attempt $attempt/$BROKER_ATTEMPTS)"
  attempt=$((attempt + 1))
  sleep "$SLEEP_SECONDS"
done
if [ "$attempt" -gt "$BROKER_ATTEMPTS" ]; then
  echo "producer: Kafka at $HOST:$PORT was unreachable after $BROKER_ATTEMPTS attempts; giving up" >&2
  exit 1
fi

# 2. Topic exists, so the topic creation step in the README wins over Kafka's
#    auto-create (which would make the topic with one partition instead of three).
#    If it never appears, continue anyway: the broker will auto-create it on first send.
attempt=1
while [ "$attempt" -le "$TOPIC_ATTEMPTS" ]; do
  if topic_exists 2>/dev/null; then
    echo "producer: topic $TOPIC exists (attempt $attempt)"
    break
  fi
  echo "producer: waiting for topic $TOPIC (attempt $attempt/$TOPIC_ATTEMPTS)"
  attempt=$((attempt + 1))
  sleep "$SLEEP_SECONDS"
done
if [ "$attempt" -gt "$TOPIC_ATTEMPTS" ]; then
  echo "producer: topic $TOPIC was not found after $TOPIC_ATTEMPTS attempts; continuing (Kafka will auto-create it)" >&2
fi

exec python producer.py "$@"
