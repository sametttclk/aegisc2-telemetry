#!/bin/sh
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVER:-kafka:9092}"
KAFKA_TOPICS_BIN="/opt/kafka/bin/kafka-topics.sh"

echo "[kafka-init] Waiting for Kafka KRaft broker at ${BOOTSTRAP}..."
until "${KAFKA_TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; do
  sleep 2
done

create_topic() {
  TOPIC_NAME="$1"
  PARTITIONS="$2"
  RETENTION_MS="$3"
  CLEANUP_POLICY="$4"

  echo "[kafka-init] Provisioning topic: ${TOPIC_NAME} (partitions=${PARTITIONS}, cleanup=${CLEANUP_POLICY})"
  if [ "${CLEANUP_POLICY}" = "compact" ]; then
    "${KAFKA_TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" \
      --create --if-not-exists \
      --topic "${TOPIC_NAME}" \
      --partitions "${PARTITIONS}" \
      --replication-factor 1 \
      --config cleanup.policy=compact \
      --config compression.type=lz4 \
      --config min.insync.replicas=1
  else
    "${KAFKA_TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" \
      --create --if-not-exists \
      --topic "${TOPIC_NAME}" \
      --partitions "${PARTITIONS}" \
      --replication-factor 1 \
      --config cleanup.policy=delete \
      --config retention.ms="${RETENTION_MS}" \
      --config compression.type=lz4 \
      --config min.insync.replicas=1
  fi
}

# Canonical AegisC2 Topics (ARCHITECTURE.md Section 2.1)
# 24h = 86400000 ms, 48h = 172800000 ms, 7d = 604800000 ms, 30d = 2592000000 ms
create_topic "telemetry.raw.adsb"        12  86400000    "delete"
create_topic "telemetry.raw.ais"         12  86400000    "delete"
create_topic "telemetry.normalized"      12  172800000   "delete"
create_topic "alerts.geofence.violation"  6  604800000   "delete"
create_topic "dlq.telemetry.invalid"      6  2592000000  "delete"
create_topic "control.geofence.updates"   1  0           "compact"

echo "[kafka-init] Active topics:"
"${KAFKA_TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" --list
echo "[kafka-init] Provisioning complete."
