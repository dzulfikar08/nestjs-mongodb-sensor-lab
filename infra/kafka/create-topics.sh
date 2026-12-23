#!/bin/sh
# Creates the Kafka path's topics (README "Kafka and Flink"). Idempotent: run by
# docker compose (kafka-topics) and by the k8s Job in k8s/overlays/kafka.
#   KAFKA_BOOTSTRAP    broker to talk to, e.g. kafka:9092
#   KAFKA_REPLICATION  replicas per partition (default 1)
#   KAFKA_CLIENT_CONFIG  a client properties file (TLS, auth) for the admin tools, if any
# Auto-creation is off on the broker, so a typo in a topic name fails instead of
# quietly writing somewhere new.
#
# Partitions cap how many consumers of one group can work in parallel: 6 telegram
# partitions = up to 6 ingest pods, Flink parallelism up to 6 on readings.
# Everything is keyed by device (results by room or device), so per-device order holds
# within a partition. KAFKA_REPLICATION is 3 on k8s (three brokers, min.insync.replicas
# 2 set on the brokers) and 1 in docker compose (one broker).
set -eu
bin=/opt/kafka/bin
auth=${KAFKA_CLIENT_CONFIG:+--command-config $KAFKA_CLIENT_CONFIG}
# shellcheck disable=SC2086
until $bin/kafka-broker-api-versions.sh --bootstrap-server "$KAFKA_BOOTSTRAP" $auth >/dev/null 2>&1; do
  echo "waiting for $KAFKA_BOOTSTRAP"; sleep 2
done
topic() {
  # shellcheck disable=SC2086
  $bin/kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" $auth --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor "${KAFKA_REPLICATION:-1}" --config "retention.ms=$3"
}
DAY=86400000
topic sensorgrid.telegrams 6 $((7 * DAY))  # raw, as gateways sent them: replayable for a week
topic sensorgrid.readings 6 $((7 * DAY))   # decoded and stored, for stream processing
topic sensorgrid.room-stats 3 $((30 * DAY))
topic sensorgrid.alerts 3 $((30 * DAY))
# shellcheck disable=SC2086
$bin/kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" $auth --list
