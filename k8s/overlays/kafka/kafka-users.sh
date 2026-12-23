#!/bin/sh
# The Kafka path's users and what each may do (README "Kafka and Flink"), run by the
# kafka-topics Job after the topics exist. Idempotent: setting a SCRAM password or adding
# an ACL that is already there changes nothing. Passwords come from the kafka-users Secret
# (/etc/kafka/users/<user>); the admin certificate authenticates this script.
set -eu
bin=/opt/kafka/bin
cfg="--bootstrap-server $KAFKA_BOOTSTRAP --command-config $KAFKA_CLIENT_CONFIG"
for user in bridge ingest flink exporter; do
  # shellcheck disable=SC2086
  $bin/kafka-configs.sh $cfg --alter --entity-type users --entity-name "$user" \
    --add-config "SCRAM-SHA-512=[password=$(cat "/etc/kafka/users/$user")]"
done
acl() {
  # shellcheck disable=SC2086
  $bin/kafka-acls.sh $cfg --add --force "$@" >/dev/null
}
# The bridge writes telegrams.
acl --allow-principal User:bridge --operation Write --operation Describe --topic sensorgrid.telegrams
# Ingest reads telegrams (group sensorgrid-ingest), publishes readings, and reads the
# Flink job's results (group sensorgrid-results).
acl --allow-principal User:ingest --operation Read --operation Describe --topic sensorgrid.telegrams
acl --allow-principal User:ingest --operation Read --group sensorgrid-ingest
acl --allow-principal User:ingest --operation Write --operation Describe --topic sensorgrid.readings
acl --allow-principal User:ingest --operation Read --operation Describe --topic sensorgrid.room-stats
acl --allow-principal User:ingest --operation Read --operation Describe --topic sensorgrid.alerts
acl --allow-principal User:ingest --operation Read --group sensorgrid-results
# Flink reads readings (group sensorgrid-flink, for the offsets it commits) and writes
# room stats and alerts.
acl --allow-principal User:flink --operation Read --operation Describe --topic sensorgrid.readings
acl --allow-principal User:flink --operation Read --group sensorgrid-flink
acl --allow-principal User:flink --operation Write --operation Describe --topic sensorgrid.room-stats
acl --allow-principal User:flink --operation Write --operation Describe --topic sensorgrid.alerts
# kafka-exporter only looks: topics, groups and their offsets, the cluster's brokers.
acl --allow-principal User:exporter --operation Describe --topic '*'
acl --allow-principal User:exporter --operation Describe --group '*'
acl --allow-principal User:exporter --operation Describe --cluster
# shellcheck disable=SC2086
$bin/kafka-acls.sh $cfg --list
