#!/bin/bash
set -e

TOPICS=("oee.machine.state" "oee.machine.heartbeat" "oee.production" "oee.control" "oee.out.machine.stream" "oee.out.machine.coarse" "oee.out.line.stream" "oee.out.loss")

for topic in "${TOPICS[@]}"; do
  docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 \
    --create --if-not-exists --topic "$topic" \
    --partitions 3 --replication-factor 1
done

docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 \
  --create --if-not-exists --topic oee.master.machine \
  --partitions 3 --replication-factor 1 --config cleanup.policy=compact
