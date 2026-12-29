#!/bin/bash
set -eu
registry_url=http://127.0.0.1:8081

register_schema() {
  subject=$1
  schema_file=$2
  payload=$(jq -n --rawfile schema "$schema_file" '{schemaType: "AVRO", schema: $schema}')

  registraion=$(curl -fsS -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    --data "$payload" "$registry_url/subjects/$subject/versions")
  schema_id=$(printf '%s\n' "$registraion" | jq -e '.id | numbers')

  registerd_schema=$(curl -fsS -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    --data "$payload" "$registry_url/subjects/$subject")
  printf '%s\n' "$registerd_schema" |
    jq -e --arg subject "$subject" --argjson id "$schema_id" \
      'select(.subject == $subject and .id == $id) | {subject, version, id}'
}

register_schema oee.machine.heartbeat-value schemas/heartbeat.avsc
register_schema oee.machine.state-value schemas/state.avsc
register_schema oee.machine.production-value schemas/production.avsc
