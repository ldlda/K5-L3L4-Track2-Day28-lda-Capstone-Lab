#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="vin-pg-cdc"

echo "Waiting for Debezium Connect at ${CONNECT_URL}..."
for i in $(seq 1 60); do
  if curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

PAYLOAD=$(cat <<EOF
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "cdc",
  "database.password": "${CDC_PASSWORD}",
  "database.dbname": "capstone",
  "topic.prefix": "vin",
  "plugin.name": "pgoutput",
  "publication.name": "day28_publication",
  "slot.name": "vin_day28_slot",
  "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
  "snapshot.mode": "initial",
  "tombstones.on.delete": "true",
  "decimal.handling.mode": "string",
  "time.precision.mode": "connect",
  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false"
}
EOF
)

echo "Registering connector ${CONNECTOR_NAME}..."
curl -sf -X PUT "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" \
  -H "Content-Type: application/json" \
  -d "${PAYLOAD}" >/dev/null

echo "Waiting for connector ${CONNECTOR_NAME} to reach RUNNING state..."
for i in $(seq 1 45); do
  STATUS=$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true)
  if echo "${STATUS}" | grep -q '"state":"RUNNING"' && echo "${STATUS}" | grep -q '"tasks":\[{"id":0,"state":"RUNNING"'; then
    echo "Connector ${CONNECTOR_NAME} is RUNNING."
    exit 0
  fi
  sleep 2
done

echo "Connector ${CONNECTOR_NAME} failed to reach RUNNING state:"
curl -s "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true
exit 1
