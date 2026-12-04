#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONFIG_FILE="${CONFIG_FILE:-debezium-cdc/connectors/postgres-orders.json}"

curl --fail --silent --show-error \
  -X POST "${CONNECT_URL}/connectors" \
  -H 'Content-Type: application/json' \
  --data @"${CONFIG_FILE}"

printf '\nConnector registration request submitted. Check status with:\n'
printf 'curl --fail "%s/connectors/orders-postgres-connector/status"\n' "${CONNECT_URL}"
