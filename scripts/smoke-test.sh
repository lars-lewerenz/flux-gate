#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
MAX_ATTEMPTS=30

post_ingest() {
  local payload="${1}"
  local body_file
  body_file=$(mktemp)
  local code
  code=$(curl -s -o "${body_file}" -w "%{http_code}" -X POST "${BASE_URL}/ingest" \
    -H "Content-Type: application/json" \
    -d "${payload}")
  RESPONSE_BODY=$(<"${body_file}")
  rm -f "${body_file}"
  RESPONSE_CODE="${code}"
}

assert_status() {
  local expected="${1}"
  if [[ "${RESPONSE_CODE}" != "${expected}" ]]; then
    echo "Expected ${expected}, got ${RESPONSE_CODE}: ${RESPONSE_BODY}" >&2
    exit 1
  fi
}

echo "Waiting for FluxGate at ${BASE_URL}/health ..."
for i in $(seq 1 "${MAX_ATTEMPTS}"); do
  if curl -sf "${BASE_URL}/health" >/dev/null; then
    echo "Service is healthy."
    break
  fi
  if [[ "${i}" -eq "${MAX_ATTEMPTS}" ]]; then
    echo "FluxGate did not become healthy in time." >&2
    exit 1
  fi
  sleep 1
done

EVENT_ID="smoke-$(date +%s)"
PAYLOAD="{\"event_id\":\"${EVENT_ID}\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"source\":\"smoke\",\"kind\":\"test\",\"payload\":{\"ok\":true}}"

echo "Ingesting valid event ..."
post_ingest "${PAYLOAD}"
assert_status "201"

echo "Re-ingesting duplicate event ..."
post_ingest "${PAYLOAD}"
assert_status "200"

echo "Ingesting invalid JSON ..."
post_ingest "{bad json"
assert_status "202"

echo "Batch ingesting events ..."
BATCH_PAYLOAD="[{\"event_id\":\"${EVENT_ID}-batch-1\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"source\":\"smoke\",\"kind\":\"test\",\"payload\":{\"ok\":true}},{\"event_id\":\"${EVENT_ID}-batch-2\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"source\":\"smoke\",\"kind\":\"test\",\"payload\":{\"ok\":true}}]"
code=$(curl -s -o /tmp/fluxgate-batch.json -w "%{http_code}" -X POST "${BASE_URL}/ingest/batch" \
  -H "Content-Type: application/json" \
  -d "${BATCH_PAYLOAD}")
if [[ "${code}" != "201" ]]; then
  echo "Expected batch 201, got ${code}: $(cat /tmp/fluxgate-batch.json)" >&2
  exit 1
fi
rm -f /tmp/fluxgate-batch.json

echo "Smoke test passed."
