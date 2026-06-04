#!/usr/bin/env bash
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
RATE="${RATE:-2000}"
DURATION="${DURATION:-60s}"

echo "Load testing ${GATEWAY_URL}/api/orders at ${RATE} req/s for ${DURATION}"
echo "POST ${GATEWAY_URL}/api/orders" | vegeta attack -rate="${RATE}" -duration="${DURATION}" | vegeta report
