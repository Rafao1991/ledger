#!/usr/bin/env bash
set -euo pipefail

BASE="${LEDGER_CORE_URL:-http://localhost:50051}"

echo "==> Seed"
curl -sf -X POST "$BASE/v1/seed" \
  -H 'Content-Type: application/json' \
  -d '{
    "customer_id": "c1",
    "account_id": "a1",
    "billing_day": 5,
    "cards": [{
      "card_id": "card-1",
      "credit_limit": 3000,
      "last4": "4242",
      "token": "tok_smoke"
    }]
  }'
echo

echo "==> ApplyAuth (first)"
R1=$(curl -sf -X POST "$BASE/v1/apply-auth" \
  -H 'Content-Type: application/json' \
  -d '{
    "event_id": "e-smoke-1",
    "account_id": "a1",
    "card_id": "card-1",
    "amount": 1500,
    "currency": "BRL",
    "merchant_name": "Smoke Shop",
    "auth_id": "e-smoke-1"
  }')
echo "$R1"

if [[ "$R1" != *"\"outcome\":\"authorized\""* ]]; then
  echo "error: first ApplyAuth not authorized: $R1" >&2
  exit 1
fi

echo "==> ApplyAuth (duplicate event_id)"
R2=$(curl -sf -X POST "$BASE/v1/apply-auth" \
  -H 'Content-Type: application/json' \
  -d '{
    "event_id": "e-smoke-1",
    "account_id": "a1",
    "card_id": "card-1",
    "amount": 1500,
    "currency": "BRL",
    "merchant_name": "Smoke Shop",
    "auth_id": "e-smoke-1"
  }')
echo "$R2"

if [[ "$R1" != "$R2" ]]; then
  echo "error: idempotent responses differ" >&2
  exit 1
fi

echo "==> ApplyClear"
R3=$(curl -sf -X POST "$BASE/v1/apply-clear" \
  -H 'Content-Type: application/json' \
  -d '{
    "event_id": "e-smoke-clear",
    "account_id": "a1",
    "card_id": "card-1",
    "auth_id": "e-smoke-1",
    "amount": 1500,
    "currency": "BRL"
  }')
echo "$R3"

if [[ "$R3" != *"\"outcome\":\"cleared\""* ]]; then
  echo "error: ApplyClear not cleared: $R3" >&2
  exit 1
fi

echo "==> ApplySettle"
R4=$(curl -sf -X POST "$BASE/v1/apply-settle" \
  -H 'Content-Type: application/json' \
  -d '{
    "event_id": "e-smoke-settle",
    "account_id": "a1",
    "card_id": "card-1",
    "clear_id": "e-smoke-clear"
  }')
echo "$R4"

if [[ "$R4" != *"\"outcome\":\"settled\""* ]]; then
  echo "error: ApplySettle not settled: $R4" >&2
  exit 1
fi

echo "smoke ok"
