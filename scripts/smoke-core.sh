#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLI=(node "$ROOT/scripts/core-grpc.mjs")
export LEDGER_CORE_GRPC_URL="${LEDGER_CORE_GRPC_URL:-localhost:50052}"

echo "==> Seed"
"${CLI[@]}" seed --json '{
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
R1=$("${CLI[@]}" apply-auth --json '{
  "event_id": "e-smoke-1",
  "account_id": "a1",
  "card_id": "card-1",
  "amount": 1500,
  "currency": "BRL",
  "merchant_name": "Smoke Shop",
  "auth_id": "e-smoke-1"
}')
echo "$R1"
echo "$R1" | grep -q '"outcome":"authorized"' || { echo "error: first ApplyAuth not authorized: $R1" >&2; exit 1; }

echo "==> ApplyAuth (duplicate event_id)"
R2=$("${CLI[@]}" apply-auth --json '{
  "event_id": "e-smoke-1",
  "account_id": "a1",
  "card_id": "card-1",
  "amount": 1500,
  "currency": "BRL",
  "merchant_name": "Smoke Shop",
  "auth_id": "e-smoke-1"
}')
echo "$R2"
[[ "$R1" == "$R2" ]] || { echo "error: idempotent responses differ" >&2; exit 1; }

echo "==> ApplyClear"
R3=$("${CLI[@]}" apply-clear --json '{
  "event_id": "e-smoke-clear",
  "account_id": "a1",
  "card_id": "card-1",
  "auth_id": "e-smoke-1",
  "amount": 1500,
  "currency": "BRL"
}')
echo "$R3"
echo "$R3" | grep -q '"outcome":"cleared"' || { echo "error: ApplyClear not cleared: $R3" >&2; exit 1; }

echo "==> ApplySettle"
R4=$("${CLI[@]}" apply-settle --json '{
  "event_id": "e-smoke-settle",
  "account_id": "a1",
  "card_id": "card-1",
  "clear_id": "e-smoke-clear"
}')
echo "$R4"
echo "$R4" | grep -q '"outcome":"settled"' || { echo "error: ApplySettle not settled: $R4" >&2; exit 1; }

echo "smoke ok"
