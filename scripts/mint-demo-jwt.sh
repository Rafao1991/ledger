#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

: "${GATEWAY_JWT_SECRET:?GATEWAY_JWT_SECRET must be set}"

SUB="${JWT_SUB:-c1}"
ACCOUNT_ID="${JWT_ACCOUNT_ID:-a1}"
ROLES="${JWT_ROLES:-customer}"

if command -v jwt >/dev/null 2>&1; then
  # https://github.com/mike-engel/jwt-cli
  jwt encode \
    --secret "$GATEWAY_JWT_SECRET" \
    --alg HS256 \
    --exp 24h \
    --sub "$SUB" \
    --payload "$(printf '{"account_id":"%s","roles":%s}' \
      "$ACCOUNT_ID" \
      "$(printf '%s' "$ROLES" | awk -F, '{
        printf "["
        for (i = 1; i <= NF; i++) {
          gsub(/^[ \t]+|[ \t]+$/, "", $i)
          if (i > 1) printf ","
          printf "\"%s\"", $i
        }
        printf "]"
      }')")"
else
  (cd "$ROOT/apps/gateway" && npm run --silent mint-jwt -- --sub "$SUB" --account-id "$ACCOUNT_ID" --roles "$ROLES")
fi
