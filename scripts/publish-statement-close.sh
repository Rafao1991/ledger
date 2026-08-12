#!/usr/bin/env bash
# Publish one StatementCloseRequested event to ledger.statement.close.requested.
#
# Env (optional):
#   KAFKA_BOOTSTRAP       default localhost:9092
#   LEDGER_CORE_GRPC_URL  default localhost:50052
#   ACCOUNT_ID            default a1
#   EVENT_ID              default sc-1
#   STATEMENT_ID          optional
#   SKIP_SEED             default true — Core seed resets card balances, which
#                         would empty the period this close is meant to summarize.
#                         Set SKIP_SEED=false to seed anyway.
#
# Usage:
#   ./scripts/publish-statement-close.sh
#   EVENT_ID=sc-2 ACCOUNT_ID=a1 ./scripts/publish-statement-close.sh

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export MODE=statement-close
export EVENT_ID="${EVENT_ID:-sc-1}"
export ACCOUNT_ID="${ACCOUNT_ID:-a1}"

exec clojure -M:simulator
