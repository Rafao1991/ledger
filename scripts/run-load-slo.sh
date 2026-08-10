#!/usr/bin/env bash
# Named laptop load: seed N accounts, publish auth→clear→settle bursts per account.
#
# Env (optional):
#   KAFKA_BOOTSTRAP     default localhost:9092
#   CORE_URL            default http://localhost:50051
#   ACCOUNTS            default 100 (raise to 1000–10000 for heavier runs)
#   EVENTS_PER_ACCOUNT  default 5
#   AMOUNT              default 100
#   CURRENCY            default BRL
#   CLEAR_DELAY_MS      default 0 (set for staged lifecycle timing)
#
# Usage:
#   ./scripts/run-load-slo.sh
#   ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export MODE=load-slo
export ACCOUNTS="${ACCOUNTS:-100}"
export EVENTS_PER_ACCOUNT="${EVENTS_PER_ACCOUNT:-5}"

exec clojure -M:simulator
