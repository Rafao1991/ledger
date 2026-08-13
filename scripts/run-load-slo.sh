#!/usr/bin/env bash
# For SLI scrape + Gateway probes + run artifact, use ./scripts/measure-slo.sh
#
# Named laptop load: seed N accounts, publish mixed virtual timeline
# (auth/clear/settle cycles per account, not per-account bursts).
#
# Env (optional):
#   KAFKA_BOOTSTRAP       default localhost:9092
#   LEDGER_CORE_GRPC_URL  default localhost:50052
#   ACCOUNTS            default 100 (raise to 1000–10000 for heavier runs)
#   EVENTS_PER_ACCOUNT  default 5
#   AMOUNT              default 100
#   CURRENCY            default BRL
#   LOAD_SLO_RNG_SEED   optional; same seed → same publish order
#   CLEAR_LAG_MIN       default 0.05 (virtual lag after auth, unitless)
#   CLEAR_LAG_MAX       default 0.40
#   SETTLE_LAG_MIN      default 0.05 (virtual lag after clear, unitless)
#   SETTLE_LAG_MAX      default 0.40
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
