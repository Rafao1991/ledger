#!/usr/bin/env bash
# Named SLO measurement: seed+publish via simulator, observe drain, scrape Prom.
#
# Env:
#   ACCOUNTS (default 100)  EVENTS_PER_ACCOUNT (default 5)
#   MEASURE_TIMEOUT_SEC (default 1800)  PROM_URL (default http://localhost:9090)
#   GATEWAY_URL (default http://localhost:8080)
#   GATEWAY_JWT_SECRET (default dev-secret, matches compose)
#   SLO_SIM_REPORT  skip seed/publish; use existing simulator JSON
#   SLO_BASELINE_MIB  optional RSS baseline when resuming observe
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ACCOUNTS="${ACCOUNTS:-100}"
EVENTS_PER_ACCOUNT="${EVENTS_PER_ACCOUNT:-5}"
MEASURE_TIMEOUT_SEC="${MEASURE_TIMEOUT_SEC:-1800}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
export GATEWAY_JWT_SECRET="${GATEWAY_JWT_SECRET:-dev-secret}"
DATE_STAMP="$(date +%F)"
REPORT_SIM="$(mktemp)"
trap 'rm -f "$REPORT_SIM"' EXIT
OUT_DIR="$ROOT/docs/slo-runs"
OUT_JSON="$OUT_DIR/${DATE_STAMP}.json"
mkdir -p "$OUT_DIR"

need() { command -v "$1" >/dev/null || { echo "missing $1" >&2; exit 1; }; }
need curl
need python3
need docker
need clojure

echo "preflight: Gateway + Prometheus"
curl -fsS -o /dev/null "$PROM_URL/-/ready" || curl -fsS -o /dev/null "$PROM_URL/api/v1/status/config"
curl -fsS -o /dev/null "$GATEWAY_URL/v1/account" -H "Authorization: Bearer x" && true || true

rss_sum() {
  docker stats --no-stream --format '{{.MemUsage}}' \
    | python3 -c '
import sys,re
total=0.0
for line in sys.stdin:
    m=re.search(r"([0-9.]+)(MiB|GiB)", line)
    if not m: continue
    n=float(m.group(1)); u=m.group(2)
    total += n*(1024 if u=="GiB" else 1)
print(total)
'
}

if [[ -n "${SLO_BASELINE_MIB:-}" ]]; then
  BASELINE_MIB="$SLO_BASELINE_MIB"
else
  BASELINE_MIB="$(rss_sum)"
fi
echo "docker rss baseline MiB=$BASELINE_MIB"

if [[ -n "${SLO_SIM_REPORT:-}" ]]; then
  echo "skip simulator, using $SLO_SIM_REPORT"
  cp "$SLO_SIM_REPORT" "$REPORT_SIM"
else
  export MODE=load-slo
  export LOAD_SLO_REPORT="$REPORT_SIM"
  export ACCOUNTS EVENTS_PER_ACCOUNT
  clojure -M:simulator
fi

TOKEN="$(cd "$ROOT/apps/gateway" && npm run mint-jwt --silent -- --sub sim-slo-a1 --account-id slo-a1 --roles customer)"

prom_query() {
  local q="$1"
  curl -fsS -G "$PROM_URL/api/v1/query" --data-urlencode "query=$q" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); r=d.get("data",{}).get("result",[]); print(r[0]["value"][1] if r else "")'
}

lag_sum() {
  prom_query 'sum(ledger_consumer_lag)'
}

PROM_RANGE_MIN=$(( MEASURE_TIMEOUT_SEC / 60 ))
if (( PROM_RANGE_MIN < 5 )); then PROM_RANGE_MIN=5; fi

q_p() { # $1 metric $2 quantile $3 extra matcher
  prom_query "histogram_quantile($2, sum(increase(${1}_bucket${3}[${PROM_RANGE_MIN}m])) by (le))"
}

deadline=$((SECONDS + MEASURE_TIMEOUT_SEC))
zero_streak=0
PEAK_MIB="$BASELINE_MIB"
PROBE_OK=0
PROBE_TOTAL=0

echo "observe: lag drain + gateway probes (timeout ${MEASURE_TIMEOUT_SEC}s)"
while (( SECONDS < deadline )); do
  cur="$(rss_sum)"
  PEAK_MIB="$(python3 -c "import sys; print(max(float(sys.argv[1]), float(sys.argv[2])))" "$PEAK_MIB" "$cur")"
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "$GATEWAY_URL/v1/account" || true)"
  PROBE_TOTAL=$((PROBE_TOTAL + 1))
  if [[ "$code" =~ ^2 ]]; then PROBE_OK=$((PROBE_OK + 1)); fi
  lag="$(lag_sum)"
  echo "lag_sum=${lag:-?} rss_mib=$cur http=$code"
  if [[ "$lag" == "0" || "$lag" == "0.0" ]]; then
    zero_streak=$((zero_streak + 1))
    if (( zero_streak >= 2 )); then
      echo "lag SLO held (two consecutive zero scrapes)"
      break
    fi
  else
    zero_streak=0
  fi
  sleep 5
done

export PROM_LAG_SUM="$(lag_sum)"
export PROM_SEED_P50_S="$(q_p ledger_core_seed_duration_seconds 0.5 '{command="ledger.seed"}')"
export PROM_SEED_P95_S="$(q_p ledger_core_seed_duration_seconds 0.95 '{command="ledger.seed"}')"
export PROM_SEED_P99_S="$(q_p ledger_core_seed_duration_seconds 0.99 '{command="ledger.seed"}')"
export PROM_APPLY_AUTH_P50_S="$(q_p ledger_core_apply_duration_seconds 0.50 '{command="ledger.apply_auth"}')"
export PROM_APPLY_AUTH_P95_S="$(q_p ledger_core_apply_duration_seconds 0.95 '{command="ledger.apply_auth"}')"
export PROM_APPLY_AUTH_P99_S="$(q_p ledger_core_apply_duration_seconds 0.99 '{command="ledger.apply_auth"}')"
export PROM_GATEWAY_READ_P95_S="$(q_p ledger_gateway_request_duration_seconds 0.95 '')"
export PROM_OUTBOX_P95_S="$(q_p ledger_outbox_publish_duration_seconds 0.95 '')"
export PROM_WORKER_PROCESS_RATE="$(prom_query 'sum(rate(ledger_worker_process_duration_seconds_count[5m]))')"

python3 - "$REPORT_SIM" "$OUT_JSON" "$BASELINE_MIB" "$PEAK_MIB" "$PROBE_OK" "$PROBE_TOTAL" <<'PY'
import json, os, sys

def float_or_none(raw):
    v = (raw or "").strip()
    if v in ("", "None", "nan", "NaN"):
        return None
    x = float(v)
    if x != x:  # NaN
        return None
    return x

def env_num(name):
    v = os.environ.get(name)
    if not v:
        return None
    try:
        return float(v)
    except ValueError:
        return None

prom = {
    "lag_sum": float_or_none(os.environ.get("PROM_LAG_SUM")),
    "seed_p50_s": float_or_none(os.environ.get("PROM_SEED_P50_S")),
    "seed_p95_s": float_or_none(os.environ.get("PROM_SEED_P95_S")),
    "seed_p99_s": float_or_none(os.environ.get("PROM_SEED_P99_S")),
    "apply_auth_p50_s": float_or_none(os.environ.get("PROM_APPLY_AUTH_P50_S")),
    "apply_auth_p95_s": float_or_none(os.environ.get("PROM_APPLY_AUTH_P95_S")),
    "apply_auth_p99_s": float_or_none(os.environ.get("PROM_APPLY_AUTH_P99_S")),
    "gateway_read_p95_s": float_or_none(os.environ.get("PROM_GATEWAY_READ_P95_S")),
    "outbox_p95_s": float_or_none(os.environ.get("PROM_OUTBOX_P95_S")),
    "worker_process_rate": float_or_none(os.environ.get("PROM_WORKER_PROCESS_RATE")),
}

sim = json.load(open(sys.argv[1]))
out_path = sys.argv[2]
baseline, peak = float(sys.argv[3]), float(sys.argv[4])
ok, total = int(sys.argv[5]), int(sys.argv[6])
avail = (ok / total) if total else None
allow_sim = os.environ.get("SLO_ALLOW_SIM_FALLBACK") == "1"
seed_p95 = prom.get("seed_p95_s")
if seed_p95 is None and allow_sim:
    sim_ms = sim.get("seed", {}).get("p95Ms")
    seed_p95 = (sim_ms / 1000.0) if sim_ms is not None else None
apply_p95 = prom.get("apply_auth_p95_s")
read_p95 = prom.get("gateway_read_p95_s")
slo = {
    "seed_success": sim["seed"]["fail"] == 0,
    "seed_p95_lt_200ms": seed_p95 is not None and seed_p95 < 0.200,
    "gateway_availability_ge_99_5": avail is not None and avail >= 0.995,
    "gateway_read_p95_lt_300ms": read_p95 is not None and read_p95 < 0.300,
    "apply_auth_p95_lt_100ms": apply_p95 is not None and apply_p95 < 0.100,
    "lag_zero": prom.get("lag_sum") == 0.0,
}
out = {
    "envelope": {
        "host": os.environ.get("SLO_HOST") or "unknown",
        "docker": {
            "vcpu": env_num("SLO_DOCKER_VCPU"),
            "ramGiB": env_num("SLO_DOCKER_RAM_GIB"),
        },
    },
    "simulator": sim,
    "resources": {"baselineRssMiB": baseline, "peakRssMiB": peak},
    "gatewayProbes": {"ok": ok, "total": total, "availability": avail},
    "prometheus": prom,
    "slo": slo,
}
json.dump(out, open(out_path, "w"), indent=2)
print("wrote", out_path)
for k, v in slo.items():
    print(("PASS" if v else "MISS"), k)
PY
