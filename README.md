# Issuer Ledger

Portfolio simulation of a credit-card **issuing bank** ledger.

Design: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`

## Plan 01 status

Auth hot path: Simulator → Kafka → Worker → Core (gRPC) → Datomic.

## Plan 02 status

Lifecycle hot path: Simulator publishes auth → clear → settle (or expire) on four Kafka topics; Worker dispatches each to Core `apply-*` endpoints.

## Dev

```bash
make test
```

## E2E smoke (Plan 01)

Architecture: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`

Four terminals (or background jobs):

```bash
make compose-up    # Kafka on localhost:9092
make run-core      # Core HTTP JSON on :50051
make run-worker    # consumes ledger.auth.requested → Core ApplyAuth
make run-sim       # seeds account/card, publishes 10 auths (amount 100)
```

Expected: worker logs 10 `ApplyAuth ok … outcome=authorized` (or `declined` once held exceeds limit); held ≈ Σ authorized open amounts.

## E2E smoke (Plan 02 — full lifecycle)

Same four terminals; default simulator mode is `full`:

```bash
make compose-up
make run-core
make run-worker    # consumes auth, clear, settle, expire topics
make run-sim       # MODE=full: auth → clear → settle per event
```

For each authorized auth amount **A**:

| Stage | held | openBalance |
| ----- | ---- | ----------- |
| after auth | A | 0 |
| after clear | 0 | A |
| after settle | 0 | A (unchanged) |

`MODE=expire`: after each auth, simulator publishes expire instead of clear/settle (held returns to 0).

Simulator env (optional):

| Variable | Default |
| ---------- | --------- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `CORE_URL` | `http://localhost:50051` |
| `ACCOUNT_ID` | `a1` |
| `CARD_ID` | `card-1` |
| `COUNT` | `10` |
| `AMOUNT` | `100` |
| `MODE` | `full` (`auth-only`, `expire`, `statement-close`) |
| `CLEAR_DELAY_MS` | `200` when `MODE=full`; `0` if set explicitly |
| `RATE_PER_SEC` | (burst) |
| `SKIP_SEED` | `false` |

## Core server (HTTP JSON fallback)

Contract: `proto/ledger/v1/core.proto` (`ledger.v1.LedgerCore`). Until `protoc` stubs exist, Core exposes the same RPCs as **HTTP JSON on port 50051** (`POST /v1/seed`, `POST /v1/apply-auth`). Request/response bodies use **snake_case** keys matching the proto fields.

Env:

- `LEDGER_DATOMIC_URI` — default `datomic:mem://ledger-core`
- `LEDGER_CORE_PORT` — default `50051`

```bash
make run-core
# other terminal:
./scripts/smoke-core.sh
```

Manual curl:

```bash
curl -X POST http://localhost:50051/v1/seed -H 'Content-Type: application/json' -d \
  '{"customer_id":"c1","account_id":"a1","billing_day":5,"cards":[{"card_id":"card-1","credit_limit":3000,"last4":"4242","token":"t"}]}'

curl -X POST http://localhost:50051/v1/apply-auth -H 'Content-Type: application/json' -d \
  '{"event_id":"e1","account_id":"a1","card_id":"card-1","amount":1500,"currency":"BRL","merchant_name":"Shop","auth_id":"e1"}'
```

Generate gRPC stubs (requires `protoc` + `protoc-gen-grpc-java`): `./scripts/gen-proto.sh`

## Gateway (Plan 03 — public read API)

OAuth-style **Bearer JWT** on read-only routes. No write routes are mounted (no `/v1/seed`, `/v1/apply-*`, etc.).

### Env

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `GATEWAY_JWT_SECRET` | *(required)* | HS256 signing secret (must match mint script) |
| `GATEWAY_PORT` | `8080` | Gateway listen port |
| `CORE_URL` | `http://localhost:50051` | Core HTTP base URL |
| `GATEWAY_RATE_PER_MIN` | `120` | Per-`sub` token bucket limit |

Mint script env (optional): `JWT_SUB` (default `c1`), `JWT_ACCOUNT_ID` (default `a1`), `JWT_ROLES` (default `customer`; comma-separated, e.g. `ops` or `customer,ops`).

### Run

```bash
make compose-up    # optional; gateway talks HTTP to Core
make run-core      # seed data first (see Core section)
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway   # http://localhost:8080
```

### Mint demo token (HS256)

```bash
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(./scripts/mint-demo-jwt.sh)
# or: clojure -M:mint-jwt
```

Ops token for another account:

```bash
JWT_SUB=ops-1 JWT_ACCOUNT_ID=a1 JWT_ROLES=ops ./scripts/mint-demo-jwt.sh
```

### curl examples

Seed Core first (`./scripts/smoke-core.sh` or manual `/v1/seed` above), then:

```bash
curl -s http://localhost:8080/v1/me -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/v1/cards -H "Authorization: Bearer $TOKEN"
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
```

### Authz

| Role | `account_id` resolution |
| ---- | ----------------------- |
| `customer` | Always JWT claim `account_id`; **403** if `?account_id=` differs |
| `ops` | `?account_id=` query param, or claim if omitted; **403** if neither |

Missing/invalid Bearer → **401**. Rate limit per JWT `sub` → **429**.

Keycloak is optional (`docker compose --profile oauth` has a commented service); HS256 demo tokens are enough for acceptance.

## Plan 04 — statements, payments, disputes

Statement **close** is async only: Simulator/script → Kafka `ledger.statement.close.requested` → Worker → Core `CloseStatement`. Gateway has **no** public close route (POST `/v1/close-statement` returns 404).

Sync writes on Gateway: customer **payments** and **open dispute**; ops **review / accept / reject** disputes. Reads: statements and disputes.

### E2E smoke (Plan 04)

Five terminals (or background jobs):

```bash
make compose-up
make run-core
make run-worker    # includes ledger.statement.close.requested
make run-gateway
export GATEWAY_JWT_SECRET=dev-secret
```

Seed + lifecycle activity (auth/clear) via `./scripts/smoke-core.sh` or Plan 02 simulator, then:

```bash
# Close billing period (async)
MODE=statement-close ./scripts/publish-statement-close.sh
# or: EVENT_ID=sc-1 ACCOUNT_ID=a1 MODE=statement-close make run-sim
```

Worker should log `CloseStatement ok … outcome=closed`. List statements via Gateway (below).

### Statement close publisher

| Variable | Default |
| -------- | ------- |
| `MODE` | `statement-close` (via script) |
| `EVENT_ID` | `sc-1` |
| `ACCOUNT_ID` | `a1` |
| `STATEMENT_ID` | (optional) |
| `SKIP_SEED` | `true` |

`SKIP_SEED` defaults to `true` here: seeding resets the card projections, so re-seeding before a close would wipe the very balances the statement summarizes. Pass `SKIP_SEED=false` to seed anyway.

Kafka JSON shape:

```json
{"eventId":"sc-1","accountId":"a1","occurredAt":"2026-08-10T18:00:00Z","producer":"simulator"}
```

### Gateway curl — payments, disputes, statements

Mint tokens (same as Plan 03):

```bash
export GATEWAY_JWT_SECRET=dev-secret
CUSTOMER_TOKEN=$(./scripts/mint-demo-jwt.sh)
OPS_TOKEN=$(JWT_SUB=ops-1 JWT_ACCOUNT_ID=a1 JWT_ROLES=ops ./scripts/mint-demo-jwt.sh)
```

After Core has a **cleared** transaction (`clear_id` from apply-clear):

```bash
# Customer payment (Idempotency-Key required)
curl -s -X POST http://localhost:8080/v1/payments \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-demo-1" \
  -d '{"card_id":"card-1","amount":200}'

# Customer open dispute (clear must be cleared/settled)
curl -s -X POST http://localhost:8080/v1/disputes \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: dispute-open-1" \
  -d '{"card_id":"card-1","clear_id":"e-smoke-clear"}'

# Ops review → accept (customer gets 403 on review)
curl -s -X POST "http://localhost:8080/v1/disputes/{dispute_id}/review?account_id=a1" \
  -H "Authorization: Bearer $OPS_TOKEN" \
  -H "Idempotency-Key: dispute-review-1"

curl -s -X POST "http://localhost:8080/v1/disputes/{dispute_id}/accept?account_id=a1" \
  -H "Authorization: Bearer $OPS_TOKEN" \
  -H "Idempotency-Key: dispute-accept-1"

# Statements (after async close)
curl -s http://localhost:8080/v1/statements -H "Authorization: Bearer $CUSTOMER_TOKEN"
curl -s http://localhost:8080/v1/disputes -H "Authorization: Bearer $CUSTOMER_TOKEN"
```

Ops routes require JWT `roles` containing `ops`. Customer token cannot call `/disputes/{id}/review|accept|reject` (403).

## Plan 05 — Telemetry, SLOs, and scale story

OpenTelemetry traces and metrics from Gateway, Core, and Worker export to a local **Collector → Jaeger + Prometheus** stack. Hybrid instrumentation: optional **Java agent** (HTTP/Kafka auto-instrumentation) plus manual business spans/metrics via `ledger.telemetry`.

`make test` stays **offline** — no live collector required (atom/noop telemetry in tests).

### Telemetry stack

```bash
make compose-telemetry-up   # Kafka + Collector :4317/:4318, Jaeger :16686, Prometheus :9090
make fetch-otel-agent       # downloads tools/opentelemetry-javaagent.jar (gitignored)
```

| UI / endpoint | URL |
| ------------- | --- |
| Jaeger (traces) | http://localhost:16686 |
| Prometheus (metrics) | http://localhost:9090 |

Run services with OTLP export (agent + env wired in Makefile):

```bash
make run-core-otel          # OTEL_SERVICE_NAME=ledger-core
make run-worker-otel        # OTEL_SERVICE_NAME=ledger-worker
make run-gateway-otel       # OTEL_SERVICE_NAME=ledger-gateway
```

**Caution:** `make compose-telemetry-down` runs `docker compose --profile telemetry down -v`, which tears down the **entire** compose project — including **Kafka** — not only the telemetry profile services. Use `compose-up` again before worker/simulator runs.

### E2E with telemetry (example)

Six terminals (or background jobs):

```bash
make compose-telemetry-up
make fetch-otel-agent
make run-core-otel
make run-worker-otel
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway-otel
./scripts/run-load-slo.sh     # or MODE=load-slo make run-sim
```

After load: open Jaeger (service `ledger-core` / `ledger-worker` / `ledger-gateway`) and Prometheus → query metrics below.

### Named load scenario (`MODE=load-slo`)

Seeds **N** accounts via Core `/v1/seed`, then publishes **auth → clear → settle** bursts per account. Summary prints `accounts`, `events`, `elapsedMs`.

```bash
# Quick smoke (default)
./scripts/run-load-slo.sh

# Heavier laptop run (raise toward 1k–10k for SLO measurement)
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh

# Or directly:
MODE=load-slo ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 make run-sim
```

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `ACCOUNTS` | `100` | Accounts to seed and drive |
| `EVENTS_PER_ACCOUNT` | `5` | Lifecycle bursts per account |
| `AMOUNT` | `100` | Minor units per event |
| `CLEAR_DELAY_MS` | unset | Optional delay between lifecycle steps |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Broker |
| `CORE_URL` | `http://localhost:50051` | Seed target |

### SLO table (honest demo SLA)

Targets come from the parent design (§7). **Measured** values are filled after a real load run — see `.superpowers/docs/plans/acceptance/plan-05-acceptance.md` (Task 9). Numbers below apply only under the stated local scenario — **not** a production bank SLA.

| SLO | Target | Measured | Signal |
| --- | ------ | -------- | ------ |
| Gateway availability (non-5xx) | ≥ 99% in demo window | *(see plan-05-acceptance)* | `ledger_gateway_requests_total` ratio |
| Read p95 (statement / tx) | &lt; 300 ms unloaded; document under load | *(see plan-05-acceptance)* | `ledger_gateway_request_duration_seconds` |
| Apply auth p95 | Document baseline + under load | *(see plan-05-acceptance)* | `ledger_core_apply_duration_seconds` |
| Consumer lag | &lt; 30 s in named scenario | *(see plan-05-acceptance)* | `ledger_consumer_lag` / Kafka tooling |
| Non-idempotent double-apply | 0 | *(see plan-05-acceptance)* | Replay same `eventId`; identical outcome |

**Consumer lag gauge (MVP):** Worker sets `ledger_consumer_lag` to `0` on each successful `process-record` — a health proxy, not true offset lag. For real lag under load, use Kafka consumer-group tooling or Java-agent Kafka metrics until offset-based lag is wired.

### Prometheus query examples

Core apply p95 (all commands):

```promql
histogram_quantile(0.95, sum(rate(ledger_core_apply_duration_seconds_bucket[5m])) by (le))
```

Gateway availability (non-5xx ratio):

```promql
sum(rate(ledger_gateway_requests_total{status!~"5.."}[5m])) / sum(rate(ledger_gateway_requests_total[5m]))
```

Gateway read p95:

```promql
histogram_quantile(0.95, sum(rate(ledger_gateway_request_duration_seconds_bucket[5m])) by (le))
```

Worker process p95 by topic:

```promql
histogram_quantile(0.95, sum(rate(ledger_worker_process_duration_seconds_bucket[5m])) by (le, topic))
```

### Scale to ~150M customers (design narrative)

A laptop cannot host 150M accounts honestly. The scale story is **partition design**, not a full dataset:

- **Shard key = `accountId`** — cards belong to an account; all hot-path writes serialize per account (Plan 01+ per-account lock).
- **Horizontal scale** — more Kafka partitions and Core worker instances keyed by `hash(accountId)`; each partition owns a disjoint account set.
- **Local `N`** (e.g. 1k–10k via `MODE=load-slo`) validates **correctness and latency shape**, not capacity. Throughput at 150M comes from partition count and fleet size — not a bigger single-node Datomic on a dev machine.

Design: `.superpowers/docs/specs/2026-08-10-issuer-ledger-plan-05-design.md` §7–8. Acceptance measurements: `.superpowers/docs/plans/acceptance/plan-05-acceptance.md`.
