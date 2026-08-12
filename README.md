# Issuer Ledger

**English** · [Português](README.pt-BR.md) · [Learning guide (detailed)](docs/learning-guide.md)

Portfolio simulation of a **credit-card issuing bank ledger**: authorize → clear → settle (or expire), statements, payments, disputes, and a JWT-protected read/write API — with Kafka async paths, a single-writer Core, and local OpenTelemetry.

## Why this project exists

This project started while preparing for a **Nubank hiring process**. Along the way I learned that Nubank’s stack centers on **Clojure + Datomic** — that sparked a deep dive into both. I then built this portfolio piece: a **credit-card issuer ledger** inspired by that world (event-driven apply, immutable facts, correctness under retry), not a clone of Nubank’s internals.

Real issuing banks run a ledger that must stay correct under concurrency, retries, and scale. This repo is a **portfolio / learning system** that makes those concerns visible in a laptop-sized stack:

1. **Correctness first** — money formulas, idempotent event apply, and per-account serialization (no “double spend” when the same `eventId` is replayed).
2. **Realistic shape** — async network events on Kafka; sync customer/ops API on a Gateway; Core as the only writer into the fact store.
3. **Observable demo** — traces and metrics so you can see latency and availability under a named local load (not a fake “150M on one laptop” claim).

It is **not** a production bank. Amounts are integer minor units (e.g. `100` = R$ 1.00 if currency is BRL). Storage defaults to in-memory Datomic for local runs.

## What it does (in one paragraph)

You seed a customer/account/card with a credit limit. A **Simulator** (or scripts) seeds via gRPC and publishes lifecycle events to **Kafka**. **Core** (single JVM) serves gRPC and runs an in-proc Kafka consumer that calls `ledger.core.service` directly, appending facts and updating projections (`held`, `openBalance`, `available`). A **Gateway** exposes authenticated HTTP for reads (account, cards, transactions, statements, disputes) and some sync writes (payments, dispute workflow). Statement **close** stays async (Kafka → Core in-proc consumer). Optional OpenTelemetry exports to Jaeger + Prometheus.

## Architecture

```text
                    ┌─────────────┐
   network-ish      │  Simulator  │  (core-grpc.mjs seed + Kafka publish)
   events           └──────┬──────┘
                           │ Kafka topics
                           ▼
   Customer/Ops ──► ┌─────────────────────────────┐
      JWT REST      │           Core              │──► FactStore
                    │  gRPC :50052                  │    (Datomic)
                    │  + in-proc Kafka consumer     │
                    └──────────────┬────────────────┘
                                   │ gRPC
                            ┌──────┴──────┐
                            │   Gateway   │
                            └─────────────┘
                           │
                     OTLP (optional)
                           ▼
              Collector → Jaeger + Prometheus
```

| Component | Role | Default port |
| --------- | ---- | ------------ |
| **Core** | Single writer + in-proc Kafka consumer: seed, apply auth/clear/settle/expire, payments, disputes, statements | `50052` (gRPC) |
| **Gateway** | Public JWT API (reads + payment/dispute writes). No auth/clear/settle/close routes | `8080` |
| **Simulator** | Seeds + publishes demo traffic (`MODE=full`, `expire`, `statement-close`, `load-slo`, …) | — |
| **Kafka** | Topics for auth / clear / settle / expire / statement-close | `9092` |

### Money projections (per card)

```text
held[c]        = Σ open authorizations on card c
openBalance[c] = Σ clears − Σ dispute_credits − Σ payments
available[c]   = creditLimit[c] − held[c] − openBalance[c]
```

### Lifecycle balances (authorized amount A)

| Stage | held | openBalance |
| ----- | ---- | ----------- |
| after auth | A | 0 |
| after clear | 0 | A |
| after settle | 0 | A (unchanged; settle is recon/status) |
| after expire (instead of clear) | 0 | 0 |

## Prerequisites

- **JDK 21+** (Clojure runs on the JVM)
- **Clojure CLI** (`clojure`) — [Install Clojure](https://clojure.org/guides/install_clojure)
- **Docker** + Docker Compose (Kafka; optional telemetry stack)
- **Make** (targets wrap common commands)
- Required for `apps/ledger`: `protoc` + `protoc-gen-grpc-java` (`brew install protobuf protoc-gen-grpc-java`) — `make gen-proto` (or `make test`/`make run-core`, which depend on it) generates and compiles the gRPC stubs from `proto/ledger/v1/core.proto`.
- `apps/gateway` (NestJS): Node.js ≥ 20, then `cd apps/gateway && npm install`. `npm run gen-proto` (or `npm run build`/`npm test`, which depend on it) generates TypeScript gRPC stubs from `proto/ledger/v1/core.proto` via `ts-proto` — requires `protoc` on `PATH` (see the `apps/ledger` prerequisite above).

## Quick start

Two ways to run the demo — pick one path.

### Demo stack (Docker Compose)

**Breaking change:** `make compose-up` now starts **Kafka + Datomic + Core + Outbox + Gateway** (not Kafka alone). Core, Outbox, and Gateway share the durable store `datomic:dev://datomic:4334/ledger?password=datomic`.

```bash
# Full demo stack (builds images on first run)
make compose-up

# Optional — drive card lifecycle from the host
make run-sim

# Gateway reads (JWT secret matches compose env)
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
```

**Expect:** after `make run-sim`, Core container logs show `ApplyAuth ok … outcome=authorized` (later ones may `declined` once held exceeds limit), then clear/settle for authorized ones. Outbox publishes outcome topics to Kafka.

Stop when done:

```bash
make compose-down   # tears down compose project (including volumes)
```

### Dev host (Core / Outbox / Gateway on the JVM)

For hot-reload workflows, start **infra only** and run apps on the host:

```bash
make compose-infra   # Kafka + Datomic only
make run-core        # terminal 1 — defaults to datomic:mem://ledger-core
make run-outbox      # terminal 2 — optional; set LEDGER_DATOMIC_URI to match Core
make run-gateway     # terminal 3
make run-sim         # terminal 4 — publishes to localhost:9092, seeds localhost:50052
```

Host `make run-core` still defaults to `datomic:mem://ledger-core` (process-local). For a shared durable store across host JVMs, point Core and Outbox at the Compose transactor from the host, e.g. `export LEDGER_DATOMIC_URI=datomic:dev://localhost:4334/ledger?password=datomic`.

## Run the tests

```bash
make test
```

Tests are **offline** — no Kafka/collector required.

---

## How the pieces work

### 1. Core (source of truth)

Core owns the fact store and all mutating commands. It serves **gRPC** (`LedgerCore` in `proto/ledger/v1/core.proto`) and runs the Kafka consumer **in-process** — lifecycle events call `ledger.core.service` directly (no separate Worker JVM).

| Env | Default | Purpose |
| --- | ------- | ------- |
| `LEDGER_DATOMIC_URI` | `datomic:mem://ledger-core` | Store URI |
| `LEDGER_CORE_GRPC_PORT` | `50052` | gRPC listen port |
| `LEDGER_CORE_GRPC_URL` | `localhost:50052` | Client target (Gateway, Simulator seed, `scripts/core-grpc.mjs`) |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka broker (**required** — `make run-core` expects a reachable broker) |

For host Core, bring infra up with `make compose-infra` **before** `make run-core` (or use `make compose-up` if the full stack is already running).

```bash
make compose-infra
make run-core
./scripts/smoke-core.sh
```

Manual seed + auth (snake_case JSON bodies, same shape as the proto):

```bash
node scripts/core-grpc.mjs seed --json \
  '{"customer_id":"c1","account_id":"a1","billing_day":5,"cards":[{"card_id":"card-1","credit_limit":3000,"last4":"4242","token":"t"}]}'

node scripts/core-grpc.mjs apply-auth --json \
  '{"event_id":"e1","account_id":"a1","card_id":"card-1","amount":1500,"currency":"BRL","merchant_name":"Shop","auth_id":"e1"}'
```

Generate stubs (optional): `./scripts/gen-proto.sh`

### 2. Kafka topics (consumed in Core)

The in-proc consumer maps topics → `ledger.core.service` (`apply-auth`, `apply-clear`, `apply-settle`, `apply-expire`, `close-statement`). Default broker: `localhost:9092` (`KAFKA_BOOTSTRAP`).

### 3. Outbox (outcome topics)

After each successful mutating apply (except seed), Core enqueues an outbox row in the same store transaction. A **separate JVM** drains pending rows to Kafka outcome topics:

| Topic | Command |
| ----- | ------- |
| `ledger.auth.outcome` | `apply-auth!` |
| `ledger.clear.outcome` | `apply-clear!` |
| `ledger.settle.outcome` | `apply-settle!` |
| `ledger.auth.expire.outcome` | `apply-expire!` |
| `ledger.statement.close.outcome` | `close-statement!` |
| `ledger.payment.outcome` | `record-payment!` |
| `ledger.dispute.outcome` | dispute actions (`action` field in payload) |

```bash
make compose-infra
export LEDGER_DATOMIC_URI=datomic:mem://ledger-shared   # same URI as Core for multi-JVM drain
make run-core          # terminal 1
make run-outbox        # terminal 2
```

| Env | Default | Purpose |
| --- | ------- | ------- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Broker (**required** — publisher fails loudly if unreachable) |
| `LEDGER_DATOMIC_URI` | `datomic:mem://ledger-outbox` | Store shared with Core |
| `OUTBOX_POLL_MS` | `500` | Poll interval between drain cycles |

**Warning:** default `datomic:mem://` is **process-local**. Core and the outbox publisher must use the **same durable URI** for multi-JVM drain; otherwise the publisher sees an empty outbox.

Single-JVM smoke (memory store + real Kafka; Core not required):

```bash
make compose-infra
./scripts/smoke-outbox.sh
```

### 4. Simulator modes

```bash
make run-sim
# or: MODE=expire make run-sim
# or: MODE=statement-close make run-sim
# or: MODE=load-slo make run-sim
```

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Broker |
| `LEDGER_CORE_GRPC_URL` | `localhost:50052` | Seed / Core gRPC |
| `ACCOUNT_ID` | `a1` | Demo account |
| `CARD_ID` | `card-1` | Demo card |
| `COUNT` | `10` | Events (auth modes) |
| `AMOUNT` | `100` | Minor units |
| `MODE` | `full` | `auth-only` · `full` · `expire` · `statement-close` · `load-slo` |
| `CLEAR_DELAY_MS` | `200` when `MODE=full` | Delay between lifecycle steps |
| `RATE_PER_SEC` | (burst) | Optional rate limit |
| `SKIP_SEED` | `false` | Skip Core seed |

`MODE=full`: auth → clear → settle per event.  
`MODE=expire`: auth → expire (held returns to 0).  
`MODE=statement-close`: publish close request (prefer `SKIP_SEED=true` if balances already exist — reseeding wipes projections).

### 5. Gateway (public API)

Read-only-ish public surface with JWT. **No** public `/v1/seed` or `/v1/apply-*`. Sync writes: payments + disputes. Statement close is **not** exposed (async only).

| Env | Default | Purpose |
| --- | ------- | ------- |
| `GATEWAY_JWT_SECRET` | *(required)* | HS256 secret (must match mint script) |
| `GATEWAY_PORT` | `8080` | Listen port |
| `GATEWAY_RATE_PER_MIN` | `120` | Per JWT `sub` rate limit |

```bash
make run-core
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway
```

Mint a demo token:

```bash
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)
# ops: TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub ops-1 --account-id a1 --roles ops)
```

| Role | `account_id` resolution |
| ---- | ----------------------- |
| `customer` | Always JWT claim `account_id`; **403** if query differs |
| `ops` | Query `?account_id=` or claim; **403** if neither |

Missing/invalid Bearer → **401**. Rate limit → **429**.

Read examples (seed Core first):

```bash
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/v1/cards -H "Authorization: Bearer $TOKEN"
# /v1/me needs JWT sub = seeded customer_id (sim-a1 after run-sim, c1 after smoke-core)
curl -s http://localhost:8080/v1/me -H "Authorization: Bearer $TOKEN"
```

### 6. Statements, payments, disputes

**Close** (async):

```bash
make compose-infra && make run-core
# activity first (smoke-core or MODE=full sim), then:
MODE=statement-close ./scripts/publish-statement-close.sh
```

Kafka JSON shape:

```json
{"eventId":"sc-1","accountId":"a1","occurredAt":"2026-08-10T18:00:00Z","producer":"simulator"}
```

**Gateway writes** (after a **cleared** transaction exists — need a real `clear_id`):

```bash
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway
CUSTOMER_TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)
OPS_TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub ops-1 --account-id a1 --roles ops)

curl -s -X POST http://localhost:8080/v1/payments \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-demo-1" \
  -d '{"card_id":"card-1","amount":200}'

curl -s -X POST http://localhost:8080/v1/disputes \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: dispute-open-1" \
  -d '{"card_id":"card-1","clear_id":"YOUR_CLEAR_ID"}'

curl -s -X POST "http://localhost:8080/v1/disputes/{dispute_id}/review?account_id=a1" \
  -H "Authorization: Bearer $OPS_TOKEN" \
  -H "Idempotency-Key: dispute-review-1"

curl -s http://localhost:8080/v1/statements -H "Authorization: Bearer $CUSTOMER_TOKEN"
curl -s http://localhost:8080/v1/disputes -H "Authorization: Bearer $CUSTOMER_TOKEN"
```

Dispute flow: open → review → accept | reject. Credit hits the ledger **only on accept**. Sync mutating routes require `Idempotency-Key`.

### 7. Telemetry & load (optional)

Normal `make run-core` / `run-gateway` work **without** telemetry export. Use `run-core-otel` for Core and the in-proc consumer with the Java agent (pin: `scripts/fetch-otel-agent.sh`, currently **v2.9.0**). Use `run-gateway-otel` for the NestJS Gateway with the Node OTel SDK (not the Java agent).

```bash
make compose-telemetry-up   # Kafka + Collector + Jaeger + Prometheus
make fetch-otel-agent
make run-core-otel          # Core gRPC + in-proc Kafka consumer (Java agent)
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway-otel       # Gateway with Node OTel SDK
./scripts/run-load-slo.sh   # or MODE=load-slo make run-sim
```

| UI | URL |
| -- | --- |
| Jaeger | <http://localhost:16686> |
| Prometheus | <http://localhost:9090> |

**Caution:** `make compose-telemetry-down` runs `docker compose --profile telemetry down -v` and tears down the **whole** compose project (including Kafka).

Load knobs:

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `ACCOUNTS` | `100` | Accounts to seed |
| `EVENTS_PER_ACCOUNT` | `5` | auth→clear→settle bursts each |
| `AMOUNT` | `100` | Minor units |

Example heavier run: `ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh`

#### Demo SLOs (honest local targets)

Not a production bank SLA. Numbers below apply only under the local `MODE=load-slo` scenario on your machine. Fill **Measured** after you run telemetry + load yourself.

| SLO | Target | Measured | Signal |
| --- | ------ | -------- | ------ |
| Gateway availability (non-5xx) | ≥ 99% in demo window | **100%** (314 reqs, 0 5xx; `run-gateway-otel` smoke 2026-08-12) | `ledger_gateway_requests_total` |
| Read p95 | &lt; 300 ms unloaded; document under load | **~14 ms mean** unloaded (~0.9 req/s curl); p95 PromQL unreliable on this export — see [acceptance](.superpowers/docs/plans/acceptance/plan-11-gateway-otel-acceptance.md) | `ledger_gateway_request_duration_seconds` |
| Apply auth p95 | Document baseline + under load | **not run** — host `run-core-otel` blocked (Datomic Artemis from host); see acceptance | `ledger_core_apply_duration_seconds` |
| Consumer lag | &lt; 30 s in named scenario | MVP gauge only — see note | `ledger_consumer_lag` / Kafka tooling |
| Non-idempotent double-apply | 0 | Covered by unit tests (`make test`) | Replay same `eventId` → identical outcome |

**Consumer lag gauge (MVP):** the in-proc consumer sets `ledger_consumer_lag` to `0` on each successful `process-record` — a health proxy, not true Kafka offset lag. For real lag under load, use consumer-group tooling or Java-agent Kafka metrics.

Example PromQL:

```promql
# Core apply p95
histogram_quantile(0.95, sum(rate(ledger_core_apply_duration_seconds_bucket[5m])) by (le))

# Gateway availability (non-5xx ratio)
sum(rate(ledger_gateway_requests_total{status!~"5.."}[5m])) / sum(rate(ledger_gateway_requests_total[5m]))

# Gateway read p95
histogram_quantile(0.95, sum(rate(ledger_gateway_request_duration_seconds_bucket[5m])) by (le))

# Worker process p95 by topic
histogram_quantile(0.95, sum(rate(ledger_worker_process_duration_seconds_bucket[5m])) by (le, topic))
```

#### Scale narrative (~150M customers)

A laptop cannot host 150M accounts. The story is **partition design**:

- **Shard key = `accountId`** — cards belong to an account; hot-path writes serialize per account.
- **Horizontal scale** — more Kafka partitions and Core instances keyed by `hash(accountId)`; each partition owns a disjoint account set.
- **Local `N`** (e.g. 1k–10k via `MODE=load-slo`) validates **correctness and latency shape**, not capacity. Throughput at 150M comes from partition count and fleet size — not a bigger single-node Datomic on a dev machine.

---

## Suggested learning path

Six-step summary — for the full walkthrough (HTTP vs gRPC, load tuning, terminal-by-terminal commands, and success criteria), see the **[Learning guide](docs/learning-guide.md)**.

1. `make test` — domain + services without infra  
2. Core only: `make run-core` + `./scripts/smoke-core.sh`  
3. Full lifecycle: `make compose-up` (or `compose-infra` + `run-core`) + `make run-sim`  
4. Gateway reads: mint JWT + curl `/v1/account`, `/v1/cards`  
5. Statements / payments / disputes: statement-close script + Gateway curls  
6. Telemetry + load: `compose-telemetry-up` + `run-core-otel` + `./scripts/run-load-slo.sh` + Jaeger/Prometheus  

## Project layout (high level)

Each Clojure module under `libs/`, `apps/ledger`, and `tools/` has its own `deps.edn`; the root `deps.edn` is a thin aggregator so `make run-*` keeps working from the repo root. `apps/gateway` is a standalone Node/NestJS project with its own `package.json`.

```text
libs/
  ledger-domain/     # Pure decisions + projections (no IO)
  ledger-store/      # FactStore (memory + Datomic)
  ledger-telemetry/  # OTel helpers (leaf — no domain/store dependency)
apps/
  ledger/            # Core (gRPC + in-proc Kafka consumer)
  gateway/           # NestJS gateway (TypeScript, gRPC client to Core)
tools/
  simulator/         # Demo publisher (dev tool, not a deployable app)
proto/ledger/v1/   # LedgerCore contract (shared across modules)
docs/              # Guides (learning path, HTTP vs gRPC, load)
scripts/           # smoke, JWT mint, statement-close, load, otel agent
otel/              # Collector + Prometheus configs
docker-compose.yml
```
