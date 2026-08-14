# Issuer Ledger

**English** · [Português](README.pt-BR.md) · [Learning guide (detailed)](docs/learning-guide.md)

**Portfolio demo** of a **credit-card issuing bank ledger** — not a production-ready system. Authorize → clear → settle (or expire), statements, payments, disputes, and a JWT-protected read/write API, with Kafka async paths, a single-writer Core, and OpenTelemetry export to Jaeger + Prometheus. Built to run on a laptop and to show how the domain *thinks*, not to take real money or real customers.

## Why this project exists

This project started while preparing for a **Nubank hiring process**. Along the way I learned that Nubank’s stack centers on **Clojure + Datomic** — that sparked a deep dive into both. I then built this **portfolio / learning demo**: a **credit-card issuer ledger** inspired by that world (event-driven apply, immutable facts, correctness under retry), not a clone of Nubank’s internals, and **not** an attempt to ship a bank.

Real issuing banks run a ledger that must stay correct under concurrency, retries, and scale. This repo makes those concerns **visible** in a laptop-sized stack. The bar is **domain correctness you can inspect**, not production hardening.

1. **Correctness first** — money formulas, idempotent event apply, and per-account serialization (no “double spend” when the same `eventId` is replayed).
2. **Issuer-shaped demo** — async network events on Kafka; sync customer/ops API on a Gateway; Core as the only writer into the fact store.
3. **Observable demo** — traces and metrics so you can see latency and availability under a named local load (not a fake “150M on one laptop” claim).

## Scope: demo / portfolio, not production-ready

**Goal:** show issuer-ledger ideas (formulas, idempotent apply, per-account serialization, async vs sync, local observability) in a stack you can `make compose-up` on a laptop.

**Not the goal:** a production-ready bank, a Nubank clone, a capacity claim, or anything you would put real money or real customers on.

This repo is intentionally a demo:

- Single Core JVM, Docker Compose, Datomic **dev** storage (`datomic:dev://datomic:4334/ledger`), HS256 `dev-secret` JWTs
- Amounts are integer minor units (e.g. `100` = R$ 1.00 if currency is BRL)
- Load numbers are **local envelope** measurements (named laptop run), not SLAs or fleet capacity
- The ~150M-customer story later in this README is a **partition-design exercise**, not something this stack runs
- Out of scope on purpose: HA, clustered transactor, TLS, secret rotation, PCI, multi-region, ops runbooks, production auth

Treat it as a hiring-portfolio / learning piece. If a section sounds “bank-like”, read it as **shape of the problem**, not a production promise.

## What it does (in one paragraph)

In this **demo**, you seed a customer/account/card with a credit limit. A **Simulator** (or scripts) seeds via gRPC and publishes lifecycle events to **Kafka**. **Core** (single JVM) serves gRPC and runs an in-proc Kafka consumer that calls `ledger.core.service` directly, appending facts and updating projections (`held`, `openBalance`, `available`). A **Gateway** exposes authenticated HTTP for reads (account, cards, transactions, statements, disputes) and some sync writes (payments, dispute workflow). Statement **close** stays async (Kafka → Core in-proc consumer). With `make compose-up`, Core, Outbox, and Gateway export OTLP to a Collector → Jaeger + Prometheus.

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
                           OTLP
                           ▼
              Collector → Jaeger + Prometheus
```

| Component | Role | Default port |
| --------- | ---- | ------------ |
| **Core** | Single writer + in-proc Kafka consumer: seed, apply auth/clear/settle/expire, payments, disputes, statements | `50052` (gRPC) |
| **Gateway** | Demo JWT API (reads + payment/dispute writes). No auth/clear/settle/close routes | `8080` |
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
- **Docker** + Docker Compose — required for the runtime stack (Kafka, Datomic, Core, Outbox, Gateway, OTel)
- **Make** (targets wrap common commands)
- Required for `apps/ledger`: `protoc` + `protoc-gen-grpc-java` (`brew install protobuf protoc-gen-grpc-java`) — `make gen-proto` or `make test` generates and compiles the gRPC stubs from `proto/ledger/v1/core.proto`.
- `apps/gateway` (NestJS): Node.js ≥ 20, then `cd apps/gateway && npm install`. `npm run gen-proto` (or `npm run build`/`npm test`, which depend on it) generates TypeScript gRPC stubs from `proto/ledger/v1/core.proto` via `ts-proto` — requires `protoc` on `PATH` (see the `apps/ledger` prerequisite above).

## Quick start

Start the full demo stack, drive traffic from the host, then hit the Gateway:

```bash
# Full stack: Kafka + Datomic + Core + Outbox + Gateway + Collector + Jaeger + Prometheus
make compose-up

# Drive card lifecycle from the host
make run-sim

# Gateway reads (JWT secret matches compose env)
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
```

**Expect:** after `make run-sim`, Core container logs show `ApplyAuth ok … outcome=authorized` (later ones may `declined` once held exceeds limit), then clear/settle for authorized ones. Outbox publishes outcome topics to Kafka.

**Observability UIs** (started with `compose-up`):

| UI | URL |
| -- | --- |
| Jaeger | <http://localhost:16686> |
| Prometheus | <http://localhost:9090> |

Stop when done:

```bash
make compose-down   # tears down compose project (including volumes)
```

**Breaking change:** after pulling code changes, run `make compose-up` again — it rebuilds images (`--build`).

## Run the tests

```bash
make test
```

Tests are **offline** — no Kafka/collector required.

---

## How the pieces work

### 1. Core (source of truth)

Core owns the fact store and all mutating commands. It serves **gRPC** (`LedgerCore` in `proto/ledger/v1/core.proto`) and runs the Kafka consumer **in-process** — lifecycle events call `ledger.core.service` directly (no separate Worker JVM).

Inside Docker, Core uses `datomic:dev://datomic:4334/ledger?password=datomic`. Host clients (Simulator, smoke scripts, curl) reach Core at `localhost:50052` and Kafka at `localhost:9092`.

| Env | Default (host clients) | Purpose |
| --- | ------- | ------- |
| `LEDGER_DATOMIC_URI` | set in Compose for containers | Store URI |
| `LEDGER_CORE_GRPC_PORT` | `50052` | gRPC listen port |
| `LEDGER_CORE_GRPC_URL` | `localhost:50052` | Client target (Gateway, Simulator seed, `scripts/core-grpc.mjs`) |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka broker for host clients |

With the stack running (`make compose-up`):

```bash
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

The in-proc consumer maps topics → `ledger.core.service` (`apply-auth`, `apply-clear`, `apply-settle`, `apply-expire`, `close-statement`). Host clients use `localhost:9092` (`KAFKA_BOOTSTRAP`).

- Retryable `:auth-not-found` / `:clear-not-found` are **not** stored; workers seek and re-apply.
- Apply **exceptions** seek; **JSON poison** still skips after `LEDGER_WORKER_POISON_SEEKS` (default 20).
- Blank Kafka `eventId` on clear/settle/expire/statement is **not** committed.

### 3. Outbox (outcome topics)

After each successful mutating apply (except seed), Core enqueues an outbox row in the same store transaction. A **separate Outbox container** drains pending rows to Kafka outcome topics:

| Topic | Command |
| ----- | ------- |
| `ledger.auth.outcome` | `apply-auth!` |
| `ledger.clear.outcome` | `apply-clear!` |
| `ledger.settle.outcome` | `apply-settle!` |
| `ledger.auth.expire.outcome` | `apply-expire!` |
| `ledger.statement.close.outcome` | `close-statement!` |
| `ledger.payment.outcome` | `record-payment!` |
| `ledger.dispute.outcome` | dispute actions (`action` field in payload) |

Outbox runs automatically with `make compose-up`, sharing the same Datomic URI as Core.

| Env | Default (Compose) | Purpose |
| --- | ------- | ------- |
| `KAFKA_BOOTSTRAP` | `kafka:9092` in containers; `localhost:9092` from host | Broker |
| `LEDGER_DATOMIC_URI` | `datomic:dev://datomic:4334/ledger?password=datomic` | Shared with Core |
| `OUTBOX_POLL_MS` | `500` | Poll interval between drain cycles |

Outbox smoke (memory store + real Kafka; Core not required):

```bash
make compose-up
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
`MODE=statement-close`: publish close request (prefer `SKIP_SEED=true` if balances already exist — seed of an existing `account-id` fails with gRPC `ALREADY_EXISTS`). Repeat `load-slo` / `measure-slo` on a persistent Datomic volume requires `make compose-down` (volumes) or new account ids.

### 5. Gateway (demo API)

Demo JWT surface — not a production API. **No** `/v1/seed` or `/v1/apply-*`. Sync writes: payments + disputes. Statement close is **not** exposed (async only).

Gateway runs in Docker with `make compose-up` and listens on `localhost:8080`.

| Env | Default | Purpose |
| --- | ------- | ------- |
| `GATEWAY_JWT_SECRET` | *(required)* | HS256 secret (must match mint script) |
| `GATEWAY_PORT` | `8080` | Listen port |
| `GATEWAY_RATE_PER_MIN` | `120` | Per JWT `sub` rate limit |

Mint a demo token:

```bash
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)
# ops: TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub ops-1 --account-id a1 --roles ops)
```

- Gateway JSON money fields are numbers. Demo JWT `exp` = 24h (`npm run mint-jwt`).

| Role | `account_id` resolution |
| ---- | ----------------------- |
| `customer` | Always JWT claim `account_id`; **403** if query differs |
| `ops` | Query `?account_id=` or claim; **403** if neither |

Missing/invalid Bearer → **401**. Rate limit → **429**.

Read examples (seed Core first via sim or smoke):

```bash
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/v1/cards -H "Authorization: Bearer $TOKEN"
# /v1/me needs JWT sub = seeded customer_id (sim-a1 after run-sim, c1 after smoke-core)
curl -s http://localhost:8080/v1/me -H "Authorization: Bearer $TOKEN"
```

### 6. Statements, payments, disputes

**Close** (async):

```bash
make compose-up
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

### 7. Telemetry & load

Telemetry starts with `make compose-up` — no separate bring-up step. Core and Outbox start with the OpenTelemetry Java agent (v2.9.0) baked into the ledger image; Compose sets `JAVA_TOOL_OPTIONS` to attach it. Gateway preloads `tracing.js` and exports OTLP from its container.

Compose also sets `OTEL_INSTRUMENTATION_GRPC_ENABLED=false` on Core and Outbox — the agent’s gRPC auto-instrumentation breaks Core’s gRPC server (`GrpcSingletons` NoClassDefFoundError). `OTEL_JAVA_GLOBAL_AUTOCONFIGURE_ENABLED=true` lets `ledger.telemetry` spans export through `GlobalOpenTelemetry` alongside the agent.

Generate load from the host:

```bash
make compose-up
./scripts/run-load-slo.sh   # or MODE=load-slo make run-sim
```

Then open Jaeger (<http://localhost:16686>) and Prometheus (<http://localhost:9090>).

**Caution:** `make compose-down` runs `docker compose down -v` and tears down the **whole** compose project (including Datomic and Kafka volumes). Kafka logs live on `kafka-data` (`log.dirs=/var/lib/kafka/data`, 12h retention) so a large `load-slo` burst does not fill the container `/tmp` layer. A 1M-cycle run still grows Datomic H2 (`datomic.mv.db` ~22 GiB) on the Docker VM disk (~32 GiB) — that store, not Kafka, is the disk limiter.

Load knobs:

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `ACCOUNTS` | `100` | Accounts to seed |
| `EVENTS_PER_ACCOUNT` | `5` | auth/clear/settle cycles per account (mixed timeline) |
| `AMOUNT` | `100` | Minor units |
| `LOAD_SLO_RNG_SEED` | unset | Optional long; same seed → same publish order |
| `CLEAR_LAG_MIN` / `CLEAR_LAG_MAX` | `0.05` / `0.40` | Virtual lag after auth (unitless) |
| `SETTLE_LAG_MIN` / `SETTLE_LAG_MAX` | `0.05` / `0.40` | Virtual lag after clear |
| `LEDGER_WORKER_RETRY_BACKOFF_MS` | `50` | Sleep after ingest seek |
| `SEED_PARALLELISM` | `8` | Concurrent gRPC seeds in `load-slo` |

- `load-slo`: `LOG_EVERY` (default 1000); `CLEAR_LAG_MIN` may be `0`.

Example heavier run: `ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh`

#### Demo SLOs (honest local targets — not production-ready)

These are **learning targets on a laptop**, not a production SLO/SLA program and not a claim that the stack is prod-ready. Numbers apply only under local `MODE=load-slo` on this envelope with Docker-only OTel.

**Envelope:** MacBook Pro M4 (24 GiB host); Docker Desktop **4 vCPU / 16 GiB**.
**Named workload:** `ACCOUNTS=10000 EVENTS_PER_ACCOUNT=50` (~1.5M Kafka messages: auth+clear+settle).
**Reproduce:** `make compose-up` then `ACCOUNTS=10000 EVENTS_PER_ACCOUNT=50 ./scripts/measure-slo.sh`

- **Do not expect** `10k×50` to pass every SLO on a laptop — the table below is a **historical** named run, not a guarantee.
- `measure-slo`: Prometheus NaN at scrape → **MISS** unless `SLO_ALLOW_SIM_FALLBACK=1` (seed p95 only; uses simulator JSON).
- Envelope metadata in `docs/slo-runs/*.json` comes from `SLO_HOST`, `SLO_DOCKER_VCPU`, `SLO_DOCKER_RAM_GIB` (optional).

Sanity (not the SLO run): `./scripts/run-load-slo.sh` still defaults to `100×5`.

| Term | Meaning here |
| ---- | ------------ |
| SLI | Signal (p95, non-5xx ratio, offset lag, seed success) |
| SLO | Internal target for this envelope |
| SLA | Contract. **None.** |

Market context (not claimed): issuer/processor talk tracks often cite auth p99 ~150–250 ms and ~99.9% monthly availability on a fleet — not one Datomic transactor.

| SLI | Signal |
| --- | ------ |
| Seed success / p50 p95 p99 / accounts/s | `ledger_core_seed_duration_seconds` + simulator JSON |
| Apply auth / clear / settle p50 p95 p99 | `ledger_core_apply_duration_seconds{command=…}` |
| Worker process p50 p95 p99 | `ledger_worker_process_duration_seconds` |
| Offset lag (sum) | `ledger_consumer_lag` (end − committed, labels topic+partition) |
| Outbox p95 | `ledger_outbox_publish_duration_seconds` |
| Gateway availability + read p95 | `ledger_gateway_requests_total`, `ledger_gateway_request_duration_seconds` |
| Idempotent replay | `make test` |

| SLO | Target | Measured |
| --- | ------ | -------- |
| Seed success | 100% of 10k | **pass** 10000/10000 |
| Seed p95 (Core) | &lt; 200 ms | **miss** (Prom `[5m]` NaN at scrape; seed had finished ~30 min earlier). Simulator p95 11.7 ms <!-- Core seed histogram is the SLI; named-run SLO cell may use simulator p95 when `[5m]` scrape window is empty --> |
| Gateway availability (observe window) | ≥ 99.5% | **pass** 100% (245/245) |
| Gateway read p95 under load | &lt; 300 ms | **miss** (~1038 ms) |
| Apply auth p95 while draining | &lt; 100 ms | **pass** ~18.7 ms |
| Offset lag | 0 before 30 min after publish | **miss** (`lag_sum` 834399 at 30 min) |
| Unexpected apply errors | 0 | **pass** (Core stayed up; no OOM) |
| Non-idempotent double-apply | 0 | `make test` |

Named run `2026-08-13` on 16 GiB (`docs/slo-runs/2026-08-13.json`): seed wall 56.6 s (176.8 accounts/s; simulator p50/p95/p99 = 4.1 / 11.7 / 25.2 ms). Publish wall 16.8 s (1.5M msgs). Worker process ~322/s at scrape. Peak RSS 13.1 GiB (baseline 2.6 GiB) against the 16 GiB Docker cap. Apply auth p50/p95/p99 ≈ 6.2 / 18.7 / 39.6 ms. Prior 12 GiB attempt OOM-killed Core: `docs/slo-runs/2026-08-13-12gib-oom.json`.

**Honesty:** one Datomic transactor — 4 in-proc workers ≠ 4× TPS and ≠ a Core fleet. 10k accounts ≠ 150M. Lag is **offset** lag. On ingest, workers seek to the failed offset after a retryable reject — otherwise Kafka `poll` would skip the rest of the partition. If an SLO misses, the Measured cell says **miss** and the number.

**p95:** explicit buckets 1 ms–5 s. After rebuild, `histogram_quantile` on `[5m]` is the window to use. Old coarse series can linger until scrape rotation.

Example PromQL:

```promql
# Core seed p95
histogram_quantile(0.95, sum(rate(ledger_core_seed_duration_seconds_bucket[5m])) by (le))

# Core apply p95
histogram_quantile(0.95, sum(rate(ledger_core_apply_duration_seconds_bucket[5m])) by (le))

# Gateway availability (non-5xx ratio)
sum(rate(ledger_gateway_requests_total{status!~"5.."}[5m])) / sum(rate(ledger_gateway_requests_total[5m]))

# Gateway read p95
histogram_quantile(0.95, sum(rate(ledger_gateway_request_duration_seconds_bucket[5m])) by (le))

# Worker process p95 by topic
histogram_quantile(0.95, sum(rate(ledger_worker_process_duration_seconds_bucket[5m])) by (le, topic))

# Offset lag (sum across topic+partition)
sum(ledger_consumer_lag)
```

#### Scale thought-exercise (~150M customers — not this stack)

A laptop cannot host 150M accounts, and **this demo does not try**. The section is a **design exercise** (how you would think about sharding), not a roadmap and not something Compose implements:

- **Shard key = `accountId`** — cards belong to an account; hot-path writes serialize per account.
- **What this demo runs** — 4 Kafka partitions and 4 in-proc workers; produce key `accountId` routes via `hash(accountId)`.
- **What a real fleet would add** (not implemented here) — more Kafka partitions and Core instances keyed by `hash(accountId)`; each partition owns a disjoint account set.
- **Local `N`** (e.g. 1k–10k via `MODE=load-slo`) validates **correctness and latency shape**, not capacity. Throughput at 150M would come from partition count and fleet size — not a bigger single-node Datomic on a dev machine.

---

## Suggested learning path

Six-step summary — for the full walkthrough (HTTP vs gRPC, load tuning, terminal-by-terminal commands, and success criteria), see the **[Learning guide](docs/learning-guide.md)**.

1. `make test` — domain + services without infra  
2. `make compose-up` + `./scripts/smoke-core.sh` — Core gRPC from the host  
3. Full lifecycle: `make compose-up` + `make run-sim`  
4. Gateway reads: mint JWT + curl `/v1/account`, `/v1/cards`  
5. Statements / payments / disputes: statement-close script + Gateway curls  
6. Telemetry + load: `make compose-up` + `./scripts/measure-slo.sh` + Jaeger/Prometheus  

## Project layout (high level)

Each Clojure module under `libs/`, `apps/ledger`, and `tools/` has its own `deps.edn`; the root `deps.edn` is a thin aggregator. `apps/gateway` is a standalone Node/NestJS project with its own `package.json`.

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
scripts/           # smoke, JWT mint, statement-close, load
otel/              # Collector + Prometheus configs
docker-compose.yml
```
