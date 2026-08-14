# Learning guide — Issuer Ledger

**English** · [Português](learning-guide.pt-BR.md)

This guide complements the [main README](../README.md) with step-by-step detail: when HTTP vs gRPC applies, how to tune load tests, and a hands-on path to explore the project from scratch.

> **Scope:** this is a **portfolio demo**, not a production-ready issuer. The walkthrough is for learning the domain and the laptop stack — not for deploying a bank. See [README → Scope](../README.md#scope-demo--portfolio-not-production-ready).

Each step proves **one thing**. Only move on when the current step clearly passes.

---

## HTTP vs gRPC — what actually runs?

**Short answer:** Core exposes **gRPC** on `:50052`. **Gateway → Core** and **tooling → Core** (`scripts/core-grpc.mjs`, Simulator seed) use gRPC. The Kafka consumer runs **in-process** inside the Core JVM and calls `ledger.core.service` directly — no separate Worker process, no HTTP-to-self. Client/Ops → Gateway remains **HTTP REST + JWT**.

### What runs today

| Path | Protocol | Why |
| ---- | -------- | --- |
| Client/Ops → **Gateway** (`:8080`) | **HTTP REST + JWT** | Demo API (reads, payments, disputes) |
| **Gateway** → **Core** (`:50052`) | **gRPC** | NestJS `ClientGrpc` + `ts-proto` stubs |
| **Simulator** / scripts → **Core** (seed) | **gRPC** | `LEDGER_CORE_GRPC_URL` / `scripts/core-grpc.mjs` |
| Simulator → **Kafka** | Kafka messages (JSON) | auth / clear / settle / expire / statement-close |
| **Kafka** → **Core** (async lifecycle) | **in-proc fn call** | Consumer thread in same JVM calls `ledger.core.service` |

When Core starts you should see *"Ledger Core gRPC on 0.0.0.0:50052"* and *"Kafka consumer started in-process (requires broker at KAFKA_BOOTSTRAP)"*. Start the stack with `make compose-up`; host clients use `localhost:50052`, `localhost:9092`, and `localhost:8080`.

### Where does gRPC fit?

1. **Canonical contract:** `proto/ledger/v1/core.proto` defines `service LedgerCore { rpc Seed… rpc ApplyAuth… }`.
2. **Runtime transport:** Core serves real gRPC on `LEDGER_CORE_GRPC_PORT` (default `50052`). Gateway, Simulator seed, smoke scripts, and e2e tests all use it.
3. **Codegen:** `./scripts/gen-proto.sh` (Java) and `apps/gateway` `npm run gen-proto` (TypeScript) generate stubs from the same proto.

**In day-to-day portfolio use:** async card-network events flow Kafka → Core in-proc consumer; sync reads/writes go Gateway HTTP → Core gRPC; seed/smoke use `node scripts/core-grpc.mjs`.

### Mental model

```text
Card network (auth/clear/settle)  →  Kafka  →  Core in-proc consumer  →  ledger.core.service
Client/ops (balance, statement)   →  Gateway HTTP JWT  →  Core gRPC
Tooling / seed                    →  Core gRPC (core-grpc.mjs)
```

HTTP-JSON Core on port `50051` was removed in Plan 09. There is no separate `run-worker`.

### Outbox (outcome topics)

Successful mutating applies (except seed) enqueue an outbox row in the same store transaction. The Outbox container (started with `make compose-up`) polls pending rows and publishes JSON to outcome topics (`ledger.auth.outcome`, `ledger.clear.outcome`, … — see [README §3](../README.md#3-outbox-outcome-topics)).

| Env | Default (Compose) | Purpose |
| --- | ------- | ------- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` from host | Broker |
| `LEDGER_DATOMIC_URI` | `datomic:dev://datomic:4334/ledger?password=datomic` | Shared with Core |
| `OUTBOX_POLL_MS` | `500` | Poll interval |

**Smoke:** `./scripts/smoke-outbox.sh` after `make compose-up` — single JVM (memory store + real Kafka); Core not required.

---

## How to tune load (lighter or heavier)

Two main profiles: light demo (`MODE=full`) and named SLO load (`MODE=load-slo` / `./scripts/run-load-slo.sh`).

### A) Simple demo (`make run-sim`)

Single account (`a1` / `card-1`). Useful variables:

| Variable | Default | Effect |
| -------- | ------- | ------ |
| `COUNT` | `10` | Auth cycles (+ clear + settle when `MODE=full`) |
| `AMOUNT` | `100` | Amount per auth (minor units; e.g. `100` = $1.00 if currency is USD) |
| `CLEAR_DELAY_MS` | `200` when `MODE=full` | Pause between auth → clear → settle |
| `RATE_PER_SEC` | *(empty = burst)* | When set, caps events per second |
| `MODE` | `full` | `auth-only` · `full` · `expire` · `statement-close` · `load-slo` |

Examples:

```bash
# Lighter
COUNT=3 AMOUNT=50 make run-sim

# Heavier on the same account
COUNT=50 RATE_PER_SEC=20 make run-sim

# Slower lifecycle (watch held → openBalance)
COUNT=5 CLEAR_DELAY_MS=1000 make run-sim
```

### B) SLO load (`./scripts/run-load-slo.sh` / `./scripts/measure-slo.sh`)

`run-load-slo.sh` sets `MODE=load-slo` and uses defaults aimed at local latency measurement (sanity: `100×5`). For the **named SLO run**, use `measure-slo.sh` — it seeds via **in-process gRPC** to Core, publishes, waits for drain, and writes `docs/slo-runs/YYYY-MM-DD.json`.

The publisher:

1. **Seeds** `ACCOUNTS` accounts (`slo-a1`…`slo-aN`, cards `card-1`…`card-N`) — gRPC to Core, not Kafka.
2. Plans `EVENTS_PER_ACCOUNT` cycles per account with virtual `auth-at < clear-at < settle-at`, sorts all events, and publishes mixed topics (Kafka key = `accountId`). Workers seek on retryable `auth-not-found` / `clear-not-found` so the partition is not skipped.
3. Total auths ≈ `ACCOUNTS × EVENTS_PER_ACCOUNT` (each `full` cycle also produces clear/settle Kafka messages).

- Retryable `:auth-not-found` / `:clear-not-found` are **not** stored; workers seek and re-apply.
- Apply **exceptions** seek; **JSON poison** still skips after `LEDGER_WORKER_POISON_SEEKS` (default 20).
- Blank Kafka `eventId` on clear/settle/expire/statement is **not** committed.

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `ACCOUNTS` | `100` | Accounts seeded in Core |
| `EVENTS_PER_ACCOUNT` | `5` | auth/clear/settle cycles per account (mixed timeline) |
| `AMOUNT` | `100` | Amount per auth |
| `LOAD_SLO_RNG_SEED` | unset | Optional long; same seed → same publish order |
| `CLEAR_LAG_MIN` / `CLEAR_LAG_MAX` | `0.05` / `0.40` | Virtual lag after auth (unitless) |
| `SETTLE_LAG_MIN` / `SETTLE_LAG_MAX` | `0.05` / `0.40` | Virtual lag after clear |
| `LEDGER_WORKER_RETRY_BACKOFF_MS` | `50` | Sleep after ingest seek |
| `SEED_PARALLELISM` | `8` | Concurrent gRPC seeds in `load-slo` |
| `RATE_PER_SEC` | optional | Throttle between events |
| `CURRENCY` | `BRL` | Currency code |

- `load-slo`: `LOG_EVERY` (default 1000); `CLEAR_LAG_MIN` may be `0`.

**Mental math:** volume ≈ `accounts × events`.

- Default: `100 × 5 = 500` auths.
- Heavier README example: `1000 × 5 = 5000` auths.
- **Named SLO workload:** `10000 × 50` (~1.5M Kafka messages) — heavy; start with defaults before scaling up.
- Honest laptop range: ~1k–10k accounts (validates correctness and latency *shape*, not production capacity). This load path is a **demo measurement**, not a prod-readiness test.

```bash
# Light (sanity check)
ACCOUNTS=10 EVENTS_PER_ACCOUNT=2 ./scripts/run-load-slo.sh

# Default
./scripts/run-load-slo.sh

# Named SLO measurement (after compose-up)
ACCOUNTS=10000 EVENTS_PER_ACCOUNT=50 ./scripts/measure-slo.sh

# Heavy publish-only
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh

# Heavy with throttle (easier on the machine)
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 RATE_PER_SEC=50 ./scripts/run-load-slo.sh

# Stretched lifecycle (useful with Jaeger)
ACCOUNTS=50 EVENTS_PER_ACCOUNT=3 CLEAR_DELAY_MS=100 ./scripts/run-load-slo.sh
```

`credit-limit` in `load-slo` auto-scales when needed: `max(3000, events_per_account × amount)` — avoids mid-run `declined` from limit exhaustion.

**Prerequisites:** `make compose-up` (Kafka on `localhost:9092`, Core on `localhost:50052`). Without Core, messages pile up in Kafka and events never apply.

---

## Step-by-step walkthrough

### Runtime path

| Path | Command | What runs |
| ---- | ------- | --------- |
| **Docker stack + host clients** | `make compose-up` | Kafka + Datomic + Core + Outbox + Gateway + Collector + Jaeger + Prometheus; host runs `make run-sim`, smoke scripts, and curl |

Host clients connect to published ports: `localhost:8080` (Gateway), `localhost:50052` (Core gRPC), `localhost:9092` (Kafka).

---

### Step 0 — Machine check

Confirm tools are installed:

```bash
java -version    # JDK 21+
clojure -version
docker --version
make --version
```

If Clojure is missing, install via the [official guide](https://clojure.org/guides/install_clojure). Nothing else will start without it.

---

### Step 1 — Domain without infra (`make test`)

**What it is:** unit tests for the ledger “brain” — auth, clear, settle, expire, projections, idempotency. **No** Kafka, **no** running Core.

```bash
cd /path/to/ledger
make test
```

**Success:** green test suite.

**What you learn:** `held` / `openBalance` / `available` formulas and “same `eventId` → same outcome”.

**If it fails:** stop here. This is not a Docker problem — domain logic or Clojure setup.

---

### Step 2 — Core gRPC from the host

**Goal:** Core running in Docker; you drive writes with `scripts/core-grpc.mjs` from the host.

```bash
make compose-up
```

Wait for Core container logs showing gRPC on `:50052`.

**Automated smoke:**

```bash
./scripts/smoke-core.sh
```

**Or manual:**

```bash
# 1) Create customer/account/card
node scripts/core-grpc.mjs seed --json \
  '{"customer_id":"c1","account_id":"a1","billing_day":5,"cards":[{"card_id":"card-1","credit_limit":3000,"last4":"4242","token":"t"}]}'

# 2) Authorize (1500 minor units)
node scripts/core-grpc.mjs apply-auth --json \
  '{"event_id":"e1","account_id":"a1","card_id":"card-1","amount":1500,"currency":"BRL","merchant_name":"Shop","auth_id":"e1"}'
```

**Success:** response with `outcome` like `authorized`.

**Extra experiment:** repeat the **same** `event_id` — you should get the same result (idempotency).

**What you learn:** Core = single writer; port `50052` = gRPC; snake_case JSON bodies aligned to proto.

---

### Step 3 — Kafka + Core + card lifecycle

Now the "network" sends events; Core's in-proc consumer applies them via `ledger.core.service`.

```bash
make compose-up
make run-sim
```

**What the sim does (`MODE=full` default):** seed Core via gRPC → publish auth to Kafka → (delay) clear → settle, ~10 times on the demo account.

**Watch Core logs:** lines like `ApplyAuth ok … outcome=authorized` (later you may see `declined` if `held` exceeds the limit).

**What you learn:**

```text
Simulator → Kafka topics → Core in-proc consumer → ledger.core.service → facts + projections
```

Gateway is **not** involved yet. Auth/clear/settle are **not** public routes.

**Tear down:**

```bash
make compose-down
```

---

### Step 4 — Gateway (what the “customer” sees)

Core (and seeded data) must exist. With `make compose-up`, Gateway is already running on `:8080`.

```bash
# Seed via sim or smoke-core first, then:
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)

curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/v1/cards -H "Authorization: Bearer $TOKEN"
# /v1/me needs JWT sub = seeded customer_id (sim-a1 after run-sim, c1 after smoke-core)
```

- Gateway JSON money fields are numbers. Demo JWT `exp` = 24h (`npm run mint-jwt`).

**Useful experiments:**

- No `Authorization` header → **401**
- `customer` token with a different `account_id` query → **403**
- `ops` token:

```bash
OPS_TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub ops-1 --account-id a1 --roles ops)
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $OPS_TOKEN"
```

**What you learn:** Gateway = JWT surface for customer/ops; **does not** expose `/v1/seed` or `/v1/apply-*`.

---

### Step 5 — Statements, payments, and disputes

You need a real **clear** (open balance). Best path: complete Step 3 with `MODE=full`, or smoke + manual apply on Core.

**Close statement (async — Kafka → Core in-proc consumer):**

```bash
# Stack running (make compose-up)
MODE=statement-close SKIP_SEED=true ./scripts/publish-statement-close.sh
```

Use `SKIP_SEED=true` when the account already has balances — seed of an existing `account-id` fails with gRPC `ALREADY_EXISTS`. Repeat `load-slo` / `measure-slo` on a persistent Datomic volume requires `make compose-down` (volumes) or new account ids.

**Payment and dispute (sync on Gateway):**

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

Replace `YOUR_CLEAR_ID` with a valid clear ID (from a `full` cycle or transaction listing).

**Dispute flow:** open → review (ops) → accept | reject. Ledger credit happens **only on accept**. Sync mutating routes require an `Idempotency-Key` header.

**What you learn:**

- Statement close = **async** path (Kafka)
- Payment/dispute = **sync** path (Gateway HTTP)
- Idempotency at the demo API edge

---

### Step 6 — Telemetry + load

**Goal:** see traces and metrics under named **demo** load — not pretend 150M customers on a laptop, and not a production SLO program.

Telemetry is already running after `make compose-up`. Start with the default sanity run, then use the named measurement script:

```bash
make compose-up

# Sanity (defaults 100×5)
./scripts/run-load-slo.sh

# Named SLO measurement (heavy: 10k×50 — only after sanity passes)
ACCOUNTS=10000 EVENTS_PER_ACCOUNT=50 ./scripts/measure-slo.sh
```

Seed happens via **in-process gRPC** to Core; Kafka carries auth/clear/settle after seed. Local ingest uses **4 partitions / 4 in-proc workers** keyed by `accountId`.

- **Do not expect** `10k×50` to pass every SLO on a laptop — see README for historical named-run results.
- `measure-slo`: Prometheus NaN at scrape → **MISS** unless `SLO_ALLOW_SIM_FALLBACK=1` (seed p95 only; uses simulator JSON).
- Set `SLO_HOST`, `SLO_DOCKER_VCPU`, `SLO_DOCKER_RAM_GIB` to record envelope metadata in `docs/slo-runs/*.json`.

**UIs:**

| Tool | URL |
| ---- | --- |
| Jaeger | <http://localhost:16686> |
| Prometheus | <http://localhost:9090> |

Look for services `ledger-core`, `ledger-gateway`, and ideally `ledger-outbox` after drain.

See PromQL examples in the [main README](../README.md#7-telemetry--load) (`ledger_core_apply_duration_seconds`, `ledger_gateway_requests_total`, etc.).

**Warning:** `make compose-down` tears down the **entire** compose project (including Datomic and Kafka volumes). Kafka logs use the `kafka-data` volume (`log.dirs=/var/lib/kafka/data`, 12h retention). A 1M-cycle run grows Datomic H2 (~22 GiB) on the Docker VM disk (~32 GiB).

**What you learn:** honest local demo SLOs; the 150M story is a partition-by-`accountId` **thought-exercise**, not a claim this stack is production-ready.

---

## Mental map (summary)

```text
1. make test           → pure domain brain
2. compose-up + smoke  → gRPC writer, idempotency
3. compose-up + sim    → async card network (in-proc consumer)
4. Gateway + JWT       → demo read/sync-write API
5. statement/pay/disp  → async vs sync on the same Core
6. otel + measure-slo → observe under local N accounts
```

**gRPC:** read `proto/ledger/v1/core.proto` and run `gen-proto.sh` after the walkthrough feels solid — it is the wire protocol for Gateway, tooling, and Simulator seed; Kafka lifecycle uses direct service calls inside Core.

---

[← Back to main README](../README.md)
