# Learning guide — Issuer Ledger

**English** · [Português](learning-guide.pt-BR.md)

This guide complements the [main README](../README.md) with step-by-step detail: when HTTP vs gRPC applies, how to tune load tests, and a hands-on path to explore the project from scratch.

Each step proves **one thing**. Only move on when the current step clearly passes.

---

## HTTP vs gRPC — what actually runs?

**Short answer:** Core exposes **gRPC** on `:50052`. **Gateway → Core** and **tooling → Core** (`scripts/core-grpc.mjs`, Simulator seed) use gRPC. The Kafka consumer runs **in-process** inside the Core JVM and calls `ledger.core.service` directly — no separate Worker process, no HTTP-to-self. Client/Ops → Gateway remains **HTTP REST + JWT**.

### What runs today

| Path | Protocol | Why |
| ---- | -------- | --- |
| Client/Ops → **Gateway** (`:8080`) | **HTTP REST + JWT** | Public API (reads, payments, disputes) |
| **Gateway** → **Core** (`:50052`) | **gRPC** | NestJS `ClientGrpc` + `ts-proto` stubs |
| **Simulator** / scripts → **Core** (seed) | **gRPC** | `LEDGER_CORE_GRPC_URL` / `scripts/core-grpc.mjs` |
| Simulator → **Kafka** | Kafka messages (JSON) | auth / clear / settle / expire / statement-close |
| **Kafka** → **Core** (async lifecycle) | **in-proc fn call** | Consumer thread in same JVM calls `ledger.core.service` |

When Core starts you should see *"Ledger Core gRPC on 0.0.0.0:50052"* and *"Kafka consumer started in-process (requires broker at KAFKA_BOOTSTRAP)"*. For host Core, bring infra up with `make compose-infra` before `make run-core` (or use `make compose-up` if the full demo stack is already running).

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

Successful mutating applies (except seed) enqueue an outbox row in the same store transaction. A separate JVM (`make run-outbox`) polls pending rows and publishes JSON to outcome topics (`ledger.auth.outcome`, `ledger.clear.outcome`, … — see [README §3](../README.md#3-outbox-outcome-topics)).

| Env | Default | Purpose |
| --- | ------- | ------- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Broker (required) |
| `LEDGER_DATOMIC_URI` | `datomic:mem://ledger-outbox` | Must match Core for multi-JVM drain |
| `OUTBOX_POLL_MS` | `500` | Poll interval |

**Warning:** `datomic:mem://` is process-local — Core and outbox need the same **durable** URI when run as separate processes.

**Smoke:** `./scripts/smoke-outbox.sh` after `make compose-infra` — single JVM (memory store + real Kafka); Core not required.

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

### B) SLO load (`./scripts/run-load-slo.sh`)

The script sets `MODE=load-slo` and uses defaults aimed at local latency measurement. The publisher:

1. **Seeds** `ACCOUNTS` accounts (`slo-a1`…`slo-aN`, cards `card-1`…`card-N`).
2. Per account, publishes `EVENTS_PER_ACCOUNT` **auth → clear → settle** bursts.
3. Total auths ≈ `ACCOUNTS × EVENTS_PER_ACCOUNT` (each `full` cycle also produces clear/settle Kafka messages).

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `ACCOUNTS` | `100` | Accounts seeded in Core |
| `EVENTS_PER_ACCOUNT` | `5` | auth→clear→settle cycles per account |
| `AMOUNT` | `100` | Amount per auth |
| `CLEAR_DELAY_MS` | `0` in the script | Delay in the lifecycle (`0` = tightest) |
| `RATE_PER_SEC` | optional | Throttle between events |
| `CURRENCY` | `BRL` | Currency code |

**Mental math:** volume ≈ `accounts × events`.

- Default: `100 × 5 = 500` auths.
- Heavier README example: `1000 × 5 = 5000` auths.
- Honest laptop range: ~1k–10k accounts (validates correctness and latency *shape*, not production capacity).

```bash
# Light (sanity check)
ACCOUNTS=10 EVENTS_PER_ACCOUNT=2 ./scripts/run-load-slo.sh

# Default
./scripts/run-load-slo.sh

# Heavy
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh

# Heavy with throttle (easier on the machine)
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 RATE_PER_SEC=50 ./scripts/run-load-slo.sh

# Stretched lifecycle (useful with Jaeger)
ACCOUNTS=50 EVENTS_PER_ACCOUNT=3 CLEAR_DELAY_MS=100 ./scripts/run-load-slo.sh
```

`credit-limit` in `load-slo` auto-scales when needed: `max(3000, events_per_account × amount)` — avoids mid-run `declined` from limit exhaustion.

**Prerequisites:** Kafka + Core running (`make compose-up` for the full demo stack, or `make compose-infra` then `make run-core` on the host). For SLO measurement, also use `compose-telemetry-up` and `run-core-otel`. Without Core, messages pile up in Kafka and events never apply.

---

## Step-by-step walkthrough

### Compose vs host — which path?

| Path | Command | What runs | When to use |
| ---- | ------- | --------- | ----------- |
| **Demo stack** | `make compose-up` | Kafka + Datomic + Core + Outbox + Gateway (shared `datomic:dev://datomic:4334/ledger?password=datomic`) | Fastest end-to-end demo; optional `make run-sim` from host |
| **Infra only** | `make compose-infra` | Kafka + Datomic | Host `make run-core` / `run-outbox` / `run-gateway` with hot reload |

**Breaking change:** `make compose-up` no longer starts Kafka alone — use `make compose-infra` for the old Kafka-only workflow.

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

### Step 2 — Core only (gRPC by hand)

**Goal:** Core alone; you drive writes with `scripts/core-grpc.mjs`.

**Terminal 1:**

```bash
make compose-infra    # Kafka required before host Core
make run-core
```

Wait for the log showing Core gRPC on `:50052`.

**Terminal 2 — automated smoke:**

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

**Option A — full demo stack (Compose):**

```bash
make compose-up
make run-sim
```

**Option B — host Core (infra only):**

```bash
# Terminal 1
make compose-infra

# Terminal 2
make run-core

# Terminal 3
make run-sim
```

**What the sim does (`MODE=full` default):** seed Core via gRPC → publish auth to Kafka → (delay) clear → settle, ~10 times on the demo account.

**Watch Core logs:** lines like `ApplyAuth ok … outcome=authorized` (later you may see `declined` if `held` exceeds the limit).

**What you learn:**

```text
Simulator → Kafka topics → Core in-proc consumer → ledger.core.service → facts + projections
```

Gateway is **not** involved yet. Auth/clear/settle are **not** public routes.

**Tear down infra:**

```bash
make compose-down
```

---

### Step 4 — Gateway (what the “customer” sees)

Core (and seeded data) must exist. With `make compose-up`, Gateway is already running on `:8080`. For host dev, start Gateway manually.

```bash
# If using compose-up — skip run-core/run-gateway; seed via sim or smoke-core first

# Host path — Core (if not already running)
make compose-infra
make run-core

# Host path — Gateway
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway

# Token and reads (works for both paths after seed or run-sim)
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)

curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/v1/cards -H "Authorization: Bearer $TOKEN"
# /v1/me needs JWT sub = seeded customer_id (sim-a1 after run-sim, c1 after smoke-core)
```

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
# Core + Kafka running
MODE=statement-close SKIP_SEED=true ./scripts/publish-statement-close.sh
```

Use `SKIP_SEED=true` when the account already has balances — reseeding resets projections.

**Payment and dispute (sync on Gateway):**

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

Replace `YOUR_CLEAR_ID` with a valid clear ID (from a `full` cycle or transaction listing).

**Dispute flow:** open → review (ops) → accept | reject. Ledger credit happens **only on accept**. Sync mutating routes require an `Idempotency-Key` header.

**What you learn:**

- Statement close = **async** path (Kafka)
- Payment/dispute = **sync** path (Gateway HTTP)
- Idempotency at the public API edge

---

### Step 6 — Telemetry + load (optional, heavier)

**Goal:** see traces and metrics under named load — not pretend 150M customers on a laptop.

```bash
make compose-telemetry-up   # Kafka + Collector + Jaeger + Prometheus
make fetch-otel-agent

# Terminal 1 — Core (Java agent; in-proc Kafka consumer included)
make run-core-otel

# Terminal 2 — Gateway (Node OTel SDK, not Java agent)
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway-otel

# Load (start light)
ACCOUNTS=10 EVENTS_PER_ACCOUNT=2 ./scripts/run-load-slo.sh

# Then ramp up
ACCOUNTS=100 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh
```

**UIs:**

| Tool | URL |
| ---- | --- |
| Jaeger | <http://localhost:16686> |
| Prometheus | <http://localhost:9090> |

See PromQL examples in the [main README](../README.md#7-telemetry--load-optional) (`ledger_core_apply_duration_seconds`, `ledger_gateway_requests_total`, etc.).

**Warning:** `make compose-telemetry-down` tears down the **entire** compose project (including Kafka, with volumes).

**What you learn:** honest local SLOs; scale narrative is partition by `accountId`, not “bigger Datomic on a dev machine”.

---

## Mental map (summary)

```text
1. make test           → pure domain brain
2. Core + core-grpc    → gRPC writer, idempotency
3. Kafka+Core+sim      → async card network (in-proc consumer)
4. Gateway + JWT       → public read/sync-write API
5. statement/pay/disp  → async vs sync on the same Core
6. otel + load-slo     → observe under local N accounts
```

**gRPC:** read `proto/ledger/v1/core.proto` and run `gen-proto.sh` after the walkthrough feels solid — it is the wire protocol for Gateway, tooling, and Simulator seed; Kafka lifecycle uses direct service calls inside Core.

---

[← Back to main README](../README.md)
