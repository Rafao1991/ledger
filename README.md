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

## Plan 05 — Telemetry (stub)

Bring up the local stack, fetch the Java agent, and run services with OTLP export:

```bash
make compose-telemetry-up   # Collector, Jaeger :16686, Prometheus :9090
make fetch-otel-agent       # downloads tools/opentelemetry-javaagent.jar (gitignored)
make run-core-otel          # or run-worker-otel / run-gateway-otel
```

Full SLO table, load scenario (`MODE=load-slo`), and 150M scale narrative — see Plan 05 Task 8 / `plan-05-acceptance`.
