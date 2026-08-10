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
| `MODE` | `full` (`auth-only`, `expire`) |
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
