# Issuer Ledger

Portfolio simulation of a credit-card **issuing bank** ledger.

Design: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`

## Plan 01 status

Auth hot path: Simulator → Kafka → Worker → Core (gRPC) → Datomic.

## Dev

```bash
make test
make compose-up
make run-core
make run-worker
make run-sim
```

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
