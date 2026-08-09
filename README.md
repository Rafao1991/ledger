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
