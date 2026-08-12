# Plan 10 acceptance

Branch: `plan-10-outbox` (base commit `f43e0f8` before Task 5 docs commit)
Spec / design: `.superpowers/docs/specs/2026-08-11-issuer-ledger-plan-10-design.md`
Plan: `.superpowers/docs/plans/2026-08-11-issuer-ledger-plan-10-outbox.md`

## Scope delivered

**Transactional outbox** — each successful new mutating apply (except seed) enqueues an outbox row in the same store transaction; a separate publisher JVM drains pending rows to Kafka outcome topics.

In scope (Tasks 1–5):

- Store outbox schema + protocol (`enqueue`, `list-pending-outbox`, `mark-outbox-published!`) on memory and Datomic
- Service wiring: command → envelope topic + JSON payload; skip seed and prior-event short-circuit; declines enqueue
- Publisher: `ledger.outbox.publisher` poll/drain, fail-leave-pending, Kafka producer
- `make run-outbox` / `:outbox` alias with boot fail-loud Kafka + Datomic connect
- Smoke harness: `ledger.outbox.smoke`, `:outbox-smoke`, `./scripts/smoke-outbox.sh`
- READMEs, learning guides (EN/PT), and this acceptance note (Task 5)

## Automated tests

### `make test`

```bash
make test
```

**Observed (2026-08-11, local):**

```
==> libs/ledger-domain
Ran 56 tests containing 140 assertions.
0 failures, 0 errors.
==> libs/ledger-store
Ran 32 tests containing 125 assertions.
0 failures, 0 errors.
==> libs/ledger-telemetry
Ran 4 tests containing 11 assertions.
0 failures, 0 errors.
==> apps/ledger
Ran 62 tests containing 211 assertions.
0 failures, 0 errors.
==> tools/simulator
Ran 12 tests containing 28 assertions.
0 failures, 0 errors.
==> apps/gateway
Test Suites: 15 passed, 15 total
Tests:       60 passed, 60 total
```

**Combined total:** 166 Clojure tests / 515 assertions across 5 Clojure modules, plus 60 NestJS unit tests (15 suites). All green.

Per-module breakdown vs Plan 09 baseline:

| Module | Plan 09 | Plan 10 (final) |
| ------ | ------- | --------------- |
| `libs/ledger-domain` | 56 / 140 | 56 / 140 |
| `libs/ledger-store` | 24 / 106 | 32 / 125 |
| `libs/ledger-telemetry` | 4 / 11 | 4 / 11 |
| `apps/ledger` | 46 / 165 | 62 / 211 |
| `tools/simulator` | 12 / 28 | 12 / 28 |
| `apps/gateway` unit | 60 / 15 suites | 60 / 15 suites |

`libs/ledger-store` and `apps/ledger` count increases reflect outbox store/service/publisher/envelope tests.

SLF4J NOP warnings and OTel autoconfigure INFO lines are benign. `outbox publish failed … kafka down` and worker parse-error stdout are expected test output.

## Smoke

```bash
make compose-up
./scripts/smoke-outbox.sh
```

**Observed (2026-08-11, local):**

```
==> smoke-outbox (single-JVM apply + publish; requires make compose-up)
smoke-outbox ok eventId=smoke-outbox-555a0085-d91c-41de-9ae0-488086951058 topic=ledger.auth.outcome
```

Single JVM: memory store + real Kafka producer/consumer; Core not required.

## Known deviations from plan/brief prose

| Plan/brief text | Actual |
| ---------------- | ------ |
| Optional smoke script | Implemented as required Task 5 deliverable (`scripts/smoke-outbox.sh`) |
| Smoke may use gRPC seed+apply | Single-JVM harness calls `ledger.core.service` directly (memory store) — validates outbox enqueue + publish path without multi-JVM Datomic |
| Default `datomic:mem://` shared across JVMs | Documented warning — mem URI is process-local; multi-JVM drain needs same durable URI |

## Merge / push

Acceptance verification complete. Branch not merged or pushed — merge decision left to the user.

## Deferred

- Analytics consumer app (Plan 11)
- Outbox row GC / retention cleanup
- Exactly-once Kafka / transactional producer
- Durable Datomic URI in `docker-compose` for local multi-JVM Core + outbox demo
