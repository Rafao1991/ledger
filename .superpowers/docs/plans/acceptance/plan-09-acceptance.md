# Plan 09 acceptance

Branch: `plan-09-worker-fold-in` (off `split-services`, base commit `c6a0d41` before Task 7 docs commit)
Spec / design: Worker fold-in + retire HTTP-JSON Core
Plan: `.superpowers/docs/plans/2026-08-11-issuer-ledger-plan-09-worker-fold-in.md`

## Scope delivered

**Single JVM Core** — gRPC on `:50052` plus an in-process Kafka consumer that calls `ledger.core.service` directly (no HTTP-to-self, no separate Worker process). HTTP-JSON Core (`ledger.core.grpc-server`, `LEDGER_CORE_PORT`, `CORE_URL`) deleted. Tooling migrated to `scripts/core-grpc.mjs` + `LEDGER_CORE_GRPC_URL`. Simulator seed uses gRPC. Gateway e2e spawns Core with Kafka required. `make run-worker` / `run-worker-otel` and `:worker` alias removed.

In scope (Tasks 1–7):

- Worker → `ledger.core.service` direct calls with business-outcome commit semantics preserved
- `ledger.core.main` starts gRPC server and Kafka consumer in one process
- `scripts/core-grpc.mjs` shared Node gRPC CLI for seed/smoke/scripts
- Simulator, smoke, publish scripts, Gateway e2e migrated off HTTP
- `ledger.core.grpc-server` and HTTP tests deleted
- READMEs, learning guides, and this acceptance note (Task 7)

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
Ran 24 tests containing 106 assertions.
0 failures, 0 errors.
==> libs/ledger-telemetry
Ran 4 tests containing 11 assertions.
0 failures, 0 errors.
==> apps/ledger
Ran 46 tests containing 165 assertions.
0 failures, 0 errors.
==> tools/simulator
Ran 12 tests containing 28 assertions.
0 failures, 0 errors.
==> apps/gateway
Test Suites: 15 passed, 15 total
Tests:       60 passed, 60 total
```

```bash
cd apps/gateway && npm run test:e2e
```

```
Test Suites: 1 passed, 1 total
Tests:       5 passed, 5 total
```

**Combined total:** 142 Clojure tests / 450 assertions across 5 Clojure modules, plus 60 NestJS unit tests (15 suites) and 5 NestJS e2e tests (1 suite). All green.

Per-module breakdown vs Plan 08 baseline:

| Module | Plan 08 | Plan 09 (final) |
| ------ | ------- | --------------- |
| `libs/ledger-domain` | 56 / 140 | 56 / 140 |
| `libs/ledger-store` | 24 / 106 | 24 / 106 |
| `libs/ledger-telemetry` | 4 / 11 | 4 / 11 |
| `apps/ledger` | 62 / 289 | 46 / 165 |
| `tools/simulator` | 12 / 28 | 12 / 28 |
| `apps/gateway` unit | 60 / 15 suites | 60 / 15 suites |
| `apps/gateway` e2e | 5 / 1 suite | 5 / 1 suite |

`apps/ledger` count drop reflects deletion of HTTP-JSON transport tests (`grpc-server-test` and related); gRPC-native server and in-proc consumer tests remain green.

SLF4J NOP warnings and OTel autoconfigure INFO lines are benign. `Parse error … expected null` from the worker parse-error test stdout is expected test output.

## Cutover confirmations

| Item | Status |
| ---- | ------ |
| HTTP-JSON Core (`ledger.core.grpc-server`) deleted | Yes — no `grpc-server` namespace in tree |
| `LEDGER_CORE_PORT` / `CORE_URL` removed from runtime | Yes — only docs/history references remain |
| `make run-worker` / `run-worker-otel` removed | Yes — not in `Makefile` |
| Core = gRPC `:50052` + in-proc consumer | Yes — `ledger.core.main` |
| Kafka required for `make run-core` and e2e | Yes — consumer always on; e2e boots Core with broker |

## Kafka-required note

`make compose-up` (or equivalent broker at `KAFKA_BOOTSTRAP`, default `localhost:9092`) is required **before** `make run-core`. The in-proc consumer starts on boot; Gateway e2e likewise expects Kafka. Offline `make test` does not need Kafka.

## Known deviations from plan/brief prose

| Plan/brief text | Actual |
| ---------------- | ------ |
| Brief Step 5 says "Stop and ask user whether to commit" | User approved commit-per-task for Task 7 in controller prompt — committed at end of Task 7. |
| OTel metric names `ledger_worker_*` | Unchanged — consumer logic still in `ledger.worker.*` namespaces; metric prefix not renamed in this plan. |
| `scripts/mint-demo-jwt.sh` / root `:mint-jwt` alias | Left as-is from Plan 08 — learning guides now prefer `npm run mint-jwt`; script is latent fallback, not exercised by `make test`. |
| Plan 08 acceptance "Deferred: Worker/Simulator cutover to gRPC" | Resolved by Plan 09 — Simulator and tooling now gRPC; Worker is in-proc. |

## Merge / push

Acceptance verification complete. Branch not merged or pushed — merge decision left to the user (see Task 7 report).

## Deferred

- Gateway OTel Node SDK (`run-gateway-otel` still prints deferral message).
- Cleanup of dead `:mint-jwt` / `mint-demo-jwt.sh` paths (optional follow-up).
- Outbox pattern, Analytics service (future plans).
