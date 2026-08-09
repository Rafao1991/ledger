# Plan 01 acceptance

Branch: `plan-01-foundation`  
Spec: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`  
Plan: `.superpowers/docs/plans/2026-08-09-issuer-ledger-plan-01-foundation-core.md`

## Scope delivered

Auth hot path: Simulator → Kafka (`ledger.auth.requested`) → Worker → Core → Datomic (`card/held` projection). Domain rules, idempotent `event-id`, per-account serialization, unit/integration tests.

Out of scope (Plans 02–05): gateway, OAuth, clear/settle, dispute, statement, payment, OTel.

## Automated tests

```bash
make test
# equivalent: clojure -X:test
```

**Observed (2026-08-09, local):**

```
SLF4J: Failed to load class "org.slf4j.impl.StaticMDCBinder".
SLF4J: Defaulting to no-operation MDCAdapter implementation.
SLF4J: See http://www.slf4j.org/codes.html#no_static_mdc_binder for further details.
SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
SLF4J: Defaulting to no-operation (NOP) logger implementation
SLF4J: See http://www.slf4j.org/codes.html#StaticLoggerBinder for further details.
clojure -X:test
Running tests in #{"test"}
Testing ledger.core.grpc-server-integration-test
Testing ledger.core.grpc-server-test
Testing ledger.core.service-test
Testing ledger.domain.auth-test
Testing ledger.domain.projections-test
Testing ledger.simulator.auth-publisher-test
Testing ledger.store.datomic-test
Testing ledger.store.memory-test
Testing ledger.worker.auth-consumer-test
Ran 21 tests containing 52 assertions.
0 failures, 0 errors.
```

SLF4J NOP warnings are benign (no binding on classpath).

Suites cover: projections, `decide-auth`, memory + Datomic stores (including idempotent append → `held = 1000`), Core service/HTTP JSON, worker parse/map, simulator JSON.

## E2E smoke (compose)

**Not executed in Task 10 environment** — `docker compose up` stalled pulling `bitnami/kafka:3.8` (>5 min, no container started). Run locally when Docker can pull images.

### Commands (four terminals)

```bash
make compose-up      # Kafka localhost:9092
make run-core        # HTTP JSON :50051, Datomic mem
make run-worker      # group ledger-worker → POST /v1/apply-auth
make run-sim         # seed + 10 auths to Kafka
```

Optional Core-only idempotency (no Kafka):

```bash
make run-core
./scripts/smoke-core.sh   # duplicate event_id → identical responses
```

### Expected held math (default simulator)

| Setting | Value |
|---------|-------|
| `COUNT` | 10 |
| `AMOUNT` | 100 |
| `CREDIT_LIMIT` | `max(3000, COUNT × AMOUNT)` → **3000** |
| Authorized total | 10 × 100 = **1000** |
| `card/held` after all auths | **1000** (materialized on card entity) |
| Available | 3000 − 1000 = **2000** |

Worker logs: 10 lines `ApplyAuth ok event=… outcome=authorized`.

If `COUNT × AMOUNT` exceeds `CREDIT_LIMIT`, later auths `declined` (`credit_limit`); held = sum of authorized amounts only.

### Idempotent redelivery

1. **Core direct:** `smoke-core.sh` posts same `event_id` twice → same JSON body; held unchanged after second call.
2. **Kafka path:** after `run-sim`, republish one message with the same `eventId` (console producer or second sim with fixed ids). Worker should log `ApplyAuth ok` with same outcome; held stays at prior total (no double `held-delta`).

Store tests (`memory_test`, `datomic_test`) already assert double `append-auth-result!` → `held = 1000`.

## Known deviations from plan prose

| Plan / spec | Plan 01 actual |
|-------------|----------------|
| gRPC Core sync API | Proto committed (`proto/ledger/v1/core.proto`); **HTTP JSON on :50051** until `protoc` stubs (`./scripts/gen-proto.sh`) |
| `com.datomic/dev-local` | **`com.datomic/local` 1.0.301** on Maven; tests use `datomic:mem://` |
| Worker → Core | HTTP POST (not gRPC client) matching HTTP Core |
| Datomic topology | `LEDGER_DATOMIC_URI` default `datomic:mem://ledger-core` (not dev-local transactor) |

## Follow-ups (not blocking Plan 01)

- **Worker batch offset commit:** consumer `commitSync` per record inside each poll batch; consider commit-after-batch ordering / efficiency (see SDD progress note Task 8).
- gRPC transport on Core when protoc available.
- DLQ / poison-message policy for worker non-2xx responses.
- Plans 02+: clear/settle, expire, gateway, OTel.
