# Plan 02 acceptance

Branch: `plan-02-lifecycle`  
Spec: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`  
Plan: `.superpowers/docs/plans/2026-08-10-issuer-ledger-plan-02-lifecycle.md`

## Scope delivered

Lifecycle after auth: **full clear → settle** and **auth expire (TTL release)** through domain → FactStore (memory + Datomic) → Core HTTP JSON → Kafka worker (four topics) → simulator (`MODE=full|auth-only|expire`).

In scope: `decide-clear`, `decide-settle`, `decide-expire`; idempotent `event-id`; per-account serialization; `POST /v1/apply-clear`, `/v1/apply-settle`, `/v1/apply-expire`; worker dispatch by topic; simulator lifecycle publish.

Out of scope (Plans 03–05): gateway, OAuth, statements, disputes, payments, OTel, auth TTL cron daemon.

## Automated tests

```bash
make test
# equivalent: clojure -X:test
```

**Observed (2026-08-10, local):**

```sh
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
Testing ledger.domain.clear-test
Testing ledger.domain.expire-test
Testing ledger.domain.projections-test
Testing ledger.domain.settle-test
Testing ledger.simulator.auth-publisher-test
Testing ledger.store.datomic-test
Testing ledger.store.memory-test
Testing ledger.worker.auth-consumer-test
Parse error topic=ledger.auth.requested offset=42: JSON error (expected null)
Ran 64 tests containing 186 assertions.
0 failures, 0 errors.
```

SLF4J NOP warnings are benign. `Parse error … expected null` is from worker parse-error test output.

Suites cover: domain clear/settle/expire decisions; store lifecycle append + idempotency; Core service/HTTP (auth→clear→settle, expire, rejected reasons); worker parsers/topic map/lifecycle outcomes; simulator JSON builders and `MODE` actions; Plan 01 auth path unchanged.

## E2E smoke (compose)

**Not executed in Task 10 environment** — `docker compose up` not run (same constraint as Plan 01 acceptance; Kafka image pull / compose stack unverified here). Run locally when Docker can pull images.

### Commands (four terminals)

```bash
make compose-up      # Kafka localhost:9092
make run-core        # HTTP JSON :50051, Datomic mem
make run-worker      # auth + clear + settle + expire topics → Core
make run-sim         # MODE=full (default): auth → clear → settle per event
```

`MODE=expire` — auth then expire (held released). `MODE=auth-only` — Plan 01 behavior (no lifecycle topics).

Optional Core-only lifecycle (no Kafka):

```bash
make run-core
./scripts/smoke-core.sh   # seed → auth (idempotent) → clear → settle
```

### Balance math

**Per authorized auth amount A (single auth lifecycle):**

| Stage | held | openBalance |
| ------ | ---- | ----------- |
| after auth | A | 0 |
| after clear | 0 | A |
| after settle | 0 | A (unchanged) |

**Expire (open auth only):** held decreases by A; openBalance unchanged (0).

**Default simulator (`MODE=full`, `COUNT=10`, `AMOUNT=100`, `CREDIT_LIMIT=3000`):**

| Metric | Value |
| ------ | ----- |
| Authorized total | 10 × 100 = **1000** |
| After full cycle (all authorized) | held **0**, openBalance **1000** |
| Available after full cycle | 3000 − 0 = **3000** |

Worker logs (per auth): `ApplyAuth ok … outcome=authorized`, then clear/settle publish lines from simulator; worker `ApplyClear` / `ApplySettle` ok (or `rejected` on replay).

`MODE=auth-only`: final held **1000**, openBalance **0** (Plan 01).  
`MODE=expire`: final held **0**, openBalance **0**.

### Idempotent redelivery

1. **Core direct:** `smoke-core.sh` duplicate `event_id` on auth → identical JSON; clear/settle use distinct `event_id`s; replay same clear/settle `event_id` → prior outcome, balances unchanged.
2. **Kafka path:** republish same `eventId` on any lifecycle topic; worker commits offset on `cleared|settled|expired|rejected`; no double projection deltas.

Store tests assert double append on lifecycle events returns prior result without extra held/open-balance change.

## Known deviations from plan prose

| Plan / spec | Plan 02 actual |
| ------ | ------------ |
| gRPC Core sync API | Proto updated (`apply_clear`, `apply_settle`, `apply_expire`); **HTTP JSON on :50051** until `protoc` stubs |
| Void | **Expire only**; void deferred to same codepath later |
| Auth TTL scheduler | **No daemon**; simulator `MODE=expire` or manual expire events |
| StatementCloseRequested | **Plan 04** |
| Worker file naming | Extended `auth_consumer.clj` (not separate `lifecycle_consumer.clj`) |
| Lifecycle business fail | `:rejected` + reason keyword (not auth `:declined`) |

## Deferred to later plans

- Plan 03: public gateway REST + OAuth
- Plan 04: statements, payments, disputes, `StatementCloseRequested`
- Plan 05: OTel, SLOs, load story
- gRPC transport on Core/worker when `protoc` available
- DLQ / poison-message policy for worker non-2xx
