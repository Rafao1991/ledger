# Plan 04 acceptance

Branch: `plan-04-statements`  
Spec: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`  
Design: `.superpowers/docs/specs/2026-08-10-issuer-ledger-plan-04-design.md`  
Plan: `.superpowers/docs/plans/2026-08-10-issuer-ledger-plan-04-statements-payments-disputes.md`

## Scope delivered

Account-level **statement close** (async Kafka → worker → Core), **per-card payments**, and **dispute machine** (credit **only on accept**). Gateway gains first **sync write** routes (payments + disputes) plus statement/dispute reads. Gateway still **never** authorizes, clears, settles, expires, or closes statements publicly.

In scope: domain `decide-payment`, `decide-close-statement`, dispute transitions; FactStore statements/lines/disputes; Core HTTP payment/dispute/close + internal statement/dispute GETs; worker `ledger.statement.close.requested`; Gateway POST payments/disputes + ops review/accept/reject; `scripts/publish-statement-close.sh`; integration test payment→dispute→close→statements.

Locked choices: **Clear-only** disputes (auth must be cleared/settled; auth-target disputes out); close **anytime** (account `billingDay` stored, not enforced); **empty close** allowed; pending auths **excluded** from closed totals; `Idempotency-Key` → Core `event_id` on sync writes.

Out of scope (Plan 05+): per-card billing cycles, cron `billingDay`, OTel/load, pending list on statement body, Keycloak required.

## Automated tests

```bash
make test
# equivalent: clojure -X:test
```

**Observed (2026-08-10, local):**

```sh
clojure -X:test
Running tests in #{"test"}
SLF4J: Failed to load class "org.slf4j.impl.StaticMDCBinder".
SLF4J: Defaulting to no-operation MDCAdapter implementation.
SLF4J: See http://www.slf4j.org/codes.html#no_static_mdc_binder for further details.
SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
SLF4J: Defaulting to no-operation (NOP) logger implementation
SLF4J: See http://www.slf4j.org/codes.html#StaticLoggerBinder for further details.
Testing ledger.core.grpc-server-integration-test
Testing ledger.core.grpc-server-test
Testing ledger.core.service-test
Testing ledger.domain.auth-test
Testing ledger.domain.clear-test
Testing ledger.domain.dispute-test
Testing ledger.domain.expire-test
Testing ledger.domain.payment-test
Testing ledger.domain.projections-test
Testing ledger.domain.read-test
Testing ledger.domain.settle-test
Testing ledger.domain.statement-test
Testing ledger.gateway.auth-test
Testing ledger.gateway.authz-test
Testing ledger.gateway.handlers-test
Testing ledger.gateway.integration-test
Testing ledger.simulator.auth-publisher-test
Testing ledger.store.datomic-test
Testing ledger.store.memory-test
Testing ledger.worker.auth-consumer-test
Parse error topic=ledger.auth.requested offset=42: JSON error (expected null)
Ran 160 tests containing 531 assertions.
0 failures, 0 errors.
```

SLF4J NOP warnings benign. `Parse error … expected null` from worker parse-error test stdout.

Suites cover: payment/dispute/statement domain (amount bounds, clear-only open, accept credit, empty close, pending excluded, idempotent replay); store append/query for statements/disputes; Core HTTP close/payment/dispute commands; worker statement-close topic; Gateway sync writes with `Idempotency-Key`, ops authz on review/accept/reject, **404** on public close; Gateway↔Core integration (payment → dispute open → ops review/accept → Core close → statement list); Plan 01–03 paths still green.

## Manual curl (local)

```bash
make compose-up          # Kafka only; optional Keycloak profile not required
make run-core
make run-worker        # consumes ledger.statement.close.requested
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway

./scripts/smoke-core.sh  # seed + auth; apply-clear for clear_id
CUSTOMER_TOKEN=$(./scripts/mint-demo-jwt.sh)
OPS_TOKEN=$(JWT_SUB=ops-1 JWT_ACCOUNT_ID=a1 JWT_ROLES=ops ./scripts/mint-demo-jwt.sh)

# Async statement close (no Gateway route)
MODE=statement-close ./scripts/publish-statement-close.sh
# Worker logs CloseStatement ok … outcome=closed

# Customer payment (Idempotency-Key required)
curl -s -X POST http://localhost:8080/v1/payments \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-demo-1" \
  -d '{"card_id":"card-1","amount":200}'

# Customer open dispute — Clear only (clear_id must be cleared/settled)
curl -s -X POST http://localhost:8080/v1/disputes \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: dispute-open-1" \
  -d '{"card_id":"card-1","clear_id":"e-smoke-clear"}'

# Ops review → accept (customer gets 403 on review/accept/reject)
curl -s -X POST "http://localhost:8080/v1/disputes/{dispute_id}/review?account_id=a1" \
  -H "Authorization: Bearer $OPS_TOKEN" \
  -H "Idempotency-Key: dispute-review-1"

curl -s -X POST "http://localhost:8080/v1/disputes/{dispute_id}/accept?account_id=a1" \
  -H "Authorization: Bearer $OPS_TOKEN" \
  -H "Idempotency-Key: dispute-accept-1"

# Reads after close
curl -s http://localhost:8080/v1/statements -H "Authorization: Bearer $CUSTOMER_TOKEN"
curl -s http://localhost:8080/v1/disputes -H "Authorization: Bearer $CUSTOMER_TOKEN"

# Gateway must NOT close — expect 404
curl -s -X POST http://localhost:8080/v1/close-statement \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" -d '{}'
```

Plan 03 read curls (`/v1/me`, `/v1/cards`, `/v1/transactions`, etc.) remain valid.

## E2E smoke (compose)

**Not executed in Task 10 environment** — full `docker compose up` + multi-process smoke not run (same Kafka/compose constraint as Plans 01–03). Plan 04 paths verified by `ledger.gateway.integration-test` (ephemeral ports, Datomic mem) and domain/store/Core/worker unit suites.

When Docker available:

```bash
make compose-up
make run-core && make run-worker && make run-gateway
export GATEWAY_JWT_SECRET=dev-secret
./scripts/smoke-core.sh
MODE=statement-close ./scripts/publish-statement-close.sh
# curl flows above
```

## Auth / OAuth notes

| Item | Choice |
| ---- | ------ |
| Keycloak | **Optional** — `docker compose --profile oauth` commented; not required for acceptance |
| Demo tokens | HS256 via `GATEWAY_JWT_SECRET` + `scripts/mint-demo-jwt.sh` |
| Ops routes | JWT `roles` must include `ops`; customer **403** on review/accept/reject |
| Idempotency | `Idempotency-Key` header on sync Gateway writes → Core `event_id` |
| Core internal auth | Trust local/compose network; no mTLS between Gateway and Core |

## Known deviations from plan prose

| Plan / spec | Plan 04 actual |
| ------ | ------------ |
| Dispute target | **Clear only** — cleared enough; settle not required |
| Statement close calendar | **Anytime** close; `billingDay` stored but not enforced (cron Plan 05+) |
| Empty close | **Allowed** — distinct `eventId` with no activity → empty closed statement |
| Gateway close | **No public route** — async Kafka only; POST `/v1/close-statement` → **404** |
| OAuth / Keycloak | HS256 demo JWT sufficient; Keycloak optional |
| Core gRPC reads | Same as Plan 01–03: **HTTP JSON** on `:50051` |

## Deferred to later plans

- Plan 05: OTel, SLOs, load story, cron `billingDay` enforcement
- Per-card billing cycles
- Auth-target disputes
- Pending-auth listing on statement body
- Keycloak as real IdP (optional profile)
- Core↔Gateway network auth beyond trust-local
