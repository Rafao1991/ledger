# Issuer Ledger — Implementation Roadmap

> Spec: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`  
> Updated: 2026-08-10

| Plan | Deliverable | Status | Branch / plan doc |
| ------ | ------------- | -------- | ------------------- |
| **01** Foundation + domain + auth hot path | Simulator → Kafka → Worker → Core → Datomic | **Done** (`main`) | `2026-08-09-issuer-ledger-plan-01-foundation-core.md` |
| **02** Clear / settle / expire + lifecycle async | Full auth lifecycle | **Done** (`main`) | `2026-08-10-issuer-ledger-plan-02-lifecycle.md` |
| **03** Public Gateway REST + OAuth | Customer reads; no public authorize | **Done** (`plan-03-gateway`) | `2026-08-10-issuer-ledger-plan-03-gateway.md` · acceptance `acceptance/plan-03-acceptance.md` |
| **04** Statements, payments, disputes | Billing cycle + ops review | **Done** (`plan-04-statements`) | `2026-08-10-issuer-ledger-plan-04-statements-payments-disputes.md` · design `../specs/2026-08-10-issuer-ledger-plan-04-design.md` · acceptance `acceptance/plan-04-acceptance.md` |
| **05** Telemetry, SLOs, load story | OTel + local load scenario | **Done** (`plan-05-telemetry`) | `2026-08-10-issuer-ledger-plan-05-telemetry.md` · design `../specs/2026-08-10-issuer-ledger-plan-05-design.md` · acceptance `acceptance/plan-05-acceptance.md` |

**Portfolio complete** — Plans 01–05 delivered. No Plan 06 unless added later.

**Acceptance Plan 01:** `.superpowers/docs/plans/acceptance/plan-01-acceptance.md`  
**Acceptance Plan 02:** `.superpowers/docs/plans/acceptance/plan-02-acceptance.md`  
**Acceptance Plan 03:** `.superpowers/docs/plans/acceptance/plan-03-acceptance.md`  
**Acceptance Plan 04:** `.superpowers/docs/plans/acceptance/plan-04-acceptance.md`  
**Acceptance Plan 05:** `.superpowers/docs/plans/acceptance/plan-05-acceptance.md`
