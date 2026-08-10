# Issuer Ledger — Implementation Roadmap

> Spec: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`  
> Updated: 2026-08-10

| Plan | Deliverable | Status | Branch / plan doc |
| ------ | ------------- | -------- | ------------------- |
| **01** Foundation + domain + auth hot path | Simulator → Kafka → Worker → Core → Datomic | **Done** (merged to `main`) | `2026-08-09-issuer-ledger-plan-01-foundation-core.md` |
| **02** Clear / settle / expire + lifecycle async | Full auth lifecycle | **Done** | branch `plan-02-lifecycle` · `2026-08-10-issuer-ledger-plan-02-lifecycle.md` |
| **03** Public Gateway REST + OAuth | Customer reads; no public authorize | **Next** | — |
| **04** Statements, payments, disputes | Billing cycle + ops review | Pending | — |
| **05** Telemetry, SLOs, load story | OTel + local load scenario | Pending | — |

**Execute Plan 03:** (plan doc TBD — gateway + OAuth per spec)
