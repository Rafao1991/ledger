# Issuer Ledger Platform — System Design Snapshot

**Status:** Design locked (logical). Stack choices deferred except where named as portfolio candidates.  
**Date:** 2026-08-09  
**Audience:** Portfolio / whiteboard / README architecture story  

---

## 1. Problem & scope brief

### Problem

Simulate a **credit-card issuing bank**: customers hold cards, the bank authorizes/clears/settles spend, produces billing-cycle statements, accepts payments, and handles disputes with ledger adjustments.

### Users / personas

| Actor | Role |
| ------- | ------ |
| **Customer** | Cardholder: view account/cards, transactions, statements; open disputes; pay card balance |
| **Ops** | Bank operator role: move disputes to review; accept/reject |
| **Traffic Simulator** | In-platform load/demo producer of auth/clear/settle (and related) events |
| **Service clients** | Machine identity for internal command API / enqueue |

### Success (MVP)

- End-to-end issuer loop: **auth → clear (full) → settle**, statements by billing cycle, payment per card, dispute with credit **only on accept**
- Public REST gateway with OAuth (customer + ops roles)
- Async hot path for transaction lifecycle; sync path for customer/ops commands
- Multi-piece local orchestration (compose)
- Observability with a small, honest set of SLOs
- Scale story for **~150M customers**: partition and load-test design; local runs use feasible volume

### Explicit non-goals (MVP)

- Real card networks, acquirers, or PCI production controls
- Real payment rails (PIX/boleto/etc.)
- Interest, minimum payment, delinquency products
- Multi-account per customer
- Partial clear / over-capture
- Provisional dispute credit on open
- FAANG multi-region / full SRE platform

### Portfolio narrative (what to show)

Clear **domain invariants** + **sync vs async boundaries** + **idempotent ingest** + **time-friendly fact ledger** (Datomic as intended store) + **honest scale/load story** — not a zoo of trendy boxes.

### Named implementation candidates (not locked as “the design”)

| Logical piece | Candidate |
| --------------- | ----------- |
| Fact / account store | Datomic |
| Async queue | Kafka (or equivalent log/queue) |
| Sync Gateway/Worker ↔ Core | gRPC (or HTTP/JSON internal) |
| Local orchestration | Docker Compose |
| Public API | REST + OAuth |

Logical design must remain valid if candidates change.

---

## 2. System context

**Simulator sits inside the system boundary** (compose = full demo platform).

```mermaid
flowchart TB
  subgraph actors [People]
    Customer
    Ops
  end

  subgraph platform [Issuer Ledger Platform]
    GW[Public Gateway]
    Core[Ledger Core]
    Worker[Ingest Worker]
    Sim[Traffic Simulator]
    Q[Async Queue]
    Store[(Fact Store)]
  end

  IdP[Identity Provider]
  Tel[Telemetry backend]

  Customer -->|OAuth + HTTPS| GW
  Ops -->|OAuth + HTTPS| GW
  Customer -.-> IdP
  Ops -.-> IdP
  GW -->|validate token| IdP
  GW -->|sync commands/queries| Core
  Sim -->|publish events| Q
  Sim -->|service auth / seed| Core
  Q --> Worker
  Worker -->|sync apply| Core
  Core --> Store
  GW --> Tel
  Core --> Tel
  Worker --> Tel
  Sim --> Tel
```

### Inbound

- Customer/Ops → Public Gateway (REST, OAuth)
- Simulator / internal producers → Async Queue (+ optional Internal Command API)

### Outbound

- Gateway → Identity Provider (token validation)
- All processes → Telemetry backend

### Trust boundary

Public edge = Gateway. Internal sync and queue traffic = private network / service auth in local compose.

---

## 3. Container diagram (logical pieces)

| Container | One job | Owns | Talks to | Why separate |
| ----------- | --------- | ------ | ---------- | -------------- |
| **Public Gateway** | HTTP edge, OAuth, rate limit, DTO mapping | No domain state | IdP; Ledger Core (sync) | Keep public surface away from invariants |
| **Ledger Core** | Domain decisions, invariants, queries, projections update | Account/card/facts/statements/disputes | Fact Store; callers sync | **Single writer** of ledger truth |
| **Ingest Worker** | Consume queue, idempotent apply, retries/DLQ | Consumer offsets / dedupe aids | Queue; Core (sync) | Isolate at-least-once failure from API |
| **Traffic Simulator** | Generate lifecycle events + load scenarios | Scenario config | Queue; Core (seed/internal) | Demo + scale tests without public authorize |
| **Async Queue** | Buffer hot-path events | In-flight messages | Simulator, internal producers, Worker | Decouple producers; absorb spikes |
| **Fact Store** | Durable facts (+ projections as needed) | Ledger data | Core | Candidate: Datomic (immutable facts / time) |
| **Identity Provider** | Issue/validate tokens | Users & clients | Gateway | OAuth |
| **Telemetry** | Metrics, logs, traces, alerts | Telemetry data | All app processes | SLO/SLA story |

```mermaid
flowchart LR
  Cust[Customer / Ops] --> GW[Public Gateway]
  IdP[IdP] -.-> GW
  GW -->|sync| Core[Ledger Core]
  Sim[Traffic Simulator] --> Q[Async Queue]
  Sim -->|service auth| Core
  Q --> W[Ingest Worker]
  W -->|sync apply| Core
  Core --> Store[(Fact Store)]
```

### Sync vs async

| Path | Mode |
| ------ | ------ |
| Auth / Clear / Settle / Auth expire / Statement close | **Async** (queue → worker → core) |
| Statements, transactions, disputes, payments, card/account reads | **Sync** (gateway → core) |
| Dispute review / accept / reject | **Sync** (ops via gateway → core) |

**Rule:** Public gateway **never** authorizes, clears, or settles purchases.

---

## 4. Core sequence flows

### 4.1 Authorization (happy + decline + idempotent redelivery)

```mermaid
sequenceDiagram
  participant Sim as Traffic Simulator
  participant Q as Async Queue
  participant W as Ingest Worker
  participant Core as Ledger Core
  participant Store as Fact Store

  Sim->>Q: AuthRequested(eventId, accountId, cardId, amount, ...)
  Q->>W: deliver
  W->>Core: ApplyAuth (idempotent by eventId)
  Core->>Store: load card projections
  alt available[card] >= amount and card/account active
    Core->>Store: append authorized + increase held
    Core-->>W: Authorized
  else
    Core->>Store: append declined(reason)
    Core-->>W: Declined
  end
  Note over W: Ack only after durable apply; redelivery → same result
```

Clear/Settle follow the same pattern with stricter preconditions (see domain).

### 4.2 Dispute (with `under_review`)

```mermaid
sequenceDiagram
  participant Cust as Customer
  participant GW as Public Gateway
  participant Core as Ledger Core
  participant Ops as Ops
  participant Store as Fact Store

  Cust->>GW: POST /disputes
  GW->>Core: OpenDispute
  Core->>Store: status=open (no credit)
  Core-->>Cust: disputeId

  Ops->>GW: POST /disputes/{id}/review
  GW->>Core: StartDisputeReview
  Core->>Store: status=under_review

  alt accept
    Ops->>GW: POST /disputes/{id}/accept
    GW->>Core: AcceptDispute
    Core->>Store: accepted + dispute_credit (idempotent)
  else reject
    Ops->>GW: POST /disputes/{id}/reject
    GW->>Core: RejectDispute
    Core->>Store: rejected (no credit)
  end
```

### 4.3 Statement + payment

1. On account `billingDay`, `StatementCloseRequested` → Worker/Core closes open period → statement `closed` with immutable line snapshot.
2. Customer lists/gets statements via gateway.
3. Customer `POST /payments` with `{ cardId, amount }` where `amount ≤ openBalance[card]`.

Open authorizations appear as **pending** and are **excluded** from closed statement totals.

---

## 5. Domain sketch

### Structure

- **1 Customer → 1 Account → N Cards**
- **Credit limit, held, open balance, available: per Card**
- **Billing cycle / Statement: per Account** (lines carry `cardId`)
- Lifecycle: **authorized | declined → cleared (full amount only) → settled**; auth **TTL** → expired; void allowed while authorized
- Money: **integer minor units** + currency (`BRL` MVP)
- Canonical transaction id for API: **`authId`** (timeline embeds clear/settle)

### Formulas (per card `c`)

```txt
held[c]        = Σ amounts of open authorizations on c
openBalance[c] = Σ clears(c) − Σ dispute_credits(c) − Σ payments(c)
available[c]   = creditLimit[c] − held[c] − openBalance[c]
```

Settlement does **not** change `available` / `openBalance` (reconciliation/status only).

### State machines

**Authorization:** `→ authorized | declined`; `authorized → cleared | voided | expired`  
**Clear / Settlement:** cleared → settled (1:1)  
**Dispute:** `open → under_review → accepted | rejected`  
**Statement:** `open → closed` (closed immutable)

### Hard invariants

1. Customer:Account = 1:1 (MVP).
2. Card belongs to exactly one Account; each card has `creditLimit > 0`.
3. Applies are **idempotent** on `eventId` (and sync `Idempotency-Key` where noted).
4. Auth only if account+card active, `amount > 0`, `available[card] >= amount`; else decline with closed reason set.
5. Clear only if auth `authorized` and `clear.amount == auth.amount` (full only); at most one clear per auth.
6. Settle only if cleared; at most one settle per clear.
7. Void/expire only if auth still `authorized`.
8. At most one **open or under_review** dispute per target; target belongs to customer account.
9. Dispute target: prefer **Clear**; allow **Auth** if not yet cleared.
10. `AcceptDispute` only from `under_review` → exactly one `dispute_credit` (idempotent). `Reject` → no credit.
11. `dispute_credit.amount` equals target amount (clear or auth).
12. Payment requires `cardId`; `0 < amount ≤ openBalance[card]`.
13. Closed statement does not gain lines; new facts land in current open cycle.
14. Closed totals exclude pending auths.
15. Account-level **serialization** of applies (single-writer per `accountId`).
16. Gateway never creates auth/clear/settle.

### Decline reasons (closed set)

`insufficient_limit` | `card_inactive` | `account_blocked` | `invalid_amount` | `account_not_found` | `card_not_found`

### Entities (minimal)

Customer, Account (`billingDay`, status), Card (`creditLimit`, status), Authorization, Clear, Settlement, Statement + StatementLine, Dispute, Payment, Ledger Fact (append-only).

---

## 6. Contracts (logical)

### Envelope

`eventId` or `commandId`, `occurredAt`, optional `traceId`, `producer` ∈ `{simulator, internal, gateway, worker, scheduler}`.

### Async events (Queue)

| Event | Purpose |
| ------- | --------- |
| `AuthRequested` | Start auth |
| `ClearRequested` | Full clear of auth |
| `SettleRequested` | Settle clear |
| `AuthExpireRequested` | TTL release |
| `StatementCloseRequested` | Close billing period |

Worker maps each to `Apply*` / `CloseStatement` on Core; ack after durable success. Business invariant failures → no infinite retry (metric / business DLQ). Infra failures → retry with backoff.

### Sync — Gateway → Core

**Customer:** `GetMe`, `GetAccount`, `ListCards`, `GetCard`, `ListTransactions`, `GetTransaction(authId)`, `ListStatements`, `GetStatement`, `OpenDispute`, `ListDisputes`, `GetDispute`, `RecordPayment`.

**Ops:** `StartDisputeReview`, `AcceptDispute`, `RejectDispute`.

Idempotency-Key on: `OpenDispute`, `RecordPayment`, `StartDisputeReview`, `AcceptDispute`, `RejectDispute`.

### Public REST sketch (`/v1`, Bearer)

| Method | Path | Role |
| -------- | ------ | ------ |
| GET | `/me` | customer |
| GET | `/account` | customer |
| GET | `/cards`, `/cards/{id}` | customer |
| GET | `/transactions`, `/transactions/{authId}` | customer |
| GET | `/statements`, `/statements/{id}` | customer |
| POST | `/disputes` | customer |
| GET | `/disputes`, `/disputes/{id}` | customer/ops |
| POST | `/disputes/{id}/review` | ops |
| POST | `/disputes/{id}/accept` | ops |
| POST | `/disputes/{id}/reject` | ops |
| POST | `/payments` | customer (`cardId`, `amount`) |

### Internal (service auth)

Enqueue lifecycle events; seed customer/account/cards; health/readiness.

### Persisted fact types

`authorized` | `declined` | `cleared` | `settled` | `voided` | `expired` | `dispute_opened` | `dispute_under_review` | `dispute_accepted` | `dispute_rejected` | `dispute_credit` | `payment` | `statement_closed`

---

## 7. Cross-cutting

### Consistency

- Core = single writer per account (serialize applies by `accountId`).
- Queue = at-least-once + idempotent apply.
- Sync commands = read-your-writes after success.
- Async auth visibility may lag; clients may poll transaction by `authId`.

### Failure

- Retry infra errors; DLQ + alert after N.
- Decline / invariant violation = domain outcome, not endless retry.
- Gateway: 4xx domain/authz, 429 rate limit, 5xx + `traceId`.

### Security (conceptual)

- OAuth for humans (`customer`, `ops`); service credentials for simulator/internal.
- Customer scoped to own `accountId`; ops for dispute transitions.
- No real PAN: token/last4 only in demo data.
- Rate limit at gateway; quota service clients.

### Observability / SLO (honest demo SLA)

| SLO | Suggested target | Signal |
| ----- | ------------------ | -------- |
| Gateway availability (non-5xx) | 99% in defined demo window | success rate |
| Read p95 (statement/tx) | &lt; 300ms local unloaded; document under load | latency |
| Apply auth p95 | Document baseline + under load | apply latency |
| Consumer lag | &lt; 30s in named load scenario | lag |
| Non-idempotent double-apply | 0 | DLQ / audit |

SLA text in README = **under stated local load scenario**, not real bank SLA.

---

## 8. ADR log

| # | Decision | Consequences |
| --- | ---------- | -------------- |
| 1 | System = **issuing bank** simulator | Actors: customer, ops, simulator, service clients |
| 2 | Lifecycle **auth → clear → settle** (simplified) | Three fact stages; settle does not move customer balance |
| 3 | **Hybrid producers**; gateway never authorizes | Simulator + internal enqueue share contracts |
| 4 | **1:1:N** customer/account/cards | Account groups billing; cards are spend instruments |
| 5 | **Limit per card** (supersedes account-level limit) | `available`/`openBalance`/`payment` per `cardId` |
| 6 | Dispute: status machine + **credit only on accept** | No provisional credit |
| 7 | Dispute path includes **`under_review`** | Ops: review then accept/reject |
| 8 | Statements by account **`billingDay`** | Closed immutable; pending auth excluded from totals |
| 9 | **Payment simplified**, any amount ≤ card open balance | No interest/min pay |
| 10 | Identity: OAuth human roles + service clients | Ops is role, not separate IdP product |
| 11 | Decomposition: **few containers**, Core owns domain | Avoid microservice sprawl |
| 12 | Simulator **inside** platform boundary | Compose = complete demo |
| 13 | Clear = **full auth amount only** | No partial clear |
| 14 | Auth **TTL / expire** in MVP | Releases `held` |
| 15 | Money = **minor units** int | One representation |
| 16 | API transaction id = **`authId`** | Timeline nests clear/settle |
| 17 | Async only on hot path + scheduled close/expire | Disputes/payments stay sync |

### Rejected alternatives (summary)

- Microservices per subdomain — too costly for solo portfolio  
- Everything on the bus — unnecessary for read/dispute/payment  
- 150M rows on a laptop — dishonest; design + local load instead  
- Network chargeback integration — out of MVP  
- Limit shared on account — superseded by per-card limit  

---

## 9. Open questions / next design spikes

1. **Sync protocol** Gateway/Worker ↔ Core: gRPC vs HTTP (contract already defined; choose encoding later).
2. **Datomic mapping:** fact schema, as-of queries for statements, whether `available`/`held` are materialized entities or query-time reduces.
3. **Partition / load story for 150M:** shard key = `accountId` (and card under account); document generator + local N.
4. **Statement close & auth expire runners:** scheduler publishing to queue vs in-process job in Core.
5. **Seed & demo dataset** shape for README walkthrough.

---

## 10. Suggested next steps (process)

1. User reviews this spec → request edits if needed.  
2. On approval → writing-plans (implementation plan), still without premature stack lock where avoidable.  
3. Optional spikes before plan: **Datomic**, **sync protocol**, **SLO/compose telemetry**.  

**Do not treat this file as an implementation plan.** It is the locked **logical** architecture snapshot.
