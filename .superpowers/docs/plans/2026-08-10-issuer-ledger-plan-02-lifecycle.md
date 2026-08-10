# Issuer Ledger Plan 02 — Clear, Settle, Expire Lifecycle

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Complete the async card lifecycle after Plan 01 auth: **full clear → settle**, plus **auth expire (TTL)** that releases `held`, wired through domain → FactStore → Core HTTP → Kafka worker → simulator.

**Architecture:** Same modular layout as Plan 01. Pure domain decisions return `facts-to-append`, optional `auth-patches` (flip open auth `:status`), and `card-projection-patch` (`held-delta`, `open-balance-delta`). Stores apply patches idempotently by `event-id`. Worker consumes additional Kafka topics (or typed messages) and POSTs new Core endpoints. Transport remains **HTTP JSON** (proto updated as contract; gRPC stubs still deferred).

**Tech Stack:** Clojure 1.12, Datomic peer (`datomic:mem://` tests), Kafka, http-kit Core — same as Plan 01 on branch `plan-02-lifecycle` (from `main`).

## Global Constraints

- Follow `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md` invariants
- Money = integer minor units; currency `"BRL"`
- Limit / held / open-balance / available = **per card**
- Clear = **full amount only** (`clear.amount == auth.amount`); at most one clear per auth
- Settle only after clear; at most one settle per clear; settle does **not** change balances
- Expire/void only while auth `:status :open` (authorized open); releases `held`
- Idempotency key = `event-id` for all lifecycle applies
- Account-level serialization via existing `with-account-lock`
- Gateway / OAuth / statements / disputes / payments = **out of Plan 02**
- **Do not `git commit` unless human explicitly asks** — commit steps = prepare + ask user
- Preserve Plan 01 HTTP snake_case Core API style; Kafka camelCase envelopes
- Decline/error reasons for lifecycle: prefer closed keywords below

### Lifecycle failure reasons (closed set additions)

`:auth-not-found` | `:auth-not-open` | `:amount-mismatch` | `:clear-not-found` | `:already-settled` | `:already-terminal`

(HTTP wire: snake_case, same as Plan 01 harden.)

## File structure (Plan 02 adds/modifies)

```txt
src/ledger/domain/clear.clj          # new
src/ledger/domain/settle.clj         # new
src/ledger/domain/expire.clj         # new
test/ledger/domain/clear_test.clj
test/ledger/domain/settle_test.clj
test/ledger/domain/expire_test.clj
src/ledger/store/protocol.clj        # extend
src/ledger/store/memory.clj          # extend
src/ledger/store/datomic.clj         # extend
src/ledger/store/schema.edn          # if new attrs needed
src/ledger/core/service.clj          # apply-clear!/settle!/expire!
src/ledger/core/grpc_server.clj      # HTTP routes
proto/ledger/v1/core.proto           # RPCs as contract
src/ledger/worker/lifecycle_consumer.clj  # or extend auth_consumer → lifecycle
src/ledger/simulator/lifecycle_publisher.clj
test/... matching
docs/plan-02-acceptance.md           # or .superpowers/docs/plans/acceptance/
.superpowers/docs/plans/2026-08-10-issuer-ledger-roadmap.md
```

---

### Task 1: Domain `decide-clear`

**Files:**

- Create: `src/ledger/domain/clear.clj`
- Create: `test/ledger/domain/clear_test.clj`

**Interfaces:**

- Consumes: open auth fact map from caller
- Produces: `(ledger.domain.clear/decide-clear ctx) -> result`

`ctx`:

```clojure
{:event-id string
 :clear-id string?          ;; default event-id
 :auth-id string
 :account-id string
 :card-id string
 :amount long               ;; MUST equal open auth amount
 :currency "BRL"
 :prior-event-result nil|map
 :open-auth nil|{:auth-id :amount :status :open :fact-type :authorized ...}
}
```

Success result shape:

```clojure
{:outcome :cleared
 :auth-id ...
 :clear-id ...
 :facts-to-append [{:fact-type :cleared :auth-id ... :clear-id ... :amount ... :event-id ...}]
 :auth-patches [{:auth-id ... :status :cleared}]
 :card-projection-patch {:held-delta (- amount) :open-balance-delta amount}}
```

Failure: `{:outcome :rejected :reason <kw> ...}` with empty patches (use `:rejected` for lifecycle business fail — distinct from auth `:declined`).

- [ ] **Step 1: Write failing tests**

```clojure
(ns ledger.domain.clear-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.domain.clear :as clear]))

(defn base [overrides]
  (merge {:event-id "e-c1" :auth-id "a1" :account-id "acc" :card-id "card"
          :amount 1000 :currency "BRL" :prior-event-result nil
          :open-auth {:fact-type :authorized :auth-id "a1" :amount 1000 :status :open}}
         overrides))

(deftest clears-full-amount
  (let [r (clear/decide-clear (base {}))]
    (is (= :cleared (:outcome r)))
    (is (= -1000 (get-in r [:card-projection-patch :held-delta])))
    (is (= 1000 (get-in r [:card-projection-patch :open-balance-delta])))
    (is (= :cleared (:status (first (:auth-patches r)))))))

(deftest rejects-amount-mismatch
  (is (= :amount-mismatch
         (:reason (clear/decide-clear (base {:amount 999}))))))

(deftest rejects-missing-open-auth
  (is (= :auth-not-found
         (:reason (clear/decide-clear (base {:open-auth nil}))))))

(deftest rejects-not-open
  (is (= :auth-not-open
         (:reason (clear/decide-clear
                   (base {:open-auth {:fact-type :authorized :auth-id "a1"
                                      :amount 1000 :status :expired}}))))))

(deftest idempotent-replay
  (let [prior {:outcome :cleared :clear-id "e-c1"}]
    (is (= prior (clear/decide-clear (base {:prior-event-result prior}))))))
```

- [ ] **Step 2: Run — expect FAIL**

Run: `export PATH="/opt/homebrew/bin:$PATH" && clojure -X:test :nses '[ledger.domain.clear-test]'`

- [ ] **Step 3: Implement `decide-clear`**

```clojure
(ns ledger.domain.clear)

(defn decide-clear
  [{:keys [event-id clear-id auth-id amount open-auth prior-event-result]}]
  (if prior-event-result
    prior-event-result
    (let [clear-id (or (not-empty clear-id) event-id)]
      (cond
        (nil? open-auth)
        {:outcome :rejected :reason :auth-not-found :auth-id auth-id
         :facts-to-append [] :auth-patches [] :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        (not= :open (:status open-auth))
        {:outcome :rejected :reason :auth-not-open :auth-id auth-id
         :facts-to-append [] :auth-patches [] :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        (not= amount (:amount open-auth))
        {:outcome :rejected :reason :amount-mismatch :auth-id auth-id
         :facts-to-append [] :auth-patches [] :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        :else
        {:outcome :cleared
         :auth-id auth-id
         :clear-id clear-id
         :facts-to-append [{:fact-type :cleared
                            :auth-id auth-id
                            :clear-id clear-id
                            :amount amount
                            :event-id event-id}]
         :auth-patches [{:auth-id auth-id :status :cleared}]
         :card-projection-patch {:held-delta (- amount)
                                 :open-balance-delta amount}}))))
```

- [ ] **Step 4: Run — PASS**

- [ ] **Step 5: Ask user whether to commit** — propose `feat: domain decide-clear full-amount only`

---

### Task 2: Domain `decide-settle`

**Files:**

- Create: `src/ledger/domain/settle.clj`
- Create: `test/ledger/domain/settle_test.clj`

**Interfaces:**

- `(decide-settle ctx)` where ctx has `:clear-fact` (must exist, not yet settled), `:prior-event-result`, ids.

Success:

```clojure
{:outcome :settled
 :clear-id ...
 :settlement-id ...
 :facts-to-append [{:fact-type :settled :clear-id ... :settlement-id ... :event-id ...}]
 :auth-patches []
 :card-projection-patch {:held-delta 0 :open-balance-delta 0}}
```

Reject: `:clear-not-found`, `:already-settled` (if clear-fact has `:settled? true` or companion settled fact — use ctx flag `:already-settled?` boolean from store).

- [ ] **Step 1: Failing tests** for settle happy, missing clear, already settled, idempotent
- [ ] **Step 2: RED**
- [ ] **Step 3: Implement `decide-settle`**
- [ ] **Step 4: GREEN**
- [ ] **Step 5: Ask user whether to commit** — `feat: domain decide-settle`

---

### Task 3: Domain `decide-expire`

**Files:**

- Create: `src/ledger/domain/expire.clj`
- Create: `test/ledger/domain/expire_test.clj`

**Interfaces:**

- Same open-auth requirement as clear; no amount in command (uses auth amount).
- Success: `:outcome :expired`, `auth-patches` → `:expired`, `held-delta (- amount)`, `open-balance-delta 0`, fact `:expired`.
- Reject: `:auth-not-found`, `:auth-not-open`.

Void (manual) = same domain function with `:voided` status/fact-type optional later; **Plan 02 ships expire only** (TTL). If easy, accept `:mode :expire|:void` default `:expire`.

- [ ] **Step 1–4: TDD as above**
- [ ] **Step 5: Ask user whether to commit** — `feat: domain decide-expire releases held`

---

### Task 4: FactStore protocol — lifecycle append + finders

**Files:**

- Modify: `src/ledger/store/protocol.clj`
- Modify: `src/ledger/store/memory.clj`
- Modify: `test/ledger/store/memory_test.clj`

**Interfaces — add:**

```clojure
(find-open-auth [this card-id auth-id])
;; => authorized fact with :status :open, or nil

(find-clear [this card-id clear-id])
;; => cleared fact or nil

(clear-already-settled? [this card-id clear-id])
;; => true if settled fact exists for clear-id

(append-result! [this {:keys [event-id account-id card-id result]}])
;; generalized: idempotent by event-id; concat facts-to-append;
;; apply auth-patches (update matching :authorized fact :status by :auth-id);
;; apply held-delta + open-balance-delta on card
```

Keep `(append-auth-result! ...)` as thin alias calling `append-result!` so Plan 01 call sites keep working.

**Memory `auth-patches` apply:**

```clojure
(defn- apply-auth-patches [facts patches]
  (reduce (fn [fs {:keys [auth-id status]}]
            (mapv (fn [f]
                    (if (and (= :authorized (:fact-type f))
                             (= auth-id (:auth-id f)))
                      (assoc f :status status)
                      f))
                  fs))
          facts
          patches))
```

- [ ] **Step 1: Tests** — authorize then clear via `append-result!`; held→0, open-balance→amount; expire path; idempotent clear event-id; `find-open-auth` nil after clear
- [ ] **Step 2: RED**
- [ ] **Step 3: Implement protocol + memory**
- [ ] **Step 4: GREEN** (full suite still green for Plan 01 tests)
- [ ] **Step 5: Ask user whether to commit** — `feat: FactStore lifecycle append and auth finders`

---

### Task 5: Datomic adapter lifecycle parity

**Files:**

- Modify: `src/ledger/store/datomic.clj`
- Modify: `src/ledger/store/schema.edn` if needed (`:fact/clear-id`, `:fact/settlement-id` — add if missing)
- Modify: `test/ledger/store/datomic_test.clj`

**Interfaces:** Same protocol methods as Task 4.

Auth patch in Datomic: query authorized fact entity by `:fact/auth-id` + type, transact `:fact/status` update in **same** transaction as new facts + card held/open-balance.

- [ ] **Step 1: Integration test** auth→clear→settle on `datomic:mem://`; assert held/open-balance; duplicate clear event no-ops
- [ ] **Step 2–4: TDD implement**
- [ ] **Step 5: Ask user whether to commit** — `feat: Datomic lifecycle FactStore parity`

---

### Task 6: Core service apply-clear / settle / expire

**Files:**

- Modify: `src/ledger/core/service.clj`
- Modify: `test/ledger/core/service_test.clj`

**Interfaces:**

```clojure
(apply-clear! service {:event-id :account-id :card-id :auth-id :amount :currency})
(apply-settle! service {:event-id :account-id :card-id :clear-id})
(apply-expire! service {:event-id :account-id :card-id :auth-id})
```

Each: `with-account-lock` → `lookup-event` short-circuit → load card facts / finders → `decide-*` → `append-result!`.

- [ ] **Step 1: Service tests** end-to-end memory store: auth→clear (held/open-balance), clear→settle, auth→expire
- [ ] **Step 2–4: Implement**
- [ ] **Step 5: Ask user whether to commit** — `feat: core apply-clear settle expire`

---

### Task 7: Core HTTP + proto contract

**Files:**

- Modify: `proto/ledger/v1/core.proto` — add ApplyClear, ApplySettle, ApplyExpire messages/RPCs
- Modify: `src/ledger/core/grpc_server.clj` — routes:
  - `POST /v1/apply-clear`
  - `POST /v1/apply-settle`
  - `POST /v1/apply-expire`
- Modify: `scripts/smoke-core.sh` — extend happy path auth→clear→settle
- Modify/add HTTP tests + integration test

Request JSON (snake_case) mirrors proto fields. Responses: `outcome`, ids, `reason` (snake_case).

Treat lifecycle `:rejected` as HTTP **200** with `outcome=rejected` (business ack, like declined) so worker commits offset.

- [ ] **Step 1–4: TDD handlers + smoke script update**
- [ ] **Step 5: Ask user whether to commit** — `feat: Core HTTP clear settle expire endpoints`

---

### Task 8: Worker multi-topic lifecycle consumer

**Files:**

- Prefer **extend** `src/ledger/worker/auth_consumer.clj` → rename conceptually to lifecycle (keep file or add `lifecycle_consumer.clj` and thin `main`).
- Topics:
  - `ledger.auth.requested` (existing)
  - `ledger.clear.requested`
  - `ledger.settle.requested`
  - `ledger.auth.expire.requested`
- Subscribe to all four; dispatch by topic → parse → POST matching Core path.
- Reuse Plan 01 `process-batch!` stop-on-first-failure semantics.
- Success outcomes for commit: auth `authorized|declined`; lifecycle `cleared|settled|expired|rejected`.

**Parse shapes (Kafka camelCase):**

Clear: `eventId, accountId, cardId, authId, amount, currency`  
Settle: `eventId, accountId, cardId, clearId`  
Expire: `eventId, accountId, cardId, authId`

- [ ] **Step 1: Unit tests** for parsers + outcome predicates + topic→path map
- [ ] **Step 2–4: Implement consumer loop**
- [ ] **Step 5: Ask user whether to commit** — `feat: worker consumes clear settle expire topics`

---

### Task 9: Simulator full lifecycle publish

**Files:**

- Extend `src/ledger/simulator/` — either extend `auth_publisher.clj` or add `lifecycle_publisher.clj`
- Flow: Seed → N auth events → for each authorized authId, publish clear → settle (or env `MODE=auth-only|full`)
- Optional: publish expire instead of clear when `MODE=expire`
- Env: existing + `MODE`, `CLEAR_DELAY_MS` optional

Update README E2E for Plan 02 held→openBalance math:

- After auth amount A: held=A, openBalance=0
- After clear A: held=0, openBalance=A
- After settle: unchanged balances

- [ ] **Step 1–4: Implement + unit tests for JSON builders**
- [ ] **Step 5: Ask user whether to commit** — `feat: simulator publishes clear settle expire`

---

### Task 10: Plan 02 acceptance

**Files:**

- Create: `.superpowers/docs/plans/acceptance/plan-02-acceptance.md`
- Update: roadmap file listing Plan 02 done / Plan 03 next

- [ ] **Step 1: Run `make test` — capture output**
- [ ] **Step 2: Document E2E commands + balance math; note if compose E2E not run**
- [ ] **Step 3: Ask user whether to commit** — `docs: Plan 02 acceptance notes`

---

## Spec coverage (Plan 02)

| Spec item | Task |
| ------ | ---- |
| Clear full only; one clear per auth | T1, T4–T6 |
| Settle after clear; no balance change | T2, T6 |
| Expire releases held | T3 |
| Idempotent event-id | T4–T8 |
| Async queue events Clear/Settle/Expire | T8–T9 |
| Auth→clear→settle sequence | T9–T10 |
| Statement close / disputes / gateway | **deferred** |

## Deferred open questions (locked for Plan 02)

| Question | Choice |
| ------ | ------ |
| Void vs expire | Expire only; void = same codepath later |
| StatementCloseRequested | Plan 04 |
| gRPC stubs | Still deferred; proto updated |
| Auth TTL scheduler daemon | Simulator/manual expire events enough; no cron process yet |

## Self-review notes

- No TBD in task steps; proto field numbers must not reuse Plan 01 numbers
- Commit steps never auto-run
- Generalize `append-result!` carefully — keep Plan 01 tests green every task
