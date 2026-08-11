# Plan 08 acceptance

Branch: `plan-08-nestjs-gateway` (off `split-services`, base commit `82bd6fe`)
Spec / design: NestJS Gateway rewrite (Gateway → gRPC client of Core, cutover from Clojure Gateway)
Plan: `.superpowers/docs/plans/2026-08-11-issuer-ledger-plan-08-nestjs-gateway.md`

## Scope delivered

**Full rewrite of the Gateway from Clojure/http-kit to NestJS/TypeScript, wired as a gRPC client of Core** — JWT auth guard, role-based authorization (customer/ops), per-`sub` token-bucket rate limiting, a global HTTP exception filter, read routes (me/account/cards/transactions/statements/disputes) and write routes (payments, disputes lifecycle), a `mint-jwt` CLI script, and an end-to-end test suite that boots a real `apps/ledger` JVM process. This task (10) is the cutover: `Makefile`/READMEs now point at the NestJS Gateway, and the old Clojure Gateway source is deleted.

In scope (Tasks 1–10):

- `apps/gateway` bootstrapped as a NestJS/TypeScript app (`@nestjs/*` 11.x) with `ts-proto`-generated gRPC stubs from `proto/ledger/v1/core.proto`
- `JwtAuthGuard` (HS256, `@nestjs/jwt`), `AuthzService`/`RolesGuard` (customer/ops `account_id` resolution), `RateLimitService`/`RateLimitGuard` (token bucket per JWT `sub`)
- `HttpExceptionFilter` registered once via `AppModule`'s `APP_FILTER` provider
- `LedgerCoreClient` gRPC client wrapping all Core RPCs used by the Gateway
- Read controllers: `me`, `account`, `cards`, `transactions`, `statements`, `disputes`
- Write controllers: `payments`, `disputes` (start-review/accept/reject)
- `mint-jwt.ts` CLI (`npm run mint-jwt -- --sub … --account-id … --roles …`)
- `gateway.e2e-spec.ts` — spawns a real `apps/ledger` JVM and drives the full read/write surface over HTTP
- **Task 10 (this task):** `Makefile` (`MODULES`, `run-gateway`, `test`), `README.md`/`README.pt-BR.md` (prerequisites, `LEDGER_CORE_GRPC_URL`, `mint-jwt` examples, project layout) updated for the NestJS Gateway; old Clojure Gateway source (`apps/gateway/src/ledger`, `apps/gateway/test/ledger`, `apps/gateway/deps.edn`) deleted

Out of scope (deferred): outbox pattern, Analytics service, Worker/Simulator cutover to gRPC (they remain HTTP-JSON clients of Core).

## Automated tests

### `make test` (before deleting the Clojure Gateway source)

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
Ran 62 tests containing 289 assertions.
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

### `make test` (after `git rm -r apps/gateway/src/ledger apps/gateway/test/ledger apps/gateway/deps.edn`)

Identical result — deleting the Clojure Gateway source has no effect on any other module (each module's `deps.edn`/`package.json` is self-contained):

```
==> libs/ledger-domain    Ran 56 tests containing 140 assertions.  0 failures, 0 errors.
==> libs/ledger-store     Ran 24 tests containing 106 assertions.  0 failures, 0 errors.
==> libs/ledger-telemetry Ran 4 tests containing 11 assertions.    0 failures, 0 errors.
==> apps/ledger           Ran 62 tests containing 289 assertions.  0 failures, 0 errors.
==> tools/simulator       Ran 12 tests containing 28 assertions.   0 failures, 0 errors.
==> apps/gateway          Test Suites: 15 passed, 15 total. Tests: 60 passed, 60 total.
```

```bash
cd apps/gateway && npm run test:e2e
```

```
Test Suites: 1 passed, 1 total
Tests:       5 passed, 5 total
```

**Combined total (post-cutover):** 158 Clojure tests / 574 assertions across 5 Clojure modules, plus 60 NestJS unit tests (15 suites) and 5 NestJS e2e tests (1 suite) for `apps/gateway`. All green, both before and after deletion.

Per-module breakdown vs Plan 07 baseline (Clojure `apps/gateway` → NestJS `apps/gateway`, different test frameworks so counts aren't directly comparable):

| Module | Plan 07 | Plan 08 (final) |
| ------ | ------- | ---------------- |
| `libs/ledger-domain` | 56 / 140 | 56 / 140 |
| `libs/ledger-store` | 24 / 106 | 24 / 106 |
| `libs/ledger-telemetry` | 4 / 11 | 4 / 11 |
| `apps/ledger` | 62 / 289 | 62 / 289 |
| `apps/gateway` (Clojure `clojure -X:test`, Plan 07) | 45 / 129 | — (deleted) |
| `apps/gateway` (NestJS `npm test`, Plan 08) | — | 60 tests / 15 suites (Jest doesn't report assertion counts) |
| `apps/gateway` e2e (NestJS `npm run test:e2e`) | — | 5 tests / 1 suite |
| `tools/simulator` | 12 / 28 | 12 / 28 |

SLF4J NOP warnings and OTel autoconfigure INFO lines are benign (unchanged from Plan 07). `Parse error … expected null` from the worker parse-error test stdout is expected test output.

## Toolchain / dependency versions (resolved, `apps/gateway/package.json` + `node_modules`)

| Package | Version |
| ------- | ------- |
| `@nestjs/common` / `core` / `microservices` / `platform-express` / `testing` | 11.1.29 |
| `@nestjs/jwt` | 11.0.2 |
| `@nestjs/cli` | ^11.0.24 (devDependency) |
| `@nestjs/schematics` | ^11.1.0 (devDependency) |
| `@grpc/grpc-js` | 1.14.4 |
| `@grpc/proto-loader` | 0.8.1 |
| `ts-proto` | 2.12.0 |
| `typescript` | 5.9.3 |
| `jest` / `ts-jest` | 30.4.2 / 29.4.12 |
| `ts-node` | 10.9.2 |

`npm run gen-proto` (`../../scripts/gen-proto-ts.sh`) regenerates the TypeScript gRPC stubs from `proto/ledger/v1/core.proto` via `ts-proto`; it runs automatically as `pretest`/`prebuild` and was exercised (green) in both `make test` runs above.

## Cutover changes (Task 10)

- **`Makefile`**: removed `apps/gateway` from the Clojure `MODULES` loop; `run-gateway` now runs `cd apps/gateway && npm run start`; `test` target appends an `apps/gateway` → `npm test` step after the Clojure loop.
- **`README.md` / `README.pt-BR.md`**:
  - Added an `apps/gateway` (NestJS) prerequisites bullet (Node.js ≥ 20, `npm install`, `npm run gen-proto`/`ts-proto`, `protoc` on `PATH`).
  - Replaced the Gateway's `CORE_URL` (HTTP) env-var row with a `LEDGER_CORE_GRPC_URL` (gRPC, default `localhost:50052`) explanatory bullet.
  - Replaced the `./scripts/mint-demo-jwt.sh`-based demo-token examples (both the "Mint a demo token" section and the payments/disputes write-flow section) with `cd apps/gateway && npm run mint-jwt -- --sub … --account-id … --roles …` (using `npm run mint-jwt --silent -- …` inside `$(...)` captures so the token variable doesn't pick up npm's lifecycle banner — see Deviations below).
  - Updated the "Project layout" section's `deps.edn` sentence and the `gateway/` comment to describe `apps/gateway` as a standalone Node/NestJS project.
- **Deleted**: `apps/gateway/src/ledger/gateway/*.clj` (8 files), `apps/gateway/test/ledger/gateway/*.clj` (5 files), `apps/gateway/deps.edn` — via `git rm -r apps/gateway/src/ledger apps/gateway/test/ledger apps/gateway/deps.edn`.

## Known deviations from plan/brief prose

| Plan/brief text | Actual |
| ---------------- | ------ |
| Brief's Step 2 describes the current mint-jwt example as `clojure -M:mint-jwt ...` | The READMEs never showed that literal command; they called `./scripts/mint-demo-jwt.sh` (a wrapper that prefers the `jwt` CLI and only falls back to `clojure -M:mint-jwt` if `jwt` isn't installed). Replaced the script-based README examples with the `npm run mint-jwt` invocation the brief specifies. |
| Brief's exact `npm run mint-jwt -- --sub … --account-id … --roles …` snippet | Used verbatim as a standalone example, but the README's `TOKEN=$(...)`/`CUSTOMER_TOKEN=$(...)`/`OPS_TOKEN=$(...)` captures use `npm run mint-jwt --silent -- …` instead — plain `npm run` (no `--silent`) prints an npm lifecycle banner to stdout before the token, which would corrupt the captured variable. Verified locally that `--silent` produces clean single-line token output while the non-silent form does not. |
| Per-task "commit per task" override | Followed: this task's changes (Makefile, READMEs, `git rm` deletions, this acceptance note) are committed in a single commit at the end of Step 6, per the brief's explicit override. |
| `scripts/mint-demo-jwt.sh`'s `clojure -M:mint-jwt` fallback branch, and the root `deps.edn`'s `:gateway`/`:mint-jwt` aliases (both reference `apps/gateway` as a Clojure `:local/root`) | **Not modified** — out of the brief's explicit file scope (only `Makefile`/`README.md`/`README.pt-BR.md` were listed as Modify targets, and `apps/gateway/deps.edn` deletion was explicitly scoped to Step 5). These become dead/broken if invoked post-cutover: the root `deps.edn`'s `:gateway` alias is now superseded by the Makefile's `run-gateway` (which no longer calls it), but `clojure -M:mint-jwt` from the repo root (and `run-gateway-otel`'s `clojure -M:gateway`, also unchanged) would now fail to resolve `apps/gateway`'s (deleted) `deps.edn`. None of these are exercised by `make test`, `make run-gateway`, or the e2e suite, so they don't affect verification, but they're latent breakage worth a follow-up cleanup. |

## Merge / push

Acceptance verification complete. Branch not merged or pushed — per this repo's standing instruction and the brief's Step 8, the merge decision is left to the user.

## Deferred

- Cleanup of the now-dead `:gateway`/`:mint-jwt` aliases in the root `deps.edn` and the `clojure -M:mint-jwt` fallback in `scripts/mint-demo-jwt.sh` (see Deviations above).
- Outbox pattern, Analytics service (future plans).
- Worker/Simulator cutover to gRPC (they remain intentionally on HTTP-JSON per this plan's scope).
