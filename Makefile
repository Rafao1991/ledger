.PHONY: test gen-proto gen-proto-ts run-sim compose-up compose-down

MODULES := libs/ledger-domain libs/ledger-store libs/ledger-telemetry apps/ledger tools/simulator

gen-proto:
	./scripts/gen-proto.sh

gen-proto-ts:
	cd apps/gateway && npm run gen-proto

test: gen-proto
	@for m in $(MODULES); do \
		echo "==> $$m"; \
		(cd $$m && clojure -X:test) || exit 1; \
	done
	@echo "==> apps/gateway"
	@(cd apps/gateway && npm test) || exit 1

compose-up:
	docker compose up -d --build

compose-down:
	docker compose down -v

run-sim:
	LEDGER_REPO_ROOT=$(PWD) clojure -M:simulator
