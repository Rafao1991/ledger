.PHONY: test gen-proto run-core run-outbox run-sim run-gateway compose-up compose-infra compose-down compose-telemetry-up compose-telemetry-down fetch-otel-agent run-core-otel run-gateway-otel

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

compose-infra:
	docker compose up -d kafka datomic

# Until Task 5 wires apps: compose-up aliases infra so host workflows do not break mid-branch.
# Task 5 will change compose-up to the full demo stack.
compose-up: compose-infra

compose-down:
	docker compose down -v

compose-telemetry-up:
	docker compose --profile telemetry up -d

compose-telemetry-down:
	docker compose --profile telemetry down -v

run-core: gen-proto
	clojure -M:core

run-outbox:
	clojure -M:outbox

run-sim:
	LEDGER_REPO_ROOT=$(PWD) clojure -M:simulator

run-gateway:
	cd apps/gateway && npm run start

fetch-otel-agent:
	./scripts/fetch-otel-agent.sh

run-core-otel: fetch-otel-agent
	OTEL_SERVICE_NAME=ledger-core \
	OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
	OTEL_TRACES_EXPORTER=otlp OTEL_METRICS_EXPORTER=otlp \
	JAVA_TOOL_OPTIONS="-javaagent:$(PWD)/tools/opentelemetry-javaagent.jar" \
	clojure -M:core

run-gateway-otel:
	@echo "run-gateway-otel: not yet supported — Gateway OTel Node SDK instrumentation is deferred to a later plan (NestJS Gateway has no OTel wiring yet). Use 'make run-gateway' without OTel for now." >&2
	@exit 1
