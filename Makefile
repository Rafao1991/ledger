.PHONY: test gen-proto run-core run-worker run-sim run-gateway compose-up compose-down compose-telemetry-up compose-telemetry-down fetch-otel-agent run-core-otel run-worker-otel run-gateway-otel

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
	docker compose up -d

compose-down:
	docker compose down -v

compose-telemetry-up:
	docker compose --profile telemetry up -d

compose-telemetry-down:
	docker compose --profile telemetry down -v

run-core: gen-proto
	clojure -M:core

run-worker:
	clojure -M:worker

run-sim:
	clojure -M:simulator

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

run-worker-otel: fetch-otel-agent
	OTEL_SERVICE_NAME=ledger-worker \
	OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
	OTEL_TRACES_EXPORTER=otlp OTEL_METRICS_EXPORTER=otlp \
	JAVA_TOOL_OPTIONS="-javaagent:$(PWD)/tools/opentelemetry-javaagent.jar" \
	clojure -M:worker

run-gateway-otel: fetch-otel-agent
	OTEL_SERVICE_NAME=ledger-gateway \
	OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
	OTEL_TRACES_EXPORTER=otlp OTEL_METRICS_EXPORTER=otlp \
	JAVA_TOOL_OPTIONS="-javaagent:$(PWD)/tools/opentelemetry-javaagent.jar" \
	clojure -M:gateway
