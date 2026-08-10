.PHONY: test run-core run-worker run-sim run-gateway compose-up compose-down compose-telemetry-up compose-telemetry-down

test:
	clojure -X:test

compose-up:
	docker compose up -d

compose-down:
	docker compose down -v

compose-telemetry-up:
	docker compose --profile telemetry up -d

compose-telemetry-down:
	docker compose --profile telemetry down -v

run-core:
	clojure -M:core

run-worker:
	clojure -M:worker

run-sim:
	clojure -M:simulator

run-gateway:
	clojure -M:gateway
