.PHONY: test run-core run-worker run-sim compose-up compose-down

test:
	clojure -X:test

compose-up:
	docker compose up -d

compose-down:
	docker compose down -v

run-core:
	clojure -M:core

run-worker:
	clojure -M:worker

run-sim:
	clojure -M:simulator
