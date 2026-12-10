SHELL := /bin/bash

# Auto-detect Docker or Podman
CONTAINER_CMD ?= $(shell if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then echo docker; elif command -v podman >/dev/null 2>&1; then echo podman; else echo docker; fi)
COMPOSE := $(CONTAINER_CMD) compose
ALL_PROFILES := --profile core --profile streaming --profile analytics
SHOWCASE_PROFILES := $(ALL_PROFILES) --profile dashboard --profile orchestration

.PHONY: up up-core up-streaming up-analytics up-dashboard up-airflow up-all down logs seed-ref \
        produce-live produce-chaos simulate-aircraft-transfer stream-bronze stream-silver \
        stream-alerts stream-dlq stream-start stream-logs \
        dbt-snapshot dbt-run dbt-test test lint

up:
	$(COMPOSE) $(ALL_PROFILES) up -d --build

up-core:
	$(COMPOSE) --profile core up -d

up-streaming:
	$(COMPOSE) --profile core --profile streaming up -d --build

up-analytics:
	$(COMPOSE) --profile core --profile analytics up -d

up-dashboard:
	$(COMPOSE) $(ALL_PROFILES) --profile dashboard up -d --build

up-airflow:
	$(COMPOSE) $(ALL_PROFILES) --profile orchestration up -d --build

up-all:
	$(COMPOSE) $(SHOWCASE_PROFILES) up -d --build

down:
	$(COMPOSE) $(SHOWCASE_PROFILES) --profile cli down

logs:
	$(COMPOSE) $(ALL_PROFILES) logs -f --tail=100

seed-ref:
	$(COMPOSE) $(ALL_PROFILES) exec spark /opt/spark/bin/spark-submit \
		--master "local[2]" \
		--driver-memory 1g \
		/app/src/streaming/load_reference_data.py

produce-chaos:
	$(COMPOSE) $(ALL_PROFILES) --profile cli run --rm ingestion --mode replay --inject-faults --interval 3

produce-live:
	$(COMPOSE) $(ALL_PROFILES) --profile cli run --rm ingestion --mode live --interval 15

simulate-aircraft-transfer:
	python3 src/ingestion/simulate_aircraft_transfer.py
	$(MAKE) seed-ref
	$(MAKE) dbt-snapshot
	$(MAKE) dbt-run

stream-bronze:
	$(COMPOSE) $(ALL_PROFILES) exec -d spark /opt/spark/bin/spark-submit \
		--master "local[1]" \
		--driver-memory 512m \
		/app/src/streaming/bronze_ingestion.py

stream-dlq:
	$(COMPOSE) $(ALL_PROFILES) exec -d spark /opt/spark/bin/spark-submit \
		--master "local[1]" \
		--driver-memory 384m \
		/app/src/streaming/dlq_sink.py

stream-silver:
	$(COMPOSE) $(ALL_PROFILES) exec -d spark /opt/spark/bin/spark-submit \
		--master "local[2]" \
		--driver-memory 768m \
		/app/src/streaming/silver_ingestion.py

stream-alerts:
	$(COMPOSE) $(ALL_PROFILES) exec -d spark /opt/spark/bin/spark-submit \
		--master "local[1]" \
		--driver-memory 384m \
		/app/src/streaming/anomaly_detector.py

stream-start:
	$(COMPOSE) $(ALL_PROFILES) exec -d spark /bin/sh -c \
		'/opt/spark/bin/spark-submit --master "local[4]" --driver-memory 1536m /app/src/streaming/run_all_streams.py > /tmp/fts-streaming.log 2>&1'
	@echo "Started 5 decoupled Spark streaming queries in single JVM (logs: make stream-logs)."

stream-logs:
	$(COMPOSE) $(ALL_PROFILES) exec spark tail -n 100 -f /tmp/fts-streaming.log

dbt-snapshot:
	$(COMPOSE) $(ALL_PROFILES) --profile cli run --rm dbt snapshot

dbt-run:
	$(COMPOSE) $(ALL_PROFILES) --profile cli run --rm dbt run

dbt-test:
	$(COMPOSE) $(ALL_PROFILES) --profile cli run --rm dbt test

test:
	pytest -v tests/

lint:
	ruff check src/ tests/
