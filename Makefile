# ──────────────────────────────────────────────────────────────────────────
# transit-lakehouse
#
#   make up          bring up the core stack (redpanda, minio, nessie,
#                    spark, trino, dashboard) and create the tables
#   make seed        load the static GTFS schedule as SCD2 dimensions
#   make stream      run the bronze + silver streaming jobs
#   make backfill    replay a bronze partition through silver (idempotent)
#   make test        unit tests + dbt tests + soda quality suite
#
# `make up && make seed && make stream` is the five-minute path.
# ──────────────────────────────────────────────────────────────────────────

SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE      := docker compose
SPARK_EXEC   := $(COMPOSE) exec -T spark
TX_EXEC      := $(COMPOSE) exec -T transform
SPARK_SUBMIT := /opt/spark/bin/spark-submit --master 'local[*]'

# Backfill/replay target date (UTC). Defaults to today.
DATE ?= $(shell date -u +%Y-%m-%d)
HOUR ?=

.PHONY: help
help: ## show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
	  | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# ── lifecycle ───────────────────────────────────────────────────────────
.PHONY: doctor
doctor: ## check host prerequisites before anything else
	@bash scripts/doctor.sh

.PHONY: build
build: ## build the spark / python / transform images
	$(COMPOSE) build

.PHONY: up
up: doctor ## start the core stack and create namespaces + tables
	$(COMPOSE) up -d --build redpanda minio minio-init nessie-init nessie spark trino transform dashboard
	@bash scripts/wait_healthy.sh redpanda minio nessie trino
	@$(MAKE) --no-print-directory tables
	@$(MAKE) --no-print-directory urls

.PHONY: urls
urls: ## print the service URLs
	@printf '\n  \033[1mservices\033[0m\n'
	@printf '    dashboard        http://localhost:8501\n'
	@printf '    trino            http://localhost:8080\n'
	@printf '    minio console    http://localhost:9001  (admin / password)\n'
	@printf '    nessie           http://localhost:19120\n'
	@printf '    redpanda console http://localhost:8090   (make up-ui)\n'
	@printf '    marquez          http://localhost:3000   (make up-lineage)\n'
	@printf '    dagster          http://localhost:3070   (make up-orchestration)\n\n'

.PHONY: up-ui up-lineage up-orchestration up-airflow
up-ui: ## + redpanda console
	$(COMPOSE) --profile ui up -d redpanda-console
up-lineage: ## + marquez (openlineage)
	$(COMPOSE) --profile lineage up -d
up-orchestration: ## + dagster webserver & daemon
	$(COMPOSE) --profile orchestration up -d
up-airflow: ## + airflow standalone
	$(COMPOSE) --profile airflow up -d

.PHONY: ps logs down clean
ps: ## container status
	$(COMPOSE) ps
logs: ## tail logs (SVC=spark to narrow)
	$(COMPOSE) logs -f --tail=120 $(SVC)
down: ## stop everything, keep volumes
	$(COMPOSE) --profile ui --profile lineage --profile orchestration --profile airflow down
clean: ## stop everything and DELETE all data volumes
	$(COMPOSE) --profile ui --profile lineage --profile orchestration --profile airflow down -v
	@echo "volumes removed."

# ── schema ──────────────────────────────────────────────────────────────
.PHONY: tables
tables: ## create namespaces and iceberg tables (idempotent)
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/streaming/create_tables.py

# ── ingest ──────────────────────────────────────────────────────────────
.PHONY: produce
produce: ## start the GTFS-RT -> redpanda producer
	$(COMPOSE) up -d producer
	@echo "producer running; make logs SVC=producer"

.PHONY: seed
seed: ## load static GTFS as SCD2 dimensions (VERSIONS=3 for history)
	$(COMPOSE) up -d producer
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/ingest/static_gtfs_loader.py $(if $(VERSIONS),--versions $(VERSIONS),)

# ── streaming ───────────────────────────────────────────────────────────
.PHONY: stream stream-bronze stream-silver
stream: produce stream-bronze stream-silver ## run producer + both streaming jobs

stream-bronze: ## kafka -> bronze (append-only); ARGS='--schema-v2' etc
	$(SPARK_EXEC) -d $(SPARK_SUBMIT) /opt/app/streaming/bronze_ingest.py $(ARGS)

stream-silver: ## bronze -> silver (dedup, watermark, SCD2 join)
	$(SPARK_EXEC) -d $(SPARK_SUBMIT) /opt/app/streaming/silver_dedup_join.py $(ARGS)

# ── backfill / correctness proofs ───────────────────────────────────────
.PHONY: backfill
backfill: ## replay a bronze day through silver; DATE=YYYY-MM-DD
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/streaming/backfill.py --date $(DATE) $(if $(HOUR),--hour $(HOUR),)

.PHONY: prove-idempotent
prove-idempotent: ## run the backfill twice and diff silver; DATE=YYYY-MM-DD
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/streaming/prove_idempotent.py --date $(DATE)

# ── quality ─────────────────────────────────────────────────────────────
.PHONY: quality
quality: ## run the bronze->silver quality gate
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/quality/gate.py --date $(DATE) $(ARGS)

.PHONY: quality-drill
quality-drill: ## force a quarantine to prove the failure path works
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/quality/gate.py --date $(DATE) \
	  --simulate-degradation trip_id:0.4

.PHONY: prove-scd2
prove-scd2: ## show a past date resolving to the past schedule version
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/streaming/prove_scd2.py

.PHONY: soda
soda: ## run the declarative soda suite over trino
	$(TX_EXEC) soda scan -d lakehouse -c /opt/app/quality/soda/configuration.yml \
	  /opt/app/quality/soda/checks_bronze.yml /opt/app/quality/soda/checks_silver.yml

# ── dbt ─────────────────────────────────────────────────────────────────
.PHONY: dbt dbt-run dbt-test dbt-docs
dbt: dbt-run dbt-test ## build gold models and test them
dbt-run:
	$(TX_EXEC) dbt run --profiles-dir /opt/app/dbt
dbt-test:
	$(TX_EXEC) dbt test --profiles-dir /opt/app/dbt
dbt-docs:
	$(TX_EXEC) dbt docs generate --profiles-dir /opt/app/dbt

# ── maintenance ─────────────────────────────────────────────────────────
.PHONY: compact benchmark
compact: ## rewrite_data_files + expire_snapshots across the lakehouse
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/streaming/maintenance.py --all
benchmark: ## measure gold query latency before/after compaction
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/benchmarks/compaction_benchmark.py

# ── schema evolution demo ───────────────────────────────────────────────
.PHONY: evolve
evolve: ## add the multi-carriage field end-to-end and prove old data reads
	$(SPARK_EXEC) $(SPARK_SUBMIT) /opt/app/streaming/evolve_schema.py

# ── tests ───────────────────────────────────────────────────────────────
.PHONY: test test-unit test-producer golden lint
test: test-unit test-producer dbt-test ## unit + Go producer + dbt tests
test-unit: ## pytest (decoder, SCD2, GPS rules, dedup)
	$(SPARK_EXEC) python3 -m pytest /opt/app/tests -q
test-producer: ## Go producer: parity with the Python reference, librdkafka partitions, encoder (no local Go needed)
	docker run --rm -v "$$PWD":/w -w /w/producer -v transit-lakehouse-gomod:/go/pkg/mod \
	  golang:1.27.5-alpine go test ./...
golden: ## regenerate producer/testdata/*.golden from ingest/gtfs_rt.py
	docker run --rm -v "$$PWD":/opt/app -w /opt/app transit-lakehouse/python:latest \
	  python scripts/golden_envelopes.py
lint: ## ruff (runs in a throwaway container; ruff is a dev-only dep)
	docker run --rm -v "$$PWD":/w -w /w python:3.11-slim sh -c \
	  "pip install -q ruff==0.14.4 && ruff check ." 

# ── dashboard without the stack ─────────────────────────────────────────
.PHONY: export-snapshot verify-snapshot dashboard-snapshot
export-snapshot: ## freeze gold into serving/snapshot/ for the no-stack dashboard
	$(COMPOSE) exec -T dashboard python -m serving.export_snapshot

verify-snapshot: ## assert Trino and the snapshot answer every query identically
	$(COMPOSE) exec -T dashboard python scripts/verify_snapshot.py

dashboard-snapshot: ## serve the frozen-snapshot dashboard (:8501, Ctrl-C to stop)
	$(COMPOSE) stop dashboard
	$(COMPOSE) run --rm --service-ports -e DASHBOARD_BACKEND=snapshot dashboard \
	  streamlit run streamlit_app.py --server.port=8501 \
	  --server.address=0.0.0.0 --server.headless=true --browser.gatherUsageStats=false

# ── diagram ─────────────────────────────────────────────────────────────
.PHONY: diagram
diagram: ## regenerate docs/architecture.{svg,png} and the inlined copy in site/
	python3 scripts/sync_diagram.py

# ── sql shell ───────────────────────────────────────────────────────────
.PHONY: sql
sql: ## interactive trino shell
	$(COMPOSE) exec trino trino --catalog lakehouse
