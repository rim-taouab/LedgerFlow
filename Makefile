# LedgerFlow — developer commands.
# Keep this list in sync with CLAUDE.md "Commands".

VENV   := .venv
# Prefer Python 3.13 (dbt's dependency tree does not yet support 3.14).
PYTHON := $(shell command -v python3.13 2>/dev/null || command -v python3)
PY     := $(VENV)/bin/python
PIP    := $(VENV)/bin/pip
RUFF   := $(VENV)/bin/ruff
PYTEST := $(VENV)/bin/pytest
DBT    := $(VENV)/bin/dbt

.DEFAULT_GOAL := help
COMPOSE := docker compose
LANDING := data/landing
DBT_DIR := dbt
WAREHOUSE := $(DBT_DIR)/ledgerflow.duckdb
# Extra args for the generator, e.g. `make generate ARGS="--duration 30 --rate 20"`
ARGS :=

.PHONY: help install lint test up down reset generate connector consume replay dbt-build dbt-ci clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

# --- Environment -------------------------------------------------------------
$(VENV)/bin/pytest: pyproject.toml
	$(PYTHON) -m venv $(VENV)
	$(PIP) install --upgrade pip >/dev/null
	$(PIP) install -e ".[dev,dbt]"
	@touch $(VENV)/bin/pytest

install: $(VENV)/bin/pytest ## Create the venv and install dev + dbt dependencies

# --- Quality gates (Phase 0) -------------------------------------------------
lint: install ## Run ruff lint + format check
	$(RUFF) check .
	$(RUFF) format --check .

test: install ## Run the test suite
	$(PYTEST)

# --- Platform lifecycle ------------------------------------------------------
up: ## Start the stack (building the Postgres image) and wait until healthy
	$(COMPOSE) up -d --build --wait

down: ## Stop the stack (keep volumes)
	$(COMPOSE) down

reset: ## Wipe Postgres, Redpanda, landing files and the warehouse together
	$(COMPOSE) down -v --remove-orphans
	rm -rf $(LANDING)/*
	rm -f $(WAREHOUSE) $(WAREHOUSE).wal
	rm -rf $(DBT_DIR)/target $(DBT_DIR)/logs
	@echo "reset complete — volumes, landing files and warehouse wiped"

generate: install ## Run the synthetic data generator (ARGS passes flags through)
	@set -a; [ -f .env ] && . ./.env; set +a; \
		$(PY) postgres/seed_generator.py $(ARGS)

connector: install ## Register/update the CDC role, topics and Debezium connector (idempotent)
	@set -a; [ -f .env ] && . ./.env; set +a; \
		$(PY) debezium/setup.py

consume: install ## Run the CDC consumer (landing + DLQ); Ctrl-C to stop
	@set -a; [ -f .env ] && . ./.env; set +a; \
		$(PY) -m ingestion.consumer

replay: install ## Replay DLQ events to their original topic (ARGS passes flags)
	@set -a; [ -f .env ] && . ./.env; set +a; \
		$(PY) -m ingestion.replay_dlq $(ARGS)

# --- Warehouse (Phase 4) -----------------------------------------------------
dbt-build: install ## Build + test all dbt models against the live landing files
	$(DBT) build --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR) $(ARGS)

dbt-ci: install ## Build + test dbt on the committed fixtures (no live stack needed)
	DUCKDB_PATH=$(DBT_DIR)/fixtures.duckdb $(DBT) build \
		--project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR) \
		--vars '{landing_dir: $(DBT_DIR)/fixtures/landing}' --full-refresh

clean: ## Remove the venv and Python caches
	rm -rf $(VENV) .pytest_cache .ruff_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
