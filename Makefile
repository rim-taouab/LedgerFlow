# LedgerFlow — developer commands.
# Keep this list in sync with CLAUDE.md "Commands".

VENV   := .venv
PY     := $(VENV)/bin/python
PIP    := $(VENV)/bin/pip
RUFF   := $(VENV)/bin/ruff
PYTEST := $(VENV)/bin/pytest

.DEFAULT_GOAL := help
COMPOSE := docker compose
LANDING := data/landing
# Extra args for the generator, e.g. `make generate ARGS="--duration 30 --rate 20"`
ARGS :=

.PHONY: help install lint test up down reset generate connector clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

# --- Environment -------------------------------------------------------------
$(VENV)/bin/pytest: pyproject.toml
	python3 -m venv $(VENV)
	$(PIP) install --upgrade pip >/dev/null
	$(PIP) install -e ".[dev]"
	@touch $(VENV)/bin/pytest

install: $(VENV)/bin/pytest ## Create the venv and install dev dependencies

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

reset: ## Wipe Postgres, Redpanda, landing files (and later the warehouse raw data)
	$(COMPOSE) down -v --remove-orphans
	rm -rf $(LANDING)/*
	@echo "reset complete — volumes and landing files wiped"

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

clean: ## Remove the venv and Python caches
	rm -rf $(VENV) .pytest_cache .ruff_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
