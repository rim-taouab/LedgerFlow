# LedgerFlow — developer commands.
# Keep this list in sync with CLAUDE.md "Commands".

VENV   := .venv
PY     := $(VENV)/bin/python
PIP    := $(VENV)/bin/pip
RUFF   := $(VENV)/bin/ruff
PYTEST := $(VENV)/bin/pytest

.DEFAULT_GOAL := help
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

# --- Platform lifecycle (implemented in Phase 1) -----------------------------
up: ## Start the stack (Postgres, Redpanda, Connect) — Phase 1
	@echo "not yet implemented — added in Phase 1 (docker compose up)"

down: ## Stop the stack — Phase 1
	@echo "not yet implemented — added in Phase 1 (docker compose down)"

reset: ## Wipe Postgres, Redpanda, landing files and warehouse raw data — Phase 1
	@echo "not yet implemented — added in Phase 1"

generate: ## Run the synthetic data generator — Phase 1
	@echo "not yet implemented — added in Phase 1"

connector: ## Register/update the Debezium connector — Phase 2
	@echo "not yet implemented — added in Phase 2"

clean: ## Remove the venv and Python caches
	rm -rf $(VENV) .pytest_cache .ruff_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
