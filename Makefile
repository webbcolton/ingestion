.PHONY: help venv db-up db-down migrate demo pipeline webhook probe-sms backfill \
	association-report calibrate evaluate publish test lint clean

VENV ?= .venv
PY   := $(VENV)/bin/python

help:
	@grep -E '^[a-z-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

venv: ## Create the virtualenv and install dependencies
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install -q --upgrade pip
	$(VENV)/bin/pip install -q -e ".[dev]"

db-up: ## Start local Postgres (holds PII; never leaves your machine)
	docker compose up -d postgres
	@until docker compose exec -T postgres pg_isready -U insights >/dev/null 2>&1; \
	  do echo "waiting for postgres..."; sleep 1; done
	@echo "postgres ready"

db-down: ## Stop local Postgres
	docker compose down

migrate: ## Apply database migrations
	$(PY) -m pipeline.db.migrate

demo: migrate ## Seed fixtures and run every stage with the stub provider (no API keys, no spend)
	$(PY) -m pipeline.demo --reset
	$(PY) -m pipeline.ingest.threading
	$(PY) -m pipeline.resolve.transactions
	$(PY) -m pipeline.label.run triage
	$(PY) -m pipeline.label.run deep
	$(PY) -m pipeline.analyze.aggregate
	$(PY) -m pipeline.publish.to_supabase --dry-run

pipeline: ## Run the real incremental pipeline (requires credentials)
	$(PY) -m pipeline.ingest.calls --days 7
	$(PY) -m pipeline.ingest.hubspot
	$(PY) -m pipeline.ingest.hubspot_transactions
	$(PY) -m pipeline.ingest.hubspot_communications
	$(PY) -m pipeline.ingest.hubspot_calls
	$(PY) -m pipeline.ingest.threading
	$(PY) -m pipeline.transcribe.scribe
	$(PY) -m pipeline.resolve.transactions
	$(PY) -m pipeline.label.run all
	$(PY) -m pipeline.analyze.aggregate

webhook: ## Run the SMS webhook listener (start this FIRST — SMS history is unrecoverable)
	$(VENV)/bin/uvicorn pipeline.ingest.webhook:app --host 0.0.0.0 --port 8080

probe-sms: ## Report whether HubSpot can backfill SMS, and how deep (writes nothing)
	$(PY) -m pipeline.ingest.hubspot_communications --probe

backfill: ## Full historical backfill (Aircall keeps ~6 months of recordings)
	$(PY) -m pipeline.ingest.calls --days 180
	$(PY) -m pipeline.ingest.hubspot
	$(PY) -m pipeline.ingest.hubspot_transactions
	$(PY) -m pipeline.ingest.hubspot_communications
	$(PY) -m pipeline.ingest.hubspot_calls
	$(PY) -m pipeline.transcribe.scribe --limit 10000

association-report: ## Generate a no-write SMS-to-transaction review report
	$(PY) -m hubspot_workflows.backfill_sms_associations report

calibrate: ## Draw a review sample for hand-labeling
	$(PY) -m pipeline.label.sample draw

evaluate: ## Score model labels against your gold set
	$(PY) -m pipeline.label.evaluate

publish: ## Publish the redacted dashboard dataset to Supabase
	$(PY) -m pipeline.publish.to_supabase

test: ## Run the test suite
	$(PY) -m pytest pipeline/tests -q

lint: ## Lint and format check
	$(VENV)/bin/ruff check pipeline

clean: ## Remove caches
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	rm -rf .pytest_cache .ruff_cache
