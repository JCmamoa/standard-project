SHELL := /bin/bash
VENV := .venv
PY := $(VENV)/bin/python
PIP := $(VENV)/bin/pip
DBT := $(VENV)/bin/dbt
ROOT := $(shell pwd)
export WAREHOUSE_PATH := $(ROOT)/data/warehouse/nyc_taxi.duckdb
export LAKEHOUSE_ROOT := $(ROOT)/data/lake

.DEFAULT_GOAL := help

help: ## Show available commands
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-22s\033[0m %s\n", $$1, $$2}'

venv: ## Create local virtual environment and install dependencies
	python3 -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -r requirements.txt

install: venv ## Alias for venv

pipeline-sample: ## Run the full EL pipeline using the bundled offline sample dataset
	$(PY) -m src.pipeline --mode sample

pipeline-remote: ## Run the full EL pipeline downloading real NYC TLC data (requires internet)
	$(PY) -m src.pipeline --mode remote

extract: ## Extract raw source files only
	$(PY) -m src.extract.nyc_taxi

load-bronze: ## Load raw files into Bronze (Parquet)
	$(PY) -m src.load.bronze

load-silver: ## Build Silver cleaned Parquet from Bronze
	$(PY) -m src.load.silver

build-gold: ## Build Gold layer (dbt seed + run + test)
	cd dbt_project && ../$(DBT) deps --profiles-dir . && ../$(DBT) seed --profiles-dir . && ../$(DBT) run --profiles-dir . && ../$(DBT) test --profiles-dir .

dbt-run: ## Run dbt models only
	cd dbt_project && ../$(DBT) run --profiles-dir .

dbt-test: ## Run dbt data quality tests
	cd dbt_project && ../$(DBT) test --profiles-dir .

dbt-docs: ## Generate dbt documentation site
	cd dbt_project && ../$(DBT) docs generate --profiles-dir .

dbt-seed: ## Load dbt seed reference data
	cd dbt_project && ../$(DBT) seed --profiles-dir .

dashboard: ## Launch the Streamlit dashboard (Gold layer)
	$(VENV)/bin/streamlit run src/dashboard/app.py

test: ## Run Python unit tests
	$(PY) -m pytest -q

demo: ## Run end-to-end demo (sample EL + dbt Gold + tests)
	./scripts/run_demo.sh sample

docker-up: ## Start the local demo stack (MinIO + pipeline runner + dashboard)
	docker compose -f docker/docker-compose.yml up --build

docker-down: ## Stop the local demo stack
	docker compose -f docker/docker-compose.yml down -v

clean: ## Remove generated local data/warehouse artifacts (keeps sample data)
	rm -rf data/lake data/warehouse dbt_project/target dbt_project/logs dbt_project/dbt_packages .pytest_cache
