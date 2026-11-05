.PHONY: help setup env up down logs gold scd2 quality airflow test lint tf-init tf-plan

help:          ## Show this help
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

env:           ## Create .env from the example
	@test -f .env || cp .env.example .env

setup:         ## Install Python deps for local dev and tests
	python -m pip install -r requirements-dev.txt

up: env        ## Start Kafka, MinIO, producer and streaming jobs
	docker compose up -d --build

down:          ## Stop everything (keeps data volumes)
	docker compose down

logs:          ## Tail streaming job logs
	docker compose logs -f producer bronze-ingest silver-stream

gold:          ## Build gold aggregates once
	docker compose run --rm jobs python -m lakehouse.jobs.gold_batch

scd2:          ## Refresh the SCD2 customer dimension
	docker compose run --rm jobs python -m lakehouse.jobs.customer_dim_scd2

quality:       ## Run the Great Expectations quality gate on silver
	docker compose run --rm jobs python -m lakehouse.quality.checks

airflow: env   ## Start Airflow UI on http://localhost:8080
	docker compose --profile airflow up -d --build airflow

test:          ## Run unit tests
	PYTHONPATH=src pytest

lint:          ## Lint with ruff
	ruff check src tests airflow scripts

tf-init:
	cd terraform && terraform init

tf-plan:
	cd terraform && terraform plan
