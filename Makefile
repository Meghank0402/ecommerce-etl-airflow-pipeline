.PHONY: help up down restart logs init data test lint format clean shell psql

help:
	@echo "E-Commerce ETL Pipeline — common targets"
	@echo ""
	@echo "  make data       Generate synthetic source CSVs"
	@echo "  make init       One-shot Airflow DB migration + admin user"
	@echo "  make up         Start the full Docker stack"
	@echo "  make down       Stop the stack"
	@echo "  make restart    Restart the stack"
	@echo "  make logs       Tail webserver + scheduler logs"
	@echo "  make shell      Open a bash shell in the webserver container"
	@echo "  make psql       Open psql against the warehouse"
	@echo "  make test       Run pytest with coverage"
	@echo "  make lint       Run ruff + mypy"
	@echo "  make format     Run black + ruff --fix"
	@echo "  make clean      Remove caches and generated data"

data:
	python data/generate_sample_data.py --customers 1500 --products 250 --orders 6000

init:
	docker compose up airflow-init

up:
	docker compose up -d
	@echo "▶ Airflow UI: http://localhost:8080  (airflow / airflow)"

down:
	docker compose down

restart: down up

logs:
	docker compose logs -f airflow-webserver airflow-scheduler

shell:
	docker compose exec airflow-webserver bash

psql:
	docker compose exec postgres-warehouse psql -U warehouse -d ecommerce_dw

test:
	pytest tests/ -v --cov=src --cov-report=term-missing --cov-report=html

lint:
	ruff check src/ dags/ plugins/ tests/
	mypy src/ --ignore-missing-imports

format:
	black src/ dags/ plugins/ tests/
	ruff check --fix src/ dags/ plugins/ tests/

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type d -name .pytest_cache -exec rm -rf {} +
	find . -type d -name .ruff_cache  -exec rm -rf {} +
	find . -type d -name .mypy_cache  -exec rm -rf {} +
	rm -rf htmlcov .coverage data/raw/*.csv
