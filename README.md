# 🛒 E-Commerce ETL Pipeline with Apache Airflow

[![Python](https://img.shields.io/badge/Python-3.11-blue.svg)](https://www.python.org/downloads/)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8.1-017CEE.svg)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791.svg)](https://www.postgresql.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED.svg)](https://www.docker.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Status: Production](https://img.shields.io/badge/Status-Production%20Ready-success.svg)]()
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)

> A production-grade ETL pipeline that ingests, validates, transforms, and loads e-commerce orders, customers, and products from raw CSV sources into a PostgreSQL star-schema data warehouse. The pipeline is orchestrated by Apache Airflow with custom operators, data-quality gates, idempotent loads, and full observability.

---

## 📊 Architecture

```mermaid
flowchart LR
    subgraph SOURCES["📥 Raw Sources"]
        S1[customers.csv]
        S2[products.csv]
        S3[orders.csv]
        S4[order_items.csv]
    end

    subgraph AIRFLOW["⚙️  Apache Airflow Orchestration"]
        D1[extract_task]
        D2[validate_task]
        D3[transform_task]
        D4[quality_check_task]
        D5[load_task]
        D6[reconcile_task]
        D1 --> D2 --> D3 --> D4 --> D5 --> D6
    end

    subgraph WAREHOUSE["🗄️  PostgreSQL Data Warehouse"]
        STG[(staging.*)]
        DIM[(dim_customer<br/>dim_product<br/>dim_date)]
        FCT[(fact_orders<br/>fact_order_items)]
        MART[(mart_daily_revenue<br/>mart_customer_ltv)]
    end

    SOURCES --> AIRFLOW
    AIRFLOW --> STG
    STG --> DIM
    STG --> FCT
    DIM --> MART
    FCT --> MART
```

### ASCII Flow

```
┌──────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│   Raw CSV Files  │───▶│   Extraction     │───▶│   Validation     │
│  customers.csv   │    │  CSVExtractor    │    │  Schema + Nulls  │
│  products.csv    │    │  Operator        │    │  Quality Gate    │
│  orders.csv      │    └──────────────────┘    └────────┬─────────┘
└──────────────────┘                                     │
                                                         ▼
┌──────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│   Data Marts     │◀───│   Star Schema    │◀───│  Transformation  │
│   Daily Revenue  │    │  Facts/Dims      │    │  Business Logic  │
│   Customer LTV   │    │  PostgreSQL DW   │    │  Pandas/SQLAlch. │
└──────────────────┘    └──────────────────┘    └──────────────────┘
```

---

## 🧰 Tech Stack

| Layer            | Technology                                  | Purpose                                  |
|------------------|---------------------------------------------|------------------------------------------|
| Orchestration    | **Apache Airflow 2.8.1**                    | DAG scheduling, retries, monitoring      |
| Compute          | **Python 3.11**, **Pandas 2.1**             | Transformation logic                     |
| Storage          | **PostgreSQL 15**                           | Star-schema data warehouse               |
| Data Modelling   | **SQLAlchemy 2.0**                          | Schema management & typed loads          |
| Containerisation | **Docker Compose**                          | Reproducible local development           |
| Validation       | **Pandera / custom checks**                 | Pipeline-level data-quality gates        |
| Configuration    | **YAML + pydantic**                         | Typed, env-aware configuration           |
| Testing          | **pytest 7.4**, **pytest-cov**              | Unit & integration tests                 |
| Observability    | **Python `logging`** + Airflow UI           | Structured logs & lineage                |

---

## ✨ Features

- **Custom Airflow Operators** — `CSVExtractOperator`, `DataQualityOperator`, `PostgresUpsertOperator` for reusable building blocks.
- **Custom Airflow Hook** — `PostgresWarehouseHook` with connection pooling and idempotent upserts.
- **Star-Schema Modeling** — Properly normalized `dim_customer`, `dim_product`, `dim_date` and `fact_orders` / `fact_order_items` tables.
- **Slowly Changing Dimensions (SCD Type 2)** for `dim_customer` to retain history of address & segment changes.
- **Data Quality Gates** — Row-count parity, null checks, referential-integrity, and freshness checks at every stage.
- **Synthetic Data Generator** — Produces 1,000+ customers, 200+ products, and 5,000+ orders with realistic distributions.
- **Idempotent Loads** — Re-running the same `execution_date` produces identical warehouse state (safe to back-fill).
- **Aggregation Marts** — Pre-computed daily revenue, customer LTV, and top-products marts for downstream BI.
- **Docker Compose Stack** — Airflow webserver, scheduler, Postgres warehouse, all bootstrapped with one command.
- **Comprehensive Tests** — Unit tests for transformations, hooks, and quality checks (>80% coverage target).

---

## 📋 Prerequisites

- **Docker Engine** 20.10+ and **Docker Compose** v2
- **Python** 3.11+ (only required for local development / running tests outside Docker)
- **Make** (optional, used for convenience targets)
- 4 GB RAM minimum allocated to Docker
- Free ports: `8080` (Airflow UI) and `5432` (Postgres)

---

## 🚀 Installation

### 1. Clone the repository

```bash
git clone https://github.com/Meghank0402/ecommerce-etl-airflow-pipeline.git
cd ecommerce-etl-airflow-pipeline
```

### 2. Configure environment variables

```bash
cp .env.example .env
# Optional: edit credentials, AIRFLOW_UID, etc.
```

### 3. Generate synthetic source data

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python data/generate_sample_data.py --customers 1500 --products 250 --orders 6000
```

This produces `data/raw/{customers,products,orders,order_items}.csv`.

### 4. Bootstrap the Docker stack

```bash
docker compose up airflow-init   # first-time DB migration & user creation
docker compose up -d              # launch the full stack
```

### 5. Initialize the warehouse schema

```bash
docker compose exec airflow-webserver python -m src.warehouse.bootstrap
```

### 6. Open the Airflow UI

Navigate to <http://localhost:8080> and log in with:

| Field    | Value     |
|----------|-----------|
| Username | `airflow` |
| Password | `airflow` |

Un-pause the `ecommerce_daily_etl` DAG to trigger your first run.

---

## 🧑‍💻 Usage

### Trigger a manual run

```bash
docker compose exec airflow-webserver \
    airflow dags trigger ecommerce_daily_etl \
    --conf '{"execution_date": "2026-05-14"}'
```

### Inspect warehouse data

```bash
docker compose exec postgres-warehouse psql -U warehouse -d ecommerce_dw
```

```sql
-- Top 10 products by revenue (last 30 days)
SELECT
    p.product_name,
    p.category,
    SUM(oi.line_revenue)::numeric(12,2) AS revenue,
    COUNT(DISTINCT oi.order_id)         AS orders
FROM fact_order_items oi
JOIN dim_product p USING (product_key)
JOIN dim_date    d USING (date_key)
WHERE d.full_date >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY p.product_name, p.category
ORDER BY revenue DESC
LIMIT 10;
```

### Run tests locally

```bash
pytest tests/ -v --cov=src --cov-report=term-missing
```

### Lint & format

```bash
ruff check src/ dags/ plugins/
black   src/ dags/ plugins/
```

---

## 📂 Project Structure

```
ecommerce-etl-airflow-pipeline/
├── README.md                       ← you are here
├── requirements.txt                ← pinned Python dependencies
├── docker-compose.yml              ← Airflow + Postgres stack
├── Dockerfile                      ← extends apache/airflow:2.8.1
├── .env.example                    ← template for env vars
├── .gitignore
├── Makefile                        ← convenience targets
├── config/
│   └── config.yaml                 ← pipeline configuration
├── dags/
│   └── ecommerce_daily_etl.py      ← main daily DAG
├── plugins/
│   ├── __init__.py
│   ├── operators/
│   │   ├── csv_extract_operator.py
│   │   ├── data_quality_operator.py
│   │   └── postgres_upsert_operator.py
│   ├── hooks/
│   │   └── postgres_warehouse_hook.py
│   └── sensors/
│       └── csv_file_sensor.py
├── src/
│   ├── __init__.py
│   ├── config.py                   ← typed config loader
│   ├── logger.py                   ← structured logging setup
│   ├── extract/
│   │   ├── __init__.py
│   │   └── csv_extractor.py
│   ├── transform/
│   │   ├── __init__.py
│   │   ├── customers.py
│   │   ├── products.py
│   │   └── orders.py
│   ├── quality/
│   │   ├── __init__.py
│   │   └── checks.py
│   ├── warehouse/
│   │   ├── __init__.py
│   │   ├── bootstrap.py
│   │   ├── models.py
│   │   └── loader.py
│   └── utils/
│       ├── __init__.py
│       └── date_utils.py
├── sql/
│   ├── schema/
│   │   ├── 001_staging.sql
│   │   ├── 002_dimensions.sql
│   │   ├── 003_facts.sql
│   │   └── 004_marts.sql
│   └── queries/
│       ├── daily_revenue.sql
│       └── customer_ltv.sql
├── data/
│   ├── generate_sample_data.py     ← synthetic data generator
│   └── raw/                        ← generated CSVs land here
├── tests/
│   ├── conftest.py
│   ├── test_transform_orders.py
│   ├── test_quality_checks.py
│   └── test_warehouse_loader.py
├── docs/
│   ├── architecture.md
│   └── runbook.md
├── notebooks/
│   └── analysis.ipynb
└── scripts/
    └── init_airflow_connections.sh
```

---

## 🎯 Key Design Decisions

1. **Star-schema over 3NF** — chose Kimball-style dimensional modeling for sub-second analytical queries on order revenue, customer LTV, and product performance.
2. **SCD Type 2 on `dim_customer`** — preserves history of customer-segment / address changes so historical orders are always attributed to *who the customer was at the time*.
3. **Idempotent upserts** — `PostgresUpsertOperator` uses `INSERT … ON CONFLICT … DO UPDATE` so each run is safe to retry / back-fill without duplicates.
4. **Quality gates as Airflow tasks** — failed quality checks **fail the DAG**, preventing bad data from propagating downstream. This is a hard guarantee, not a warning.
5. **Custom hook over generic `PostgresHook`** — adds connection pooling, schema management, and warehouse-specific helpers (e.g. bulk upsert with conflict targets).
6. **Pandera-style validation** — declarative schemas catch column drift early and produce actionable error messages.
7. **Generated synthetic data** — bundling a deterministic data generator means anyone can run the pipeline end-to-end without external data dependencies.

---

## 📈 Sample Output

After a successful run you'll find:

- **Staging tables** populated with raw rows from each source CSV.
- **Dimensions** loaded with deduplicated, surrogate-keyed reference data.
- **Facts** populated with measures (revenue, quantity, discounts) and dimension keys.
- **Marts** refreshed: `mart_daily_revenue`, `mart_customer_ltv`, `mart_top_products`.

See [`notebooks/analysis.ipynb`](notebooks/analysis.ipynb) for example exploratory analysis on the resulting warehouse.

---

## 🧪 Testing

```bash
pytest tests/ -v --cov=src --cov-report=html
open htmlcov/index.html
```

Tests cover:

- ✅ CSV extraction edge cases (empty files, malformed rows, encoding)
- ✅ Transformation business logic (revenue calculation, discount application, currency normalization)
- ✅ Data-quality gate enforcement (null checks, uniqueness, referential integrity)
- ✅ Warehouse loader idempotency (running the same batch twice = same end state)

---

## 📜 License

Distributed under the MIT License. See [`LICENSE`](LICENSE) for more information.

---

## 👤 Author

**Meghan K** — [@Meghank0402](https://github.com/Meghank0402)

If you found this project useful, please ⭐ it on GitHub!
