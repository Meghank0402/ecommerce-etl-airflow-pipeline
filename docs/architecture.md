# Architecture: E-Commerce ETL Airflow Pipeline

## Table of Contents

1. [Overview](#1-overview)
2. [Star Schema Diagram](#2-star-schema-diagram)
3. [Data Flow](#3-data-flow)
4. [Custom Components](#4-custom-components)
5. [SCD Type 2 — dim_customer](#5-scd-type-2--dim_customer)
6. [Data Quality Strategy](#6-data-quality-strategy)
7. [Idempotency Guarantees](#7-idempotency-guarantees)
8. [Operational Runbook](#8-operational-runbook)

---

## 1. Overview

This pipeline ingests daily CSV exports from the e-commerce source system, validates and transforms them, loads them into a Postgres data warehouse modelled on the Kimball star schema, and finally refreshes pre-built analytical views (data marts).

The orchestration layer is Apache Airflow 2.x running in Docker Compose (local) or a managed Airflow environment (production). All Python logic lives in `src/` and is independent of Airflow so it can be unit-tested without spinning up the Airflow metadata database.

### Key design decisions

| Decision | Rationale |
|---|---|
| Kimball star schema | Simple, well-understood model; excellent query performance for BI tools |
| SCD Type 2 for `dim_customer` | Preserves historical view of customer segmentation changes |
| Type 1 (overwrite) for `dim_product` | Product attributes rarely need historical tracking; simplifies queries |
| Staging layer (truncate-and-load) | Full reload of each daily batch; idempotent and easy to rerun |
| Materialized views for marts | Pre-aggregated for dashboard query speed; refreshed after each ETL run |
| Custom Airflow operators | Encapsulate extraction and upsert logic; promote code reuse across DAGs |

---

## 2. Star Schema Diagram

```
                        ┌───────────────────────┐
                        │       dim_date        │
                        │───────────────────────│
                        │ date_key  (PK)  INT   │
                        │ full_date        DATE  │
                        │ day              INT   │
                        │ month            INT   │
                        │ month_name       TEXT  │
                        │ quarter          INT   │
                        │ year             INT   │
                        │ day_of_week      INT   │
                        │ day_name         TEXT  │
                        │ week_of_year     INT   │
                        │ is_weekend       BOOL  │
                        └──────────┬────────────┘
                                   │ date_key
                                   │
┌──────────────────────┐           │           ┌──────────────────────┐
│     dim_customer     │           │           │     dim_product      │
│──────────────────────│           │           │──────────────────────│
│ customer_key (PK)    │           │           │ product_key   (PK)   │
│ customer_id  (NK)    │           │           │ product_id    (NK)   │
│ first_name           │           │           │ product_name         │
│ last_name            │           │           │ category             │
│ email                │           │           │ sub_category         │
│ phone                │           │           │ brand                │
│ country              │           │           │ unit_price           │
│ city                 │           │           │ cost                 │
│ segment              │           │           │ margin_pct           │
│ signup_date          │           │           │ is_active            │
│ is_active            │           │           │ _inserted_at         │
│ effective_from  ─────┤  SCD2     │           │ _updated_at          │
│ effective_to         │           │           └──────────┬───────────┘
│ is_current           │           │                      │ product_key
│ _inserted_at         │           │                      │
│ _updated_at          │           │                      │
└──────────┬───────────┘           │           ┌──────────┴──────────────────────┐
           │ customer_key          │           │        fact_order_items         │
           │                       │           │─────────────────────────────────│
           │           ┌───────────┴───────────┤ order_item_id  (PK)             │
           │           │      fact_orders      │ order_id       (FK→fact_orders) │
           │           │───────────────────────│ product_key    (FK→dim_product) │
           └───────────┤ order_id   (PK)       │ date_key       (FK→dim_date)    │
                       │ customer_key (FK)      │ quantity                        │
                       │ date_key     (FK)      │ unit_price                      │
                       │ status                 │ line_discount                   │
                       │ payment_method         │ line_revenue                    │
                       │ gross_amount           │ _inserted_at                    │
                       │ discount_amount        │ _updated_at                     │
                       │ tax_amount             └─────────────────────────────────┘
                       │ net_amount
                       │ currency
                       │ _inserted_at
                       │ _updated_at
                       └───────────────────────
```

### Materialized Views (Data Marts)

```
fact_orders + dim_date                → mart_daily_revenue
fact_orders + dim_customer (current)  → mart_customer_ltv
fact_order_items + dim_product        → mart_top_products
```

---

## 3. Data Flow

The pipeline follows a classic **Extract → Validate → Transform → Load → Mart** pattern. Each stage is a discrete Airflow task, enabling fine-grained retry and observability.

```
 Source System
 (CSV files on shared volume)
        │
        ▼
┌───────────────┐
│  CSVFileSensor │  Waits until all four CSVs are present and non-empty.
│  (poke every  │  Prevents partial-batch processing.
│   60 seconds) │
└───────┬───────┘
        │
        ▼
┌───────────────────┐
│  CSVExtractOperator│  Reads each CSV into a pandas DataFrame, validates
│  (one per source) │  required column presence, serialises to XCom JSON.
│                   │  Tasks: extract_customers, extract_products,
│                   │         extract_orders, extract_order_items
└───────┬───────────┘
        │  XCom payload (JSON)
        ▼
┌──────────────────────────┐
│  DataQualityOperator     │  Runs pre-transformation quality checks on raw
│  (one per source)        │  data: not_empty, no_nulls on PKs, value ranges.
│                          │  Fails the DAG immediately on error-severity
│                          │  violations.
└───────┬──────────────────┘
        │
        ▼
┌─────────────────────────────────┐
│  Python transform tasks         │  Each PythonOperator calls the relevant
│  (one per entity)               │  src.transform module:
│                                 │    transform_customers(raw)
│                                 │    transform_products(raw)
│                                 │    transform_orders(raw)
│                                 │    transform_order_items(raw, orders)
│                                 │  Results pushed back to XCom.
└───────┬─────────────────────────┘
        │  XCom payload (cleaned JSON)
        ▼
┌──────────────────────────────┐
│  DataQualityOperator         │  Post-transformation checks: unique PKs,
│  (post-transform, per entity)│  FK referential integrity, numeric ranges.
│                              │  Raises DataQualityError on failure.
└───────┬──────────────────────┘
        │
        ▼
┌─────────────────────────────────────────────────────┐
│  Load tasks  (WarehouseLoader)                      │
│                                                     │
│  1. load_staging      → staging.stg_*  (TRUNCATE)   │
│  2. load_dimension_customers → dim_customer (SCD2)  │
│  3. load_dimension_products  → dim_product (Type 1) │
│  4. load_fact_orders         → fact_orders (upsert) │
│  5. load_fact_order_items    → fact_order_items      │
└───────┬─────────────────────────────────────────────┘
        │
        ▼
┌───────────────────────────────┐
│  refresh_marts task           │  Executes REFRESH MATERIALIZED VIEW
│  (WarehouseLoader)            │  CONCURRENTLY for each mart view.
│                               │  mart_daily_revenue
│                               │  mart_customer_ltv
│                               │  mart_top_products
└───────────────────────────────┘
```

### Task Dependencies (simplified)

```
csv_sensor
    └── extract_customers ──► quality_raw_customers ──► transform_customers ──► quality_clean_customers ──► load_staging_customers ──► load_dim_customers ──┐
    └── extract_products  ──► quality_raw_products  ──► transform_products  ──► quality_clean_products  ──► load_staging_products  ──► load_dim_products  ──┤
    └── extract_orders    ──► quality_raw_orders    ──► transform_orders    ──► quality_clean_orders    ──► load_staging_orders    ──► load_fact_orders   ──┤──► refresh_marts
    └── extract_items     ──► quality_raw_items     ──► transform_items     ──► quality_clean_items     ──► load_staging_items     ──► load_fact_items    ──┘
```

---

## 4. Custom Components

### 4.1 CSVFileSensor (`plugins/sensors/csv_file_sensor.py`)

Extends `BaseSensorOperator`. Pokes a configurable directory every `poke_interval` seconds and returns `True` only when all expected CSV filenames exist **and** each file exceeds `min_size_bytes`. This guards against race conditions where the source system begins writing a file before completing it.

**Key parameters**

| Parameter | Description |
|---|---|
| `data_dir` | Filesystem path (Jinja-templatable) |
| `filenames` | List of expected file names |
| `min_size_bytes` | Minimum file size to consider the file complete (default: 1) |

### 4.2 CSVExtractOperator (`plugins/operators/csv_extract_operator.py`)

Extends `BaseOperator`. Reads one CSV with `pandas.read_csv`, validates that all `required_columns` are present, then pushes the DataFrame as a JSON string to XCom. Warns if the XCom payload exceeds 50 MB (indicating the pipeline should be chunked).

### 4.3 DataQualityOperator (`plugins/operators/data_quality_operator.py`)

Extends `BaseOperator`. Pulls a DataFrame from XCom, runs a configurable list of `src.quality.checks` callables via `run_checks`, and fails the task (and thus the DAG) if any error-severity check fails. Warning-severity failures are logged but do not stop the pipeline.

### 4.4 PostgresUpsertOperator (`plugins/operators/postgres_upsert_operator.py`)

Extends `BaseOperator`. Pulls a DataFrame from XCom, resolves date columns, then calls `PostgresWarehouseHook.upsert_dataframe` which generates `INSERT … ON CONFLICT DO UPDATE` SQL in configurable chunk sizes (default 5 000 rows).

### 4.5 PostgresWarehouseHook (`plugins/hooks/postgres_warehouse_hook.py`)

Extends Airflow's built-in `PostgresHook`. Adds:

- **`get_sqlalchemy_engine()`** — lazy, pooled SQLAlchemy engine.
- **`upsert_dataframe()`** — chunked upsert with configurable conflict resolution.
- **`truncate_table()`** — used before staging table reloads.
- **`refresh_materialized_view()`** — wraps `REFRESH MATERIALIZED VIEW [CONCURRENTLY]`.
- **`query_to_df()`** — execute SQL and return result as a DataFrame.
- **`table_row_count()` / `table_exists()`** — diagnostic helpers.

---

## 5. SCD Type 2 — dim_customer

`dim_customer` uses Slowly Changing Dimension Type 2 to preserve the history of attribute changes for three tracked columns: `segment`, `city`, and `country`.

### How it works

```
Incoming batch:   customer_id=C001, segment=Premium, city=London

Query current:    SELECT * FROM dim_customer
                  WHERE customer_id='C001' AND is_current=TRUE
                  → row found: segment=Standard, city=London

Changed columns:  segment changed (Standard → Premium)

Step 1 – Expire:  UPDATE dim_customer
                  SET is_current=FALSE, effective_to=TODAY, _updated_at=NOW()
                  WHERE customer_key=<old_key>

Step 2 – Insert:  INSERT INTO dim_customer (
                    customer_id, ..., segment='Premium', city='London',
                    effective_from=TODAY, effective_to=NULL, is_current=TRUE
                  )
```

### Schema columns

| Column | Purpose |
|---|---|
| `customer_key` | Surrogate PK (BIGSERIAL) — unique per version of a customer |
| `customer_id` | Natural key — same across all versions of one customer |
| `effective_from` | Date this version became active |
| `effective_to` | Date this version was superseded (NULL = still current) |
| `is_current` | Boolean flag for fast "current record" filtering |

### Unique index

```sql
CREATE UNIQUE INDEX uq_dim_customer_current
    ON dim_customer (customer_id) WHERE is_current = TRUE;
```

This enforces at most one current row per customer at the database level, complementing the application-level SCD2 logic.

### Querying current vs. historical

```sql
-- Current customer attributes (most common)
SELECT * FROM dim_customer WHERE is_current = TRUE;

-- Historical snapshot at a specific date
SELECT * FROM dim_customer
WHERE  customer_id = 'C001'
  AND  effective_from <= '2023-06-01'
  AND  (effective_to IS NULL OR effective_to > '2023-06-01');
```

---

## 6. Data Quality Strategy

Data quality is enforced at two points in the pipeline — **before** transformation (raw) and **after** transformation (clean) — using a declarative check system in `src/quality/checks.py`.

### Check catalogue

| Check | Description | Typical usage |
|---|---|---|
| `check_not_empty(min_rows)` | DataFrame has at least `min_rows` rows | All datasets |
| `check_no_nulls(columns, max_null_pct)` | Null ratio per column is within threshold | PK and FK columns |
| `check_unique(columns)` | No duplicate values across the given column set | PK columns after transform |
| `check_value_in_set(column, allowed)` | Column values are all within an allowed set | `status`, `segment`, `category` |
| `check_range(column, min, max)` | Numeric column values fall within bounds | `gross_amount`, `unit_price` |
| `check_referential_integrity(column, refs)` | FK values exist in reference set | `customer_id`, `product_id` in items |

### Severity levels

- **error** — Fails the Airflow task; the DAG run is marked Failed. No data reaches the warehouse until the issue is resolved.
- **warning** — Logged and included in the quality report but does not halt the pipeline. Used for soft constraints like referential integrity where orphan rows are dropped rather than blocking.

### DataQualityReport

Every call to `run_checks()` returns a `DataQualityReport` with:

- `dataset` — logical name
- `row_count` — number of rows evaluated
- `results` — list of `QualityCheck` dataclasses
- `.failed` — error-severity failures
- `.warnings` — warning-severity failures
- `.is_ok` — True when no error-severity check failed
- `.summary()` — one-line human-readable string for logging and the Airflow XCom viewer

### Accessing reports

The `DataQualityOperator` pushes the report's `summary()` string to XCom under the key `quality_report`. Retrieve it from the Airflow UI under **Admin → XCom** or query:

```sql
SELECT key, value
FROM   xcom
WHERE  dag_id  = 'ecommerce_etl_daily'
  AND  task_id LIKE '%quality%'
  AND  execution_date = '2024-03-15';
```

---

## 7. Idempotency Guarantees

The pipeline is designed to be safe to re-run for the same logical date without producing duplicate or inconsistent data.

| Stage | Idempotency mechanism |
|---|---|
| Staging tables | `TRUNCATE … CASCADE` before every load; each run starts with a clean slate |
| `dim_product` | `INSERT … ON CONFLICT (product_id) DO UPDATE`; re-running the same batch overwrites the same row |
| `dim_customer` | SCD2 logic: the unique index on `(customer_id) WHERE is_current=TRUE` prevents duplicate current rows; no-change rows are skipped |
| `dim_date` | `INSERT … ON CONFLICT (date_key) DO NOTHING`; pre-populated once at bootstrap |
| `fact_orders` | `INSERT … ON CONFLICT (order_id) DO UPDATE`; safe to replay |
| `fact_order_items` | `INSERT … ON CONFLICT (order_item_id) DO UPDATE`; safe to replay |
| Mart views | `REFRESH MATERIALIZED VIEW CONCURRENTLY` is idempotent; refreshing twice produces the same result |

### Backfill safety

Airflow's backfill mechanism triggers multiple DAG runs for past dates. Because all loads are idempotent, a backfill is safe as long as the source CSV files for each date are available in `DATA_ROOT/<ds>/`.

---

## 8. Operational Runbook

See `docs/runbook.md` for the full operational runbook covering manual triggers, backfills, failure diagnosis, and warehouse queries.

### Quick reference

```bash
# Trigger today's run manually
airflow dags trigger ecommerce_etl_daily

# Backfill a date range
airflow dags backfill ecommerce_etl_daily \
    --start-date 2024-03-01 \
    --end-date   2024-03-31

# Bootstrap the warehouse schema (first-time setup)
docker compose exec airflow-worker python -m src.warehouse.bootstrap

# Initialise Airflow connections from .env
bash scripts/init_airflow_connections.sh

# Run the full test suite
python -m pytest tests/ -v --tb=short
```
