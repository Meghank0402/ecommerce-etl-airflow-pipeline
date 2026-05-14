# Operational Runbook: E-Commerce ETL Airflow Pipeline

## Table of Contents

1. [Prerequisites](#1-prerequisites)
2. [Manual Trigger](#2-manual-trigger)
3. [Backfilling a Date Range](#3-backfilling-a-date-range)
4. [Common Failure Scenarios and Fixes](#4-common-failure-scenarios-and-fixes)
5. [Data Quality Reports in the Airflow UI](#5-data-quality-reports-in-the-airflow-ui)
6. [Querying the Warehouse](#6-querying-the-warehouse)
7. [First-Time Setup Checklist](#7-first-time-setup-checklist)

---

## 1. Prerequisites

| Tool | Minimum version |
|---|---|
| Docker Desktop | 4.x |
| Docker Compose | 2.x |
| Python | 3.11 |
| Apache Airflow | 2.7 |

The stack is managed with Docker Compose. All commands below assume the containers are running (`docker compose up -d`).

```bash
# Verify containers are healthy
docker compose ps

# Tail Airflow logs
docker compose logs -f airflow-worker
```

---

## 2. Manual Trigger

### Via the Airflow UI

1. Open `http://localhost:8080` in your browser.
2. Log in with the credentials from `.env` (`_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD`, default `airflow/airflow`).
3. Navigate to **DAGs** and find `ecommerce_etl_daily`.
4. Click the **Trigger DAG** button (play icon on the right side of the row).
5. In the pop-up, optionally set a **logical date** (defaults to today) and any configuration overrides, then click **Trigger**.

### Via the CLI

```bash
# Trigger with today's logical date
docker compose exec airflow-webserver \
    airflow dags trigger ecommerce_etl_daily

# Trigger for a specific logical date
docker compose exec airflow-webserver \
    airflow dags trigger ecommerce_etl_daily \
    --logical-date 2024-03-15T00:00:00+00:00

# Trigger with a JSON config override (e.g. custom data directory)
docker compose exec airflow-webserver \
    airflow dags trigger ecommerce_etl_daily \
    --conf '{"data_root": "/opt/airflow/data/manual/2024-03-15"}'
```

### Checking run status

```bash
# List the last 10 DAG runs
docker compose exec airflow-webserver \
    airflow dags list-runs \
    --dag-id ecommerce_etl_daily \
    --no-backfill \
    -o table | head -15

# Watch task states for a specific run
docker compose exec airflow-webserver \
    airflow tasks states-for-dag-run \
    ecommerce_etl_daily \
    2024-03-15T00:00:00+00:00
```

---

## 3. Backfilling a Date Range

Backfill is safe because all load tasks are idempotent (see `docs/architecture.md` §7).

### Requirements before backfilling

1. Source CSV files for each date must exist in `DATA_ROOT/<YYYY-MM-DD>/` (or wherever the DAG's file sensor is pointed).
2. The warehouse schema must already be bootstrapped (`scripts/init_airflow_connections.sh` and `python -m src.warehouse.bootstrap`).

### Running a backfill

```bash
# Backfill March 2024 (inclusive)
docker compose exec airflow-webserver \
    airflow dags backfill ecommerce_etl_daily \
    --start-date 2024-03-01 \
    --end-date   2024-03-31

# Backfill with increased parallelism (run up to 4 dates concurrently)
docker compose exec airflow-webserver \
    airflow dags backfill ecommerce_etl_daily \
    --start-date 2024-03-01 \
    --end-date   2024-03-31 \
    --max-active-runs 4

# Re-run failed runs only (skip successful ones)
docker compose exec airflow-webserver \
    airflow dags backfill ecommerce_etl_daily \
    --start-date 2024-03-01 \
    --end-date   2024-03-31 \
    --rerun-failed-tasks
```

### Monitoring a backfill

Navigate to the **DAG Runs** view in the Airflow UI. Backfill runs are tagged with `backfill` in the `run_type` column. You can filter by run type and status.

For large backfills, monitor warehouse row counts periodically:

```sql
-- Check progress: fact_orders rows by month
SELECT
    date_trunc('month', order_date)::date AS month,
    COUNT(*)                              AS order_count
FROM fact_orders fo
JOIN dim_date    dd ON fo.date_key = dd.date_key
GROUP BY 1
ORDER BY 1;
```

---

## 4. Common Failure Scenarios and Fixes

### 4.1 CSVFileSensor times out

**Symptom**: The `csv_sensor` task is stuck in `running` state for a long time, eventually failing with `AirflowSensorTimeout`.

**Cause**: One or more source CSV files are missing or undersized in the expected data directory.

**Fix**:

```bash
# Check what files are present for the run date
ls -lh /opt/airflow/data/<YYYY-MM-DD>/

# Expected files:
#   customers.csv
#   products.csv
#   orders.csv
#   order_items.csv

# If files are missing, copy/restore them then re-trigger or clear the sensor task:
docker compose exec airflow-webserver \
    airflow tasks clear ecommerce_etl_daily \
    --task-ids csv_sensor \
    --start-date 2024-03-15 \
    --end-date   2024-03-15
```

### 4.2 DataQualityError: check fails on raw data

**Symptom**: A `quality_raw_*` task fails with `DataQualityError: Dataset '...' failed N checks`.

**Cause**: The source CSV contains unexpected data — nulls in required columns, out-of-range values, or entirely empty files.

**Fix**:

1. Open the failed task in the Airflow UI and read the **Log** tab. The check name and metric are logged.
2. Inspect the source CSV for the failing dataset.
3. If the issue is in the source system, coordinate with the upstream team to produce a corrected file.
4. Once the file is fixed, clear the failed task (and all downstream tasks) and re-run:

```bash
docker compose exec airflow-webserver \
    airflow tasks clear ecommerce_etl_daily \
    --task-ids quality_raw_customers \
    --downstream \
    --start-date 2024-03-15 \
    --end-date   2024-03-15
```

### 4.3 DataQualityError: check fails on transformed data

**Symptom**: A `quality_clean_*` task fails after transformation.

**Cause**: A bug in the transform layer produces invalid output (e.g. duplicate PKs, nulls in computed columns).

**Fix**:

1. Read the task log and identify which check failed and the metric value.
2. Reproduce locally:

```python
import pandas as pd
from src.transform.orders import transform_orders

raw = pd.read_csv("/path/to/orders.csv")
result = transform_orders(raw)
print(result[result.duplicated("order_id")])  # inspect duplicates
```

3. Fix the transform function, add a regression test in `tests/test_transform_orders.py`, and deploy.
4. Clear the failed task and re-run.

### 4.4 Database connection error

**Symptom**: Any task that writes to the warehouse fails with `psycopg2.OperationalError` or `sqlalchemy.exc.OperationalError`.

**Cause**: The warehouse Postgres container is not reachable, the connection parameters are wrong, or the database is not initialized.

**Fix**:

```bash
# Check the warehouse container is running
docker compose ps postgres-warehouse

# Test the connection from the worker container
docker compose exec airflow-worker \
    python -c "
import psycopg2, os
conn = psycopg2.connect(
    host=os.environ['WAREHOUSE_HOST'],
    port=os.environ['WAREHOUSE_PORT'],
    user=os.environ['WAREHOUSE_USER'],
    password=os.environ['WAREHOUSE_PASSWORD'],
    dbname=os.environ['WAREHOUSE_DB'],
)
print('Connected OK. Server version:', conn.server_version)
conn.close()
"

# If the schema isn't initialised:
docker compose exec airflow-worker python -m src.warehouse.bootstrap

# If the Airflow connection record is wrong, re-run:
bash scripts/init_airflow_connections.sh
```

### 4.5 XCom payload too large

**Symptom**: A transform task fails or the Airflow metadata database becomes slow; logs contain a warning like `XCom payload is X MB`.

**Cause**: The source CSV for this run is unusually large. XCom stores values in the Airflow metadata DB, which has practical size limits.

**Fix**:

Option A — use the Airflow XCom backend with S3 or GCS for large payloads (recommended for production).

Option B — split the large CSV into daily chunks before the sensor runs.

Option C — temporarily increase the Airflow metadata DB limits and add chunking to the DAG:

```python
# In the DAG, add chunksize parameter to CSVExtractOperator
CSVExtractOperator(
    task_id="extract_orders",
    filepath_template="/opt/airflow/data/{{ ds }}/orders.csv",
    chunksize=50_000,   # process in 50k-row batches
    ...
)
```

### 4.6 Materialized view refresh fails

**Symptom**: The `refresh_marts` task fails with `psycopg2.errors.ObjectNotInPrerequisiteState` or a lock timeout.

**Cause**: A concurrent query is holding a lock on the view, or the unique index required by `REFRESH … CONCURRENTLY` is missing.

**Fix**:

```sql
-- Check for blocking queries
SELECT pid, state, wait_event, query
FROM   pg_stat_activity
WHERE  state != 'idle'
ORDER  BY query_start;

-- Terminate a blocking query (replace <pid> with the actual PID)
SELECT pg_terminate_backend(<pid>);

-- Verify the unique index exists
SELECT indexname, indexdef
FROM   pg_indexes
WHERE  tablename IN ('mart_daily_revenue','mart_customer_ltv','mart_top_products');
```

If the index is missing, re-run the DDL:

```bash
docker compose exec postgres-warehouse \
    psql -U warehouse -d ecommerce_dw -f /opt/airflow/sql/schema/004_marts.sql
```

---

## 5. Data Quality Reports in the Airflow UI

Every `DataQualityOperator` task pushes a `quality_report` summary string to XCom at the end of its run, whether it passes or fails.

### Viewing via the UI

1. Open `http://localhost:8080`.
2. Click on the DAG `ecommerce_etl_daily` → select a DAG run → click on a quality task (e.g. `quality_raw_orders`).
3. Open the **XCom** tab on the task detail page.
4. Look for the key `quality_report`. The value is a one-line summary string, for example:

   ```
   [orders] 5 checks (0 failed, 0 warnings) over 12,450 rows
   ```

5. For the full check-by-check breakdown, open the **Log** tab — every check result is logged at INFO level.

### Querying XCom directly

```sql
-- Connect to the Airflow metadata DB
-- (default: postgresql://airflow:airflow@postgres-meta:5432/airflow)

SELECT
    xi.dag_id,
    xi.task_id,
    xi.execution_date,
    xi.key,
    xi.value
FROM xcom xi
WHERE xi.dag_id  = 'ecommerce_etl_daily'
  AND xi.key     = 'quality_report'
  AND xi.execution_date >= NOW() - INTERVAL '7 days'
ORDER BY xi.execution_date DESC, xi.task_id;
```

### Interpreting the report

| Field | Meaning |
|---|---|
| `N checks` | Total number of quality rules evaluated |
| `N failed` | Error-severity rules that did not pass (if > 0, task failed) |
| `N warnings` | Warning-severity rules that did not pass (pipeline continued) |
| `over N rows` | Row count of the DataFrame that was checked |

---

## 6. Querying the Warehouse

Connect to the warehouse Postgres instance:

```bash
# Via Docker Compose
docker compose exec postgres-warehouse \
    psql -U warehouse -d ecommerce_dw

# Via psql directly (if port 5433 is mapped to host)
psql -h localhost -p 5433 -U warehouse -d ecommerce_dw
```

### Common analytical queries

#### Daily revenue summary

```sql
SELECT
    report_date,
    total_orders,
    unique_customers,
    gross_revenue,
    total_discounts,
    net_revenue,
    avg_order_value,
    cancelled_orders
FROM mart_daily_revenue
WHERE report_date >= CURRENT_DATE - INTERVAL '30 days'
ORDER BY report_date DESC;
```

#### Top 10 customers by lifetime value

```sql
SELECT
    customer_id,
    first_name || ' ' || last_name AS full_name,
    segment,
    country,
    total_orders,
    lifetime_value,
    avg_order_value,
    first_order_date,
    last_order_date
FROM mart_customer_ltv
ORDER BY lifetime_value DESC NULLS LAST
LIMIT 10;
```

#### Top products by revenue (last 90 days)

```sql
SELECT
    p.product_name,
    p.category,
    p.brand,
    SUM(oi.line_revenue) AS revenue_90d,
    SUM(oi.quantity)     AS units_90d
FROM fact_order_items oi
JOIN dim_product p  ON oi.product_key = p.product_key
JOIN dim_date    d  ON oi.date_key    = d.date_key
WHERE d.full_date >= CURRENT_DATE - INTERVAL '90 days'
GROUP BY p.product_name, p.category, p.brand
ORDER BY revenue_90d DESC
LIMIT 20;
```

#### Orders for a specific customer (including history)

```sql
-- All orders for customer C001, with their segment at time of order (SCD2)
SELECT
    o.order_id,
    d.full_date   AS order_date,
    c.segment     AS segment_at_order_time,
    c.effective_from,
    c.effective_to,
    o.gross_amount,
    o.net_amount,
    o.status
FROM fact_orders o
JOIN dim_date     d ON o.date_key     = d.date_key
JOIN dim_customer c ON o.customer_key = c.customer_key
WHERE c.customer_id = 'C001'
ORDER BY d.full_date;
```

#### Check staging layer row counts after a run

```sql
SELECT 'stg_customers'  AS table_name, COUNT(*) AS rows FROM staging.stg_customers
UNION ALL
SELECT 'stg_products',               COUNT(*)          FROM staging.stg_products
UNION ALL
SELECT 'stg_orders',                 COUNT(*)          FROM staging.stg_orders
UNION ALL
SELECT 'stg_order_items',            COUNT(*)          FROM staging.stg_order_items;
```

#### Verify mart freshness

```sql
-- Check when each mart was last updated (requires pg_stat_user_tables)
SELECT
    schemaname,
    relname       AS view_name,
    last_vacuum,
    last_analyze,
    n_live_tup    AS approximate_rows
FROM pg_stat_user_tables
WHERE relname IN ('mart_daily_revenue', 'mart_customer_ltv', 'mart_top_products')
ORDER BY relname;
```

---

## 7. First-Time Setup Checklist

Use this checklist when deploying the pipeline to a new environment.

```
[ ] 1. Clone the repository and copy .env.example to .env; fill in all secrets.

[ ] 2. Start the stack:
        docker compose up -d --build

[ ] 3. Wait for the Airflow init container to complete:
        docker compose logs -f airflow-init

[ ] 4. Bootstrap the warehouse schema and dim_date:
        docker compose exec airflow-worker python -m src.warehouse.bootstrap

[ ] 5. Register Airflow connections:
        docker compose exec airflow-webserver \
            bash /opt/airflow/scripts/init_airflow_connections.sh

[ ] 6. Verify the connection works:
        docker compose exec airflow-webserver \
            airflow connections test warehouse_postgres

[ ] 7. Copy the first batch of source CSVs into DATA_ROOT:
        docker compose exec airflow-worker \
            python data/generate_sample_data.py   # local dev only

[ ] 8. Trigger the DAG:
        docker compose exec airflow-webserver \
            airflow dags trigger ecommerce_etl_daily

[ ] 9. Monitor the run in the Airflow UI (http://localhost:8080).

[ ] 10. Verify warehouse row counts:
        docker compose exec postgres-warehouse \
            psql -U warehouse -d ecommerce_dw -c "
                SELECT 'fact_orders', COUNT(*) FROM fact_orders
                UNION ALL
                SELECT 'fact_order_items', COUNT(*) FROM fact_order_items
                UNION ALL
                SELECT 'dim_customer', COUNT(*) FROM dim_customer
                UNION ALL
                SELECT 'dim_product',  COUNT(*) FROM dim_product;
            "

[ ] 11. Run the test suite to confirm no regressions:
        python -m pytest tests/ -v --tb=short
```
