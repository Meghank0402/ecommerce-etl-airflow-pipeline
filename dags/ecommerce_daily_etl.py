"""ecommerce_daily_etl — Daily E-Commerce ETL Pipeline DAG.

Orchestrates the full extract → validate → transform → load → mart-refresh →
reconcile cycle for the e-commerce data warehouse.

Pipeline shape
--------------
csv_sensor
  └─► [extract_customers, extract_products, extract_orders, extract_order_items]
        └─► [validate_customers, validate_products, validate_orders,
             validate_order_items]
              └─► [transform_customers_task, transform_products_task]
                    └─► [load_dim_customers, load_dim_products]
                          └─► transform_orders_task
                                └─► validate_transformed_orders
                                      └─► [load_fact_orders_task,
                                           transform_order_items_task]
                                             └─► load_fact_order_items_task
                                                   └─► refresh_marts_task
                                                         └─► reconcile_task

Environment
-----------
DATA_ROOT
    Filesystem root containing the ``raw/`` sub-directory with source CSVs.
    Default: ``/opt/airflow/data``.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta
from typing import Any

import pandas as pd

# ---------------------------------------------------------------------------
# Airflow imports — wrapped in try/except so the module can be imported in a
# plain Python environment (e.g. IDE, tests) without a running Airflow install.
# ---------------------------------------------------------------------------
try:
    from airflow.decorators import dag, task
    from airflow.models import DAG
    from airflow.utils.dates import days_ago

    _AIRFLOW_AVAILABLE = True
except ImportError:  # pragma: no cover
    _AIRFLOW_AVAILABLE = False

try:
    from plugins.sensors.csv_file_sensor import CSVFileSensor
    from plugins.operators.csv_extract_operator import CSVExtractOperator
    from plugins.operators.data_quality_operator import DataQualityOperator
    from plugins.operators.postgres_upsert_operator import PostgresUpsertOperator
    from plugins.hooks.postgres_warehouse_hook import PostgresWarehouseHook
except ImportError:  # pragma: no cover
    CSVFileSensor = None  # type: ignore[assignment,misc]
    CSVExtractOperator = None  # type: ignore[assignment,misc]
    DataQualityOperator = None  # type: ignore[assignment,misc]
    PostgresUpsertOperator = None  # type: ignore[assignment,misc]
    PostgresWarehouseHook = None  # type: ignore[assignment,misc]

try:
    from src.transform.customers import transform_customers
    from src.transform.products import transform_products
    from src.transform.orders import transform_orders, transform_order_items
except ImportError:  # pragma: no cover
    transform_customers = None  # type: ignore[assignment]
    transform_products = None  # type: ignore[assignment]
    transform_orders = None  # type: ignore[assignment]
    transform_order_items = None  # type: ignore[assignment]

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
DAG_ID = "ecommerce_daily_etl"
CONN_ID = "warehouse_postgres"
DATA_ROOT = os.getenv("DATA_ROOT", "/opt/airflow/data")
RAW_DIR = os.path.join(DATA_ROOT, "raw")

# Mart materialized views refreshed at the end of every run.
_MART_VIEWS: list[dict[str, Any]] = [
    {"view": "mart_daily_revenue", "concurrently": True},
    {"view": "mart_customer_ltv", "concurrently": True},
    {"view": "mart_top_products", "concurrently": False},
]

# Fact tables checked during reconciliation.
_RECONCILE_TABLES: list[str] = ["fact_orders", "fact_order_items"]

# ---------------------------------------------------------------------------
# Column contracts — used by CSVExtractOperator and DataQualityOperator.
# ---------------------------------------------------------------------------
_CUSTOMER_REQUIRED_COLS: list[str] = [
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "signup_date",
]
_PRODUCT_REQUIRED_COLS: list[str] = [
    "product_id",
    "product_name",
    "category",
    "unit_price",
    "cost",
]
_ORDER_REQUIRED_COLS: list[str] = [
    "order_id",
    "customer_id",
    "order_date",
    "status",
    "gross_amount",
]
_ORDER_ITEM_REQUIRED_COLS: list[str] = [
    "order_item_id",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
]

# ---------------------------------------------------------------------------
# Default DAG args
# ---------------------------------------------------------------------------
_DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
    "depends_on_past": False,
}


# ===========================================================================
# Helper: pull XCom JSON → DataFrame
# ===========================================================================

def _pull_df(ti: Any, task_id: str, xcom_key: str | None = None) -> pd.DataFrame:
    """Pull an XCom JSON payload and deserialise it into a DataFrame.

    Parameters
    ----------
    ti:
        Airflow task-instance object (from ``context["ti"]``).
    task_id:
        The upstream task whose XCom we want.
    xcom_key:
        The XCom key.  Defaults to ``task_id`` when *None*.

    Returns
    -------
    pd.DataFrame
        Deserialised DataFrame, or an empty DataFrame if XCom is missing.

    Raises
    ------
    ValueError
        If the XCom value is present but cannot be parsed.
    """
    key = xcom_key or task_id
    raw = ti.xcom_pull(task_ids=task_id, key=key)

    if raw is None:
        log.warning("XCom pull returned None for task_id=%s key=%s", task_id, key)
        return pd.DataFrame()

    if isinstance(raw, pd.DataFrame):
        return raw

    if isinstance(raw, list):
        return pd.DataFrame(raw)

    if isinstance(raw, str):
        try:
            records = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"Failed to parse XCom JSON from task '{task_id}' key '{key}': {exc}"
            ) from exc
        return pd.DataFrame(records)

    raise TypeError(
        f"Unexpected XCom type {type(raw).__name__!r} for task '{task_id}' key '{key}'"
    )


def _push_df(ti: Any, key: str, df: pd.DataFrame) -> str:
    """Serialise *df* to JSON and push it to XCom.

    Parameters
    ----------
    ti:
        Airflow task-instance object.
    key:
        XCom key to push under.
    df:
        DataFrame to serialise.

    Returns
    -------
    str
        The XCom key that was used.
    """
    payload = df.to_json(orient="records", date_format="iso", default_handler=str)
    ti.xcom_push(key=key, value=payload)
    log.info("Pushed %d rows to XCom key '%s'", len(df), key)
    return key


# ===========================================================================
# DAG definition
# ===========================================================================

@dag(
    dag_id=DAG_ID,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=_DEFAULT_ARGS,
    tags=["ecommerce", "etl", "daily"],
    doc_md=__doc__,
)
def ecommerce_daily_etl() -> None:
    """Top-level DAG factory — all task wiring lives here."""

    # -----------------------------------------------------------------------
    # 1. Sensor: wait for all source CSVs to land on the shared volume.
    # -----------------------------------------------------------------------
    csv_sensor = CSVFileSensor(
        task_id="csv_sensor",
        data_dir=RAW_DIR,
        filenames=[
            "customers.csv",
            "products.csv",
            "orders.csv",
            "order_items.csv",
        ],
        min_size_bytes=10,
        poke_interval=30,
        timeout=60 * 60,  # 1 hour
        mode="reschedule",
    )

    # -----------------------------------------------------------------------
    # 2. Extract: read each CSV and push to XCom.
    # -----------------------------------------------------------------------
    extract_customers = CSVExtractOperator(
        task_id="extract_customers",
        filepath_template=os.path.join(RAW_DIR, "customers.csv"),
        required_columns=_CUSTOMER_REQUIRED_COLS,
        parse_dates=["signup_date"],
        xcom_key="extract_customers",
    )

    extract_products = CSVExtractOperator(
        task_id="extract_products",
        filepath_template=os.path.join(RAW_DIR, "products.csv"),
        required_columns=_PRODUCT_REQUIRED_COLS,
        xcom_key="extract_products",
    )

    extract_orders = CSVExtractOperator(
        task_id="extract_orders",
        filepath_template=os.path.join(RAW_DIR, "orders.csv"),
        required_columns=_ORDER_REQUIRED_COLS,
        parse_dates=["order_date"],
        xcom_key="extract_orders",
    )

    extract_order_items = CSVExtractOperator(
        task_id="extract_order_items",
        filepath_template=os.path.join(RAW_DIR, "order_items.csv"),
        required_columns=_ORDER_ITEM_REQUIRED_COLS,
        xcom_key="extract_order_items",
    )

    # -----------------------------------------------------------------------
    # 3. Validate: run data-quality checks on raw extracts.
    # -----------------------------------------------------------------------
    validate_customers = DataQualityOperator(
        task_id="validate_customers",
        dataset_name="customers",
        source_task_id="extract_customers",
        source_xcom_key="extract_customers",
        pk_column="customer_id",
        required_columns=_CUSTOMER_REQUIRED_COLS,
    )

    validate_products = DataQualityOperator(
        task_id="validate_products",
        dataset_name="products",
        source_task_id="extract_products",
        source_xcom_key="extract_products",
        pk_column="product_id",
        required_columns=_PRODUCT_REQUIRED_COLS,
    )

    validate_orders = DataQualityOperator(
        task_id="validate_orders",
        dataset_name="orders",
        source_task_id="extract_orders",
        source_xcom_key="extract_orders",
        pk_column="order_id",
        required_columns=_ORDER_REQUIRED_COLS,
    )

    validate_order_items = DataQualityOperator(
        task_id="validate_order_items",
        dataset_name="order_items",
        source_task_id="extract_order_items",
        source_xcom_key="extract_order_items",
        pk_column="order_item_id",
        required_columns=_ORDER_ITEM_REQUIRED_COLS,
    )

    # -----------------------------------------------------------------------
    # 4. Transform: dimension tables (customers, products).
    # -----------------------------------------------------------------------

    @task(task_id="transform_customers_task")
    def transform_customers_task(**context: Any) -> str:
        """Pull raw customer XCom, apply business transforms, push result.

        Returns
        -------
        str
            XCom key under which the transformed DataFrame was pushed.
        """
        ti = context["ti"]
        raw_df = _pull_df(ti, task_id="extract_customers", xcom_key="extract_customers")

        if raw_df.empty:
            raise ValueError("transform_customers_task: received empty customer DataFrame")

        transformed_df = transform_customers(raw_df)

        if transformed_df.empty:
            raise ValueError(
                "transform_customers_task: transformation produced zero rows — "
                "check source data quality"
            )

        log.info(
            "Customer transform: %d raw → %d clean rows",
            len(raw_df),
            len(transformed_df),
        )
        return _push_df(ti, key="transform_customers_task", df=transformed_df)

    @task(task_id="transform_products_task")
    def transform_products_task(**context: Any) -> str:
        """Pull raw product XCom, apply business transforms, push result.

        Returns
        -------
        str
            XCom key under which the transformed DataFrame was pushed.
        """
        ti = context["ti"]
        raw_df = _pull_df(ti, task_id="extract_products", xcom_key="extract_products")

        if raw_df.empty:
            raise ValueError("transform_products_task: received empty product DataFrame")

        transformed_df = transform_products(raw_df)

        if transformed_df.empty:
            raise ValueError(
                "transform_products_task: transformation produced zero rows — "
                "check source data quality"
            )

        log.info(
            "Product transform: %d raw → %d clean rows",
            len(raw_df),
            len(transformed_df),
        )
        return _push_df(ti, key="transform_products_task", df=transformed_df)

    # -----------------------------------------------------------------------
    # 5. Load: dimension tables into the warehouse.
    # -----------------------------------------------------------------------
    load_dim_customers = PostgresUpsertOperator(
        task_id="load_dim_customers",
        table="dim_customer",
        conflict_columns=["customer_id"],
        source_task_id="transform_customers_task",
        source_xcom_key="transform_customers_task",
        schema="public",
        conn_id=CONN_ID,
        chunk_size=5_000,
        date_columns=["signup_date"],
    )

    load_dim_products = PostgresUpsertOperator(
        task_id="load_dim_products",
        table="dim_product",
        conflict_columns=["product_id"],
        source_task_id="transform_products_task",
        source_xcom_key="transform_products_task",
        schema="public",
        conn_id=CONN_ID,
        chunk_size=5_000,
    )

    # -----------------------------------------------------------------------
    # 6. Transform: orders fact table.
    # -----------------------------------------------------------------------

    @task(task_id="transform_orders_task")
    def transform_orders_task(**context: Any) -> str:
        """Pull raw orders XCom, apply fact-table transforms, push result.

        Returns
        -------
        str
            XCom key under which the transformed DataFrame was pushed.
        """
        ti = context["ti"]
        raw_df = _pull_df(ti, task_id="extract_orders", xcom_key="extract_orders")

        if raw_df.empty:
            raise ValueError("transform_orders_task: received empty orders DataFrame")

        transformed_df = transform_orders(raw_df)

        if transformed_df.empty:
            raise ValueError(
                "transform_orders_task: transformation produced zero rows — "
                "check source data quality"
            )

        log.info(
            "Orders transform: %d raw → %d clean rows",
            len(raw_df),
            len(transformed_df),
        )
        return _push_df(ti, key="transform_orders_task", df=transformed_df)

    # -----------------------------------------------------------------------
    # 7. Validate: transformed orders before loading.
    # -----------------------------------------------------------------------
    validate_transformed_orders = DataQualityOperator(
        task_id="validate_transformed_orders",
        dataset_name="transformed_orders",
        source_task_id="transform_orders_task",
        source_xcom_key="transform_orders_task",
        pk_column="order_id",
        required_columns=["order_id", "customer_id", "order_date", "net_amount"],
    )

    # -----------------------------------------------------------------------
    # 8. Load: orders fact table + transform order items in parallel.
    # -----------------------------------------------------------------------
    load_fact_orders_task = PostgresUpsertOperator(
        task_id="load_fact_orders_task",
        table="fact_orders",
        conflict_columns=["order_id"],
        source_task_id="transform_orders_task",
        source_xcom_key="transform_orders_task",
        schema="public",
        conn_id=CONN_ID,
        chunk_size=5_000,
        date_columns=["order_date"],
    )

    @task(task_id="transform_order_items_task")
    def transform_order_items_task(**context: Any) -> str:
        """Pull raw order-items XCom and the transformed orders, apply
        transforms, push result.

        The transformed orders DataFrame is required to perform referential-
        integrity validation (drop items whose parent order was rejected) and
        to propagate the ``date_key`` surrogate.

        Returns
        -------
        str
            XCom key under which the transformed DataFrame was pushed.
        """
        ti = context["ti"]

        raw_items_df = _pull_df(
            ti, task_id="extract_order_items", xcom_key="extract_order_items"
        )
        orders_df = _pull_df(
            ti, task_id="transform_orders_task", xcom_key="transform_orders_task"
        )

        if raw_items_df.empty:
            raise ValueError(
                "transform_order_items_task: received empty order-items DataFrame"
            )

        transformed_df = transform_order_items(raw_items_df, orders_df)

        if transformed_df.empty:
            raise ValueError(
                "transform_order_items_task: transformation produced zero rows — "
                "check source data quality"
            )

        log.info(
            "Order-items transform: %d raw → %d clean rows",
            len(raw_items_df),
            len(transformed_df),
        )
        return _push_df(ti, key="transform_order_items_task", df=transformed_df)

    # -----------------------------------------------------------------------
    # 9. Load: order-items fact table.
    # -----------------------------------------------------------------------
    load_fact_order_items_task = PostgresUpsertOperator(
        task_id="load_fact_order_items_task",
        table="fact_order_items",
        conflict_columns=["order_item_id"],
        source_task_id="transform_order_items_task",
        source_xcom_key="transform_order_items_task",
        schema="public",
        conn_id=CONN_ID,
        chunk_size=5_000,
    )

    # -----------------------------------------------------------------------
    # 10. Refresh analytical materialized views (marts).
    # -----------------------------------------------------------------------

    @task(task_id="refresh_marts_task")
    def refresh_marts_task(**context: Any) -> dict[str, str]:
        """Refresh all analytical materialized views.

        Iterates over ``_MART_VIEWS`` and calls
        ``PostgresWarehouseHook.refresh_materialized_view()`` for each entry.
        The ``concurrently`` flag is used where the view has a unique index,
        allowing reads to continue during the refresh.

        Returns
        -------
        dict[str, str]
            Mapping of ``{view_name: "ok" | "error: <message>"}`` for
            observability via XCom.

        Raises
        ------
        RuntimeError
            If one or more mart refreshes fail (after attempting all of them).
        """
        hook = PostgresWarehouseHook(warehouse_conn_id=CONN_ID)
        results: dict[str, str] = {}
        errors: list[str] = []

        for entry in _MART_VIEWS:
            view: str = entry["view"]
            concurrently: bool = entry.get("concurrently", False)
            try:
                log.info(
                    "Refreshing materialized view '%s' (concurrently=%s)",
                    view,
                    concurrently,
                )
                hook.refresh_materialized_view(view=view, concurrently=concurrently)
                results[view] = "ok"
                log.info("Refreshed '%s' successfully", view)
            except Exception as exc:  # noqa: BLE001
                msg = f"error: {exc}"
                results[view] = msg
                errors.append(f"{view}: {exc}")
                log.error("Failed to refresh materialized view '%s': %s", view, exc)

        if errors:
            raise RuntimeError(
                f"refresh_marts_task: {len(errors)} mart(s) failed to refresh — "
                + "; ".join(errors)
            )

        log.info("All %d mart(s) refreshed successfully", len(_MART_VIEWS))
        return results

    # -----------------------------------------------------------------------
    # 11. Reconcile: row-count sanity check and summary report.
    # -----------------------------------------------------------------------

    @task(task_id="reconcile_task")
    def reconcile_task(**context: Any) -> dict[str, int]:
        """Query row counts for all fact tables and log a reconciliation report.

        Connects to the warehouse via ``PostgresWarehouseHook`` and executes a
        ``COUNT(*)`` against each table in ``_RECONCILE_TABLES``.  Results are
        logged as a formatted summary table and pushed to XCom for downstream
        alerting or monitoring use.

        Returns
        -------
        dict[str, int]
            Mapping of ``{table_name: row_count}`` for each reconciled table.

        Raises
        ------
        RuntimeError
            If any table cannot be queried (e.g. it does not yet exist).
        """
        hook = PostgresWarehouseHook(warehouse_conn_id=CONN_ID)
        counts: dict[str, int] = {}
        errors: list[str] = []

        for table in _RECONCILE_TABLES:
            try:
                count = hook.table_row_count(table=table, schema="public")
                counts[table] = count
                log.info("Reconcile: %s = %d rows", table, count)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{table}: {exc}")
                log.error("Reconcile: failed to count '%s': %s", table, exc)

        if errors:
            raise RuntimeError(
                f"reconcile_task: could not query {len(errors)} table(s) — "
                + "; ".join(errors)
            )

        # Build summary report ------------------------------------------------
        separator = "-" * 42
        header = f"{'Table':<28} {'Row Count':>12}"
        lines = [
            "",
            "=" * 42,
            "  DAILY ETL RECONCILIATION REPORT",
            f"  Run date: {context['ds']}",
            "=" * 42,
            header,
            separator,
        ]
        for table, count in counts.items():
            lines.append(f"  {table:<26} {count:>12,}")
        lines += [separator, ""]
        log.info("\n".join(lines))

        return counts

    # -----------------------------------------------------------------------
    # Wire up the task graph.
    # -----------------------------------------------------------------------
    # Instantiate @task-decorated callables so we have task objects to chain.
    t_customers = transform_customers_task()
    t_products = transform_products_task()
    t_orders = transform_orders_task()
    t_order_items = transform_order_items_task()
    t_refresh = refresh_marts_task()
    t_reconcile = reconcile_task()

    # Stage 1: sensor → all extracts (fan-out)
    csv_sensor >> [
        extract_customers,
        extract_products,
        extract_orders,
        extract_order_items,
    ]

    # Stage 2: each extract → its corresponding validator
    extract_customers >> validate_customers
    extract_products >> validate_products
    extract_orders >> validate_orders
    extract_order_items >> validate_order_items

    # Stage 3: all validators must pass before any transform starts
    [validate_customers, validate_products] >> t_customers
    [validate_customers, validate_products] >> t_products

    # Stage 4: transforms → dimension loads (parallel)
    t_customers >> load_dim_customers
    t_products >> load_dim_products

    # Stage 5: both dimension loads must complete before order transform
    # (orders reference customer_id which must already be in dim_customer)
    [load_dim_customers, load_dim_products, validate_orders] >> t_orders

    # Stage 6: validate the transformed orders before loading
    t_orders >> validate_transformed_orders

    # Stage 7: fan-out — load orders AND transform order items in parallel
    validate_transformed_orders >> load_fact_orders_task
    validate_transformed_orders >> t_order_items

    # order-items transform also needs the validated raw order-items XCom
    validate_order_items >> t_order_items

    # Stage 8: order-items must wait for fact_orders to be loaded first
    # (FK constraint: fact_order_items.order_id → fact_orders.order_id)
    load_fact_orders_task >> load_fact_order_items_task
    t_order_items >> load_fact_order_items_task

    # Stage 9: refresh marts after all facts are loaded
    load_fact_order_items_task >> t_refresh

    # Stage 10: reconcile after marts are up to date
    t_refresh >> t_reconcile


# Instantiate the DAG so Airflow's scheduler can discover it.
dag_instance = ecommerce_daily_etl()
