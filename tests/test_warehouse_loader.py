"""Lightweight unit tests for src.warehouse.loader.WarehouseLoader.

The SQLAlchemy engine and all DB interactions are mocked so these tests run
without a live database connection.  The actual WarehouseLoader API is:

    loader.load_staging(df, staging_table: str) -> int
    loader.load_dimension_customers(df) -> int
    loader.load_dimension_products(df) -> int
    loader.load_fact_orders(df) -> int
    loader.load_fact_order_items(df) -> int
    loader.refresh_marts() -> None   (refreshes mart_daily_revenue,
                                      mart_customer_ltv, mart_top_products)
"""

from __future__ import annotations

from unittest.mock import MagicMock, call, patch

import pandas as pd
import pytest

# We reload the module inside each test so that monkeypatching create_engine
# at the module level stays isolated between tests.


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_engine() -> MagicMock:
    """Return a MagicMock that satisfies the SQLAlchemy engine interface."""
    engine = MagicMock()

    # engine.begin() is used as a context manager → yield a mock connection
    begin_cm = MagicMock()
    begin_conn = MagicMock()
    begin_cm.__enter__ = MagicMock(return_value=begin_conn)
    begin_cm.__exit__ = MagicMock(return_value=False)
    engine.begin.return_value = begin_cm

    # engine.connect() is used as a context manager for AUTOCOMMIT refresh
    connect_cm = MagicMock()
    connect_conn = MagicMock()
    connect_conn.execution_options.return_value = connect_conn  # fluent
    connect_cm.__enter__ = MagicMock(return_value=connect_conn)
    connect_cm.__exit__ = MagicMock(return_value=False)
    engine.connect.return_value = connect_cm

    return engine


def _import_loader(mock_engine: MagicMock):
    """Import (or reload) WarehouseLoader with create_engine patched out."""
    import importlib

    with patch("src.warehouse.loader.sa.create_engine", return_value=mock_engine):
        import src.warehouse.loader as mod

        importlib.reload(mod)
        return mod.WarehouseLoader


def _build_loader(mock_engine: MagicMock):
    """Return a WarehouseLoader instance backed by *mock_engine*."""
    WarehouseLoader = _import_loader(mock_engine)
    return WarehouseLoader(engine=mock_engine)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def mock_engine() -> MagicMock:
    return _make_engine()


@pytest.fixture()
def orders_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "order_id": ["ORD001", "ORD002"],
            "customer_id": ["C001", "C002"],
            "gross_amount": [100.00, 200.00],
            "net_amount": [90.00, 180.00],
            "status": ["placed", "delivered"],
        }
    )


@pytest.fixture()
def products_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "product_id": ["P001", "P002", "P003"],
            "product_name": ["Widget A", "Widget B", "Widget C"],
            "category": ["Electronics", "Apparel", "Home"],
            "sub_category": ["Audio", "Footwear", "Kitchen"],
            "brand": ["BrandX", "BrandY", "BrandZ"],
            "unit_price": [29.99, 49.99, 14.99],
            "cost": [12.00, 22.00, 5.50],
            "margin_pct": [0.5998, 0.5598, 0.6330],
            "is_active": [True, True, False],
        }
    )


# ---------------------------------------------------------------------------
# test_load_staging_truncates_and_inserts
# ---------------------------------------------------------------------------


def test_load_staging_truncates_and_inserts(
    mock_engine: MagicMock,
    orders_df: pd.DataFrame,
) -> None:
    """load_staging must TRUNCATE the target staging table then insert all rows."""
    loader = _build_loader(mock_engine)

    # Patch DataFrame.to_sql so no real DB call is made
    with patch("pandas.DataFrame.to_sql") as mock_to_sql:
        row_count = loader.load_staging(orders_df, staging_table="stg_orders")

    # to_sql must have been called
    assert mock_to_sql.called, "Expected DataFrame.to_sql to be called during staging insert"

    # engine.begin() must have been entered (i.e. a transaction started)
    mock_engine.begin.assert_called()

    # The TRUNCATE statement must have been sent via conn.execute
    begin_conn = mock_engine.begin.return_value.__enter__.return_value
    execute_sqls = [str(c) for c in begin_conn.execute.call_args_list]
    full_sql = " ".join(execute_sqls).upper()
    assert "TRUNCATE" in full_sql, (
        f"Expected a TRUNCATE statement, got execute calls: {execute_sqls}"
    )
    assert "STG_ORDERS" in full_sql, (
        f"Expected 'stg_orders' in TRUNCATE statement, got: {full_sql}"
    )

    # Return value should equal the number of rows in the DataFrame
    assert row_count == len(orders_df)


def test_load_staging_rejects_unknown_table(
    mock_engine: MagicMock,
    orders_df: pd.DataFrame,
) -> None:
    """load_staging must raise ValueError for an unrecognised staging table name."""
    loader = _build_loader(mock_engine)
    with pytest.raises(ValueError, match="Unknown staging table"):
        loader.load_staging(orders_df, staging_table="not_a_staging_table")


def test_load_staging_empty_df_returns_zero(mock_engine: MagicMock) -> None:
    """load_staging on an empty DataFrame must skip the DB write and return 0."""
    loader = _build_loader(mock_engine)
    result = loader.load_staging(pd.DataFrame(), staging_table="stg_customers")
    assert result == 0


# ---------------------------------------------------------------------------
# test_load_dimension_products_upserts
# ---------------------------------------------------------------------------


def test_load_dimension_products_upserts(
    mock_engine: MagicMock,
    products_df: pd.DataFrame,
) -> None:
    """load_dimension_products must execute an INSERT … ON CONFLICT upsert."""
    loader = _build_loader(mock_engine)
    result = loader.load_dimension_products(products_df)

    # The upsert goes through engine.begin() → conn.execute
    mock_engine.begin.assert_called()
    begin_conn = mock_engine.begin.return_value.__enter__.return_value
    assert begin_conn.execute.called, "Expected conn.execute to be called for upsert"

    # Inspect the SQL that was executed
    executed_sqls = [str(c) for c in begin_conn.execute.call_args_list]
    full_sql = " ".join(executed_sqls).upper()

    assert "DIM_PRODUCT" in full_sql, (
        f"Expected 'dim_product' in executed SQL, got: {full_sql}"
    )
    assert "ON CONFLICT" in full_sql, (
        f"Expected 'ON CONFLICT' in executed SQL (upsert), got: {full_sql}"
    )
    assert "PRODUCT_ID" in full_sql, (
        f"Expected conflict column 'product_id' in SQL, got: {full_sql}"
    )

    # Row count must match input
    assert result == len(products_df)


def test_load_dimension_products_empty_df_returns_zero(mock_engine: MagicMock) -> None:
    """load_dimension_products on an empty DataFrame must return 0 without querying."""
    loader = _build_loader(mock_engine)
    result = loader.load_dimension_products(pd.DataFrame())
    assert result == 0


# ---------------------------------------------------------------------------
# test_refresh_marts_executes_refresh_statements
# ---------------------------------------------------------------------------


def test_refresh_marts_executes_refresh_statements(mock_engine: MagicMock) -> None:
    """refresh_marts must execute REFRESH MATERIALIZED VIEW for every mart view."""
    loader = _build_loader(mock_engine)
    loader.refresh_marts()

    # refresh_marts uses engine.connect() with AUTOCOMMIT isolation
    mock_engine.connect.assert_called()
    connect_conn = mock_engine.connect.return_value.__enter__.return_value

    # Gather all SQL strings passed to conn.execute
    executed_sqls = [str(c) for c in connect_conn.execute.call_args_list]
    full_sql = " ".join(executed_sqls).upper()

    assert "REFRESH MATERIALIZED VIEW" in full_sql, (
        f"Expected REFRESH MATERIALIZED VIEW, got: {full_sql}"
    )

    expected_views = ["MART_DAILY_REVENUE", "MART_CUSTOMER_LTV", "MART_TOP_PRODUCTS"]
    for view in expected_views:
        assert view in full_sql, (
            f"Expected mart view '{view}' to be refreshed, got: {full_sql}"
        )


def test_refresh_marts_call_count(mock_engine: MagicMock) -> None:
    """refresh_marts must issue exactly one REFRESH per materialized view (3 total)."""
    loader = _build_loader(mock_engine)
    loader.refresh_marts()

    connect_conn = mock_engine.connect.return_value.__enter__.return_value
    refresh_calls = [
        c for c in connect_conn.execute.call_args_list
        if "REFRESH" in str(c).upper()
    ]
    assert len(refresh_calls) == 3, (
        f"Expected 3 REFRESH calls (one per mart), got {len(refresh_calls)}"
    )


def test_refresh_marts_uses_concurrently(mock_engine: MagicMock) -> None:
    """REFRESH MATERIALIZED VIEW must use the CONCURRENTLY option for zero-downtime."""
    loader = _build_loader(mock_engine)
    loader.refresh_marts()

    connect_conn = mock_engine.connect.return_value.__enter__.return_value
    executed_sqls = [str(c) for c in connect_conn.execute.call_args_list]
    full_sql = " ".join(executed_sqls).upper()

    assert "CONCURRENTLY" in full_sql, (
        f"Expected CONCURRENTLY in REFRESH statement(s), got: {full_sql}"
    )


# ---------------------------------------------------------------------------
# Missing-column validation
# ---------------------------------------------------------------------------


def test_load_dimension_products_missing_columns_raises(mock_engine: MagicMock) -> None:
    """load_dimension_products must raise ValueError if required columns are absent."""
    loader = _build_loader(mock_engine)
    bad_df = pd.DataFrame({"product_id": ["P001"], "product_name": ["Widget"]})
    with pytest.raises(ValueError, match="missing required columns"):
        loader.load_dimension_products(bad_df)
