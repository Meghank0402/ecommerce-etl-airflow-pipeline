"""Tests for src.transform.orders — both transform_orders and transform_order_items."""

from __future__ import annotations

import re
from datetime import date

import pandas as pd
import pytest

from src.transform.orders import transform_order_items, transform_orders

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_ORDERS_REQUIRED_COLUMNS = {
    "order_id",
    "customer_id",
    "order_date",
    "date_key",
    "status",
    "payment_method",
    "gross_amount",
    "discount_amount",
    "tax_amount",
    "net_amount",
    "currency",
}

_ITEMS_REQUIRED_COLUMNS = {
    "order_item_id",
    "order_id",
    "product_id",
    "date_key",
    "quantity",
    "unit_price",
    "line_discount",
    "line_revenue",
}

_DATE_KEY_RE = re.compile(r"^\d{8}$")


def _make_raw_orders(**overrides: object) -> pd.DataFrame:
    """Build a minimal valid raw-orders DataFrame, applying any ``overrides``."""
    data: dict[str, list] = {
        "order_id": ["ORD001", "ORD002", "ORD003"],
        "customer_id": ["C001", "C002", "C003"],
        "order_date": ["2024-03-01", "2024-03-02", "2024-03-03"],
        "status": ["placed", "shipped", "delivered"],
        "payment_method": ["credit_card", "paypal", "debit_card"],
        "gross_amount": [100.00, 200.00, 300.00],
        "discount_amount": [10.00, 0.00, 30.00],
        "tax_amount": [8.00, 16.00, 24.00],
        "currency": ["USD", "USD", "USD"],
    }
    for k, v in overrides.items():
        data[k] = v  # type: ignore[assignment]
    return pd.DataFrame(data)


def _make_raw_items(**overrides: object) -> pd.DataFrame:
    """Build a minimal valid raw-order-items DataFrame."""
    data: dict[str, list] = {
        "order_item_id": ["OI001", "OI002", "OI003"],
        "order_id": ["ORD001", "ORD001", "ORD002"],
        "product_id": ["P001", "P002", "P001"],
        "quantity": [2, 1, 3],
        "unit_price": [50.00, 100.00, 25.00],
        "line_discount": [5.00, 0.00, 0.00],
    }
    for k, v in overrides.items():
        data[k] = v  # type: ignore[assignment]
    return pd.DataFrame(data)


# ---------------------------------------------------------------------------
# transform_orders — column presence
# ---------------------------------------------------------------------------


def test_transform_orders_returns_expected_columns() -> None:
    """All required output columns must be present after transformation."""
    raw = _make_raw_orders()
    result = transform_orders(raw)
    assert _ORDERS_REQUIRED_COLUMNS.issubset(set(result.columns)), (
        f"Missing columns: {_ORDERS_REQUIRED_COLUMNS - set(result.columns)}"
    )


# ---------------------------------------------------------------------------
# transform_orders — deduplication
# ---------------------------------------------------------------------------


def test_transform_orders_deduplicates() -> None:
    """Duplicate order_id rows must be collapsed to a single row (last-wins)."""
    raw = _make_raw_orders(
        order_id=["ORD001", "ORD001", "ORD002"],
        gross_amount=[100.00, 999.00, 200.00],  # second ORD001 should win
    )
    result = transform_orders(raw)
    assert len(result) == 2, f"Expected 2 rows after dedup, got {len(result)}"
    dup_row = result[result["order_id"] == "ORD001"]
    assert len(dup_row) == 1
    # last-wins — the 999.00 row should survive
    assert float(dup_row["gross_amount"].iloc[0]) == 999.00


# ---------------------------------------------------------------------------
# transform_orders — drop negative gross amounts
# ---------------------------------------------------------------------------


def test_transform_orders_drops_invalid_amounts() -> None:
    """Rows with a negative gross_amount must be dropped entirely."""
    raw = _make_raw_orders(
        order_id=["ORD001", "ORD002", "ORD003"],
        gross_amount=[100.00, -5.00, 300.00],
    )
    result = transform_orders(raw)
    assert len(result) == 2, f"Expected 2 rows after dropping negative, got {len(result)}"
    assert "ORD002" not in result["order_id"].values


# ---------------------------------------------------------------------------
# transform_orders — net amount computation
# ---------------------------------------------------------------------------


def test_transform_orders_computes_net_amount() -> None:
    """net_amount must equal gross − discount + tax, rounded to 2 dp."""
    raw = _make_raw_orders(
        order_id=["ORD001"],
        customer_id=["C001"],
        order_date=["2024-06-15"],
        status=["placed"],
        payment_method=["credit_card"],
        gross_amount=[200.00],
        discount_amount=[20.00],
        tax_amount=[16.00],
        currency=["USD"],
    )
    result = transform_orders(raw)
    assert len(result) == 1
    expected_net = round(200.00 - 20.00 + 16.00, 2)  # 196.00
    actual_net = round(float(result["net_amount"].iloc[0]), 2)
    assert actual_net == expected_net, f"Expected net={expected_net}, got {actual_net}"


# ---------------------------------------------------------------------------
# transform_orders — status normalisation
# ---------------------------------------------------------------------------


def test_transform_orders_normalizes_status() -> None:
    """Unknown / unrecognised statuses must be coerced to 'placed'."""
    raw = _make_raw_orders(
        order_id=["ORD001", "ORD002", "ORD003"],
        status=["DELIVERED", "mystery_status", "Shipped"],
    )
    result = transform_orders(raw)
    status_values = result.set_index("order_id")["status"]
    assert status_values["ORD001"] == "delivered", "DELIVERED should normalise to 'delivered'"
    assert status_values["ORD002"] == "placed", "Unknown status should fall back to 'placed'"
    assert status_values["ORD003"] == "shipped", "Shipped should normalise to 'shipped'"


# ---------------------------------------------------------------------------
# transform_orders — date_key format
# ---------------------------------------------------------------------------


def test_transform_orders_generates_date_key() -> None:
    """date_key must be an 8-digit integer in YYYYMMDD format."""
    raw = _make_raw_orders(
        order_date=["2024-01-05", "2024-12-31", "2020-02-29"],
    )
    result = transform_orders(raw)
    for _, row in result.iterrows():
        dk = str(row["date_key"])
        assert _DATE_KEY_RE.match(dk), f"date_key {dk!r} does not match YYYYMMDD"

    # Spot-check a known value
    row_1 = result[result["order_id"] == "ORD001"].iloc[0]
    assert int(row_1["date_key"]) == 20240105


# ---------------------------------------------------------------------------
# transform_orders — empty input
# ---------------------------------------------------------------------------


def test_transform_orders_empty_input_returns_empty() -> None:
    """An empty input DataFrame must return an empty DataFrame with the correct schema."""
    result = transform_orders(pd.DataFrame())
    assert result.empty, "Result should be empty for empty input"
    assert _ORDERS_REQUIRED_COLUMNS.issubset(set(result.columns)), (
        f"Missing columns in empty result: {_ORDERS_REQUIRED_COLUMNS - set(result.columns)}"
    )


# ---------------------------------------------------------------------------
# transform_order_items — line_revenue computation
# ---------------------------------------------------------------------------


def test_transform_order_items_computes_line_revenue() -> None:
    """line_revenue = quantity × unit_price − line_discount, rounded to 2 dp."""
    raw_items = _make_raw_items(
        order_item_id=["OI001"],
        order_id=["ORD001"],
        product_id=["P001"],
        quantity=[3],
        unit_price=[25.00],
        line_discount=[7.50],
    )
    # Build a minimal orders DataFrame so the FK join passes
    orders = transform_orders(
        _make_raw_orders(
            order_id=["ORD001"],
            customer_id=["C001"],
            order_date=["2024-04-10"],
            status=["placed"],
            payment_method=["credit_card"],
            gross_amount=[75.00],
            discount_amount=[7.50],
            tax_amount=[6.00],
            currency=["USD"],
        )
    )
    result = transform_order_items(raw_items, orders)
    assert len(result) == 1
    expected_revenue = round(3 * 25.00 - 7.50, 2)  # 67.50
    actual_revenue = round(float(result["line_revenue"].iloc[0]), 2)
    assert actual_revenue == expected_revenue, f"Expected {expected_revenue}, got {actual_revenue}"


# ---------------------------------------------------------------------------
# transform_order_items — orphan filtering
# ---------------------------------------------------------------------------


def test_transform_order_items_filters_orphaned_items() -> None:
    """Items whose order_id is not present in the orders DataFrame must be dropped."""
    raw_items = _make_raw_items(
        order_item_id=["OI001", "OI002", "OI003"],
        order_id=["ORD001", "ORD999", "ORD001"],  # ORD999 is an orphan
        product_id=["P001", "P002", "P003"],
        quantity=[1, 2, 1],
        unit_price=[50.00, 30.00, 20.00],
        line_discount=[0.00, 0.00, 0.00],
    )
    orders = transform_orders(
        _make_raw_orders(
            order_id=["ORD001"],
            customer_id=["C001"],
            order_date=["2024-05-01"],
            status=["placed"],
            payment_method=["credit_card"],
            gross_amount=[90.00],
            discount_amount=[0.00],
            tax_amount=[7.20],
            currency=["USD"],
        )
    )
    result = transform_order_items(raw_items, orders)
    assert "ORD999" not in result["order_id"].values, "Orphaned item for ORD999 should be dropped"
    assert len(result) == 2, f"Expected 2 valid items, got {len(result)}"


# ---------------------------------------------------------------------------
# transform_order_items — output schema
# ---------------------------------------------------------------------------


def test_transform_order_items_returns_expected_columns() -> None:
    """All required output columns must be present in the items result."""
    raw_items = _make_raw_items()
    orders = transform_orders(_make_raw_orders())
    result = transform_order_items(raw_items, orders)
    assert _ITEMS_REQUIRED_COLUMNS.issubset(set(result.columns)), (
        f"Missing columns: {_ITEMS_REQUIRED_COLUMNS - set(result.columns)}"
    )


def test_transform_order_items_empty_input_returns_empty() -> None:
    """An empty items DataFrame must return an empty DataFrame with the correct schema."""
    orders = transform_orders(_make_raw_orders())
    result = transform_order_items(pd.DataFrame(), orders)
    assert result.empty
    assert _ITEMS_REQUIRED_COLUMNS.issubset(set(result.columns))
