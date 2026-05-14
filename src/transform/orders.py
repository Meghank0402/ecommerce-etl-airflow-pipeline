"""Order and order-item fact transformations."""

from __future__ import annotations

import pandas as pd

from src.logger import get_logger
from src.utils.date_utils import to_date_key

log = get_logger(__name__)

_VALID_STATUSES = {"placed", "shipped", "delivered", "cancelled", "refunded", "returned"}
_VALID_PAYMENT_METHODS = {"credit_card", "debit_card", "paypal", "bank_transfer", "wallet"}


def transform_orders(raw: pd.DataFrame) -> pd.DataFrame:
    """Transform raw orders into ``fact_orders`` schema.

    Output columns:

        order_id        str (natural key)
        customer_id     str (FK → dim_customer)
        order_date      date
        date_key        int (FK → dim_date)
        status          str
        payment_method  str
        gross_amount    decimal(12,2)
        discount_amount decimal(12,2)
        tax_amount      decimal(12,2)
        net_amount      decimal(12,2)
        currency        str (ISO 4217)
    """
    log.info("Transforming %d order rows", len(raw))

    if raw.empty:
        return pd.DataFrame(
            columns=[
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
            ]
        )

    df = raw.copy()
    df["order_id"] = df["order_id"].astype(str).str.strip()
    df["customer_id"] = df["customer_id"].astype(str).str.strip()
    df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce").dt.date
    df["status"] = (
        df["status"].fillna("placed").astype(str).str.strip().str.lower()
    )
    df.loc[~df["status"].isin(_VALID_STATUSES), "status"] = "placed"

    df["payment_method"] = (
        df["payment_method"].fillna("credit_card").astype(str).str.strip().str.lower()
    )
    df.loc[~df["payment_method"].isin(_VALID_PAYMENT_METHODS), "payment_method"] = "credit_card"

    df["gross_amount"] = pd.to_numeric(df["gross_amount"], errors="coerce").round(2)
    df["discount_amount"] = pd.to_numeric(df.get("discount_amount", 0), errors="coerce").fillna(0).round(2)
    df["tax_amount"] = pd.to_numeric(df.get("tax_amount", 0), errors="coerce").fillna(0).round(2)

    df["currency"] = df.get("currency", "USD").fillna("USD").astype(str).str.strip().str.upper()

    df = df.dropna(subset=["order_id", "customer_id", "order_date", "gross_amount"])
    df = df[df["gross_amount"] >= 0]

    # Re-compute net amount defensively (don't trust upstream).
    df["net_amount"] = (df["gross_amount"] - df["discount_amount"] + df["tax_amount"]).round(2)
    df["date_key"] = df["order_date"].map(to_date_key).astype("int64")

    df = df.drop_duplicates(subset=["order_id"], keep="last")
    log.info("Order transformation produced %d rows", len(df))

    return df[
        [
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
        ]
    ].reset_index(drop=True)


def transform_order_items(
    raw_items: pd.DataFrame, orders: pd.DataFrame
) -> pd.DataFrame:
    """Transform order-item line rows into ``fact_order_items`` schema.

    Performs:
        * dtype coercion + validation
        * referential integrity check against ``orders``
        * line-revenue calculation (qty × unit_price − line_discount)

    Parameters
    ----------
    raw_items
        Raw order items DataFrame from the CSV.
    orders
        Already-transformed orders DataFrame (used for FK validation
        and to inherit the ``date_key``).
    """
    log.info("Transforming %d order-item rows", len(raw_items))

    if raw_items.empty:
        return pd.DataFrame(
            columns=[
                "order_item_id",
                "order_id",
                "product_id",
                "date_key",
                "quantity",
                "unit_price",
                "line_discount",
                "line_revenue",
            ]
        )

    df = raw_items.copy()
    df["order_item_id"] = df["order_item_id"].astype(str).str.strip()
    df["order_id"] = df["order_id"].astype(str).str.strip()
    df["product_id"] = df["product_id"].astype(str).str.strip()

    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce").astype("Int64")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce").round(2)
    df["line_discount"] = (
        pd.to_numeric(df.get("line_discount", 0), errors="coerce").fillna(0).round(2)
    )

    df = df.dropna(subset=["order_item_id", "order_id", "product_id", "quantity", "unit_price"])
    df = df[(df["quantity"] > 0) & (df["unit_price"] >= 0)]

    # Inner-join to keep only items whose parent order survived transformation.
    if not orders.empty:
        date_lookup = orders.set_index("order_id")["date_key"]
        df = df[df["order_id"].isin(date_lookup.index)].copy()
        df["date_key"] = df["order_id"].map(date_lookup).astype("int64")
    else:
        df["date_key"] = pd.Series(dtype="int64")

    df["line_revenue"] = (
        df["quantity"].astype("int64") * df["unit_price"] - df["line_discount"]
    ).round(2)
    df.loc[df["line_revenue"] < 0, "line_revenue"] = 0.0

    df = df.drop_duplicates(subset=["order_item_id"], keep="last")
    log.info("Order-item transformation produced %d rows", len(df))

    return df[
        [
            "order_item_id",
            "order_id",
            "product_id",
            "date_key",
            "quantity",
            "unit_price",
            "line_discount",
            "line_revenue",
        ]
    ].reset_index(drop=True)
