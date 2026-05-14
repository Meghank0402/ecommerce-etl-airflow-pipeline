"""Product dimension transformation."""

from __future__ import annotations

import pandas as pd

from src.logger import get_logger

log = get_logger(__name__)

_VALID_CATEGORIES = {
    "Electronics",
    "Apparel",
    "Home",
    "Beauty",
    "Toys",
    "Books",
    "Sports",
    "Grocery",
    "Other",
}


def transform_products(raw: pd.DataFrame) -> pd.DataFrame:
    """Transform raw product rows for the warehouse.

    Output schema matches ``dim_product``:

        product_id     str
        product_name   str
        category       str
        sub_category   str
        brand          str
        unit_price     decimal(10,2)
        cost           decimal(10,2)
        margin_pct     float
        is_active      bool
    """
    log.info("Transforming %d product rows", len(raw))

    if raw.empty:
        return pd.DataFrame(
            columns=[
                "product_id",
                "product_name",
                "category",
                "sub_category",
                "brand",
                "unit_price",
                "cost",
                "margin_pct",
                "is_active",
            ]
        )

    df = raw.copy()

    df["product_id"] = df["product_id"].astype(str).str.strip()
    df["product_name"] = df["product_name"].fillna("").astype(str).str.strip()
    df["category"] = df["category"].fillna("Other").astype(str).str.strip().str.title()
    df["category"] = df["category"].where(df["category"].isin(_VALID_CATEGORIES), "Other")
    df["sub_category"] = df["sub_category"].fillna("General").astype(str).str.strip().str.title()
    df["brand"] = df["brand"].fillna("Generic").astype(str).str.strip()

    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce").round(2)
    df["cost"] = pd.to_numeric(df["cost"], errors="coerce").round(2)

    # Drop rows that have invalid prices/costs (NaN or non-positive).
    df = df.dropna(subset=["product_id", "unit_price", "cost"])
    df = df[(df["unit_price"] > 0) & (df["cost"] >= 0)]

    # Margin % = (price - cost) / price
    df["margin_pct"] = ((df["unit_price"] - df["cost"]) / df["unit_price"]).round(4)
    df["is_active"] = df.get("is_active", True).astype(bool)

    df = df.drop_duplicates(subset=["product_id"], keep="last")

    log.info("Product transformation produced %d rows", len(df))
    return df[
        [
            "product_id",
            "product_name",
            "category",
            "sub_category",
            "brand",
            "unit_price",
            "cost",
            "margin_pct",
            "is_active",
        ]
    ].reset_index(drop=True)
