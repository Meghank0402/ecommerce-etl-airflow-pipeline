"""Customer dimension transformation.

Maps raw source rows to the ``dim_customer`` schema:

    customer_id    str   → natural key
    first_name     str
    last_name      str
    email          str   (lower-cased, trimmed)
    phone          str   (digits only)
    country        str
    city           str
    segment        str   ∈ {Standard, Premium, VIP}
    signup_date    date
    is_active      bool
"""

from __future__ import annotations

import re

import pandas as pd

from src.logger import get_logger

log = get_logger(__name__)

_PHONE_RE = re.compile(r"\D+")
_VALID_SEGMENTS = {"Standard", "Premium", "VIP"}


def _normalize_email(email: pd.Series) -> pd.Series:
    return email.fillna("").astype(str).str.strip().str.lower()


def _normalize_phone(phone: pd.Series) -> pd.Series:
    return phone.fillna("").astype(str).map(lambda v: _PHONE_RE.sub("", v))


def _classify_segment(value: pd.Series) -> pd.Series:
    """Coerce any unknown segment to ``Standard``."""
    cleaned = value.fillna("Standard").astype(str).str.strip().str.title()
    return cleaned.where(cleaned.isin(_VALID_SEGMENTS), "Standard")


def transform_customers(raw: pd.DataFrame) -> pd.DataFrame:
    """Transform raw customer rows for the warehouse.

    Parameters
    ----------
    raw
        DataFrame produced by the customer CSV extractor.

    Returns
    -------
    pd.DataFrame
        Deduplicated, normalized customers ready to upsert into ``dim_customer``.
    """
    log.info("Transforming %d customer rows", len(raw))

    if raw.empty:
        return pd.DataFrame(
            columns=[
                "customer_id",
                "first_name",
                "last_name",
                "email",
                "phone",
                "country",
                "city",
                "segment",
                "signup_date",
                "is_active",
            ]
        )

    df = raw.copy()

    df["customer_id"] = df["customer_id"].astype(str).str.strip()
    df["first_name"] = df["first_name"].fillna("").astype(str).str.strip().str.title()
    df["last_name"] = df["last_name"].fillna("").astype(str).str.strip().str.title()
    df["email"] = _normalize_email(df["email"])
    df["phone"] = _normalize_phone(df.get("phone", pd.Series([""] * len(df))))
    df["country"] = df["country"].fillna("Unknown").astype(str).str.strip().str.title()
    df["city"] = df["city"].fillna("Unknown").astype(str).str.strip().str.title()
    df["segment"] = _classify_segment(df.get("segment", pd.Series(["Standard"] * len(df))))
    df["signup_date"] = pd.to_datetime(df["signup_date"], errors="coerce").dt.date
    df["is_active"] = df.get("is_active", True).astype(bool)

    df = df.dropna(subset=["customer_id", "signup_date"])
    df = df.drop_duplicates(subset=["customer_id"], keep="last")

    log.info("Customer transformation produced %d rows", len(df))
    return df[
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "phone",
            "country",
            "city",
            "segment",
            "signup_date",
            "is_active",
        ]
    ].reset_index(drop=True)
