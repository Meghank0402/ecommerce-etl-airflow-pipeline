"""Warehouse data loader.

``WarehouseLoader`` orchestrates moving transformed DataFrames from the
pipeline's transform layer into the Postgres warehouse.  It handles:

- Staging tables   → truncate + bulk insert via ``DataFrame.to_sql``
- ``dim_customer`` → SCD Type 2 (expire changed records, insert new current row)
- ``dim_product``  → Type 1 upsert (insert or update in place)
- ``fact_orders``  → upsert keyed on ``order_id``
- ``fact_order_items`` → upsert keyed on ``order_item_id``
- Materialized views   → ``REFRESH MATERIALIZED VIEW CONCURRENTLY``

Usage
-----
>>> from src.warehouse.loader import WarehouseLoader
>>> loader = WarehouseLoader()           # builds engine from config
>>> loader.load_staging(df_customers, "stg_customers")
>>> loader.load_dimension_customers(df_customers)
>>> loader.load_dimension_products(df_products)
>>> loader.load_fact_orders(df_orders)
>>> loader.load_fact_order_items(df_items)
>>> loader.refresh_marts()
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

import pandas as pd
import sqlalchemy as sa
from sqlalchemy import text

from src.config import get_config
from src.logger import get_logger

log = get_logger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
_STAGING_SCHEMA = "staging"
_VALID_STAGING_TABLES = {
    "stg_customers",
    "stg_products",
    "stg_orders",
    "stg_order_items",
}
_MART_VIEWS = [
    "mart_daily_revenue",
    "mart_customer_ltv",
    "mart_top_products",
]

# SCD Type 2 tracked columns for dim_customer.
_SCD2_TRACKED_COLS = {"segment", "city", "country"}


# ---------------------------------------------------------------------------
# WarehouseLoader
# ---------------------------------------------------------------------------


class WarehouseLoader:
    """Orchestrates all writes to the analytical warehouse.

    Parameters
    ----------
    engine
        Optional pre-built SQLAlchemy engine.  When *None*, an engine is
        created automatically from ``src.config.get_config()``.

    Examples
    --------
    >>> loader = WarehouseLoader()
    >>> rows_inserted = loader.load_staging(df, "stg_customers")
    """

    def __init__(self, engine: sa.engine.Engine | None = None) -> None:
        if engine is not None:
            self._engine = engine
            log.debug("WarehouseLoader: using provided SQLAlchemy engine.")
        else:
            cfg = get_config()
            self._engine = sa.create_engine(
                cfg.warehouse.sqlalchemy_url,
                pool_size=cfg.warehouse.pool_size,
                pool_timeout=cfg.warehouse.pool_timeout,
                future=True,
            )
            log.info(
                "WarehouseLoader: engine created for %s:%s/%s",
                cfg.warehouse.host,
                cfg.warehouse.port,
                cfg.warehouse.database,
            )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @property
    def engine(self) -> sa.engine.Engine:
        """The underlying SQLAlchemy engine (read-only)."""
        return self._engine

    def _require_columns(self, df: pd.DataFrame, required: list[str], ctx: str) -> None:
        """Raise ``ValueError`` if *df* is missing any of the *required* columns."""
        missing = set(required) - set(df.columns)
        if missing:
            raise ValueError(
                f"{ctx}: DataFrame is missing required columns: {sorted(missing)}"
            )

    def _today(self) -> date:
        """Return today's date (extracted for easy test-patching)."""
        return date.today()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def load_staging(self, df: pd.DataFrame, staging_table: str) -> int:
        """Truncate a staging table then bulk-insert *df*.

        The staging layer is a clean-room for each ETL run — old data is
        always discarded before the new batch is written.

        Parameters
        ----------
        df
            Transformed DataFrame whose columns match the target staging table.
        staging_table
            Bare table name (without schema prefix), e.g. ``"stg_customers"``.
            Must be one of the four known staging tables.

        Returns
        -------
        int
            Number of rows inserted.

        Raises
        ------
        ValueError
            If *staging_table* is not a recognised staging table name or if
            *df* is empty.
        """
        if staging_table not in _VALID_STAGING_TABLES:
            raise ValueError(
                f"Unknown staging table {staging_table!r}. "
                f"Valid tables: {sorted(_VALID_STAGING_TABLES)}"
            )
        if df.empty:
            log.warning("load_staging called with empty DataFrame for %s; skipping.", staging_table)
            return 0

        qualified = f"{_STAGING_SCHEMA}.{staging_table}"
        log.info("Truncating %s …", qualified)

        with self._engine.begin() as conn:
            conn.execute(text(f"TRUNCATE TABLE {qualified}"))
            log.info("Inserting %d rows into %s …", len(df), qualified)
            df.to_sql(
                name=staging_table,
                con=conn,
                schema=_STAGING_SCHEMA,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=5_000,
            )

        log.info("load_staging: %d rows written to %s.", len(df), qualified)
        return len(df)

    # ------------------------------------------------------------------
    # Dimensions
    # ------------------------------------------------------------------

    def load_dimension_customers(self, df: pd.DataFrame) -> int:
        """SCD Type 2 upsert into ``dim_customer``.

        Algorithm
        ---------
        1. For every incoming ``customer_id``, look up the currently active
           row in ``dim_customer`` (``is_current = TRUE``).
        2. If a tracked attribute (``segment``, ``city``, ``country``) has
           changed:
           a. Set ``is_current = FALSE`` and ``effective_to = today`` on the
              old row.
           b. Insert a brand-new row with ``effective_from = today`` and
              ``is_current = TRUE``.
        3. If the customer does not exist yet, insert as a new current row.
        4. If none of the tracked attributes changed, skip (no write needed).

        Parameters
        ----------
        df
            Transformed customer DataFrame with columns:
            ``customer_id``, ``first_name``, ``last_name``, ``email``,
            ``phone``, ``country``, ``city``, ``segment``, ``signup_date``,
            ``is_active``.

        Returns
        -------
        int
            Total number of rows inserted into ``dim_customer`` (excludes
            rows that were expired in place).

        Raises
        ------
        ValueError
            If *df* is missing required columns.
        """
        required = [
            "customer_id", "first_name", "last_name", "email", "phone",
            "country", "city", "segment", "signup_date", "is_active",
        ]
        self._require_columns(df, required, "load_dimension_customers")

        if df.empty:
            log.warning("load_dimension_customers called with empty DataFrame; skipping.")
            return 0

        today = self._today()
        inserted_count = 0

        with self._engine.begin() as conn:
            # Fetch all current rows for the customers in the incoming batch.
            customer_ids = df["customer_id"].unique().tolist()
            if not customer_ids:
                return 0

            # Build a placeholder list for the IN clause.
            placeholders = ", ".join(f":id_{i}" for i in range(len(customer_ids)))
            params: dict[str, Any] = {f"id_{i}": cid for i, cid in enumerate(customer_ids)}

            existing_sql = text(
                f"""
                SELECT customer_key, customer_id, segment, city, country
                FROM   dim_customer
                WHERE  customer_id IN ({placeholders})
                  AND  is_current = TRUE
                """
            )
            result = conn.execute(existing_sql, params)
            existing: dict[str, dict[str, Any]] = {
                row.customer_id: dict(row._mapping) for row in result
            }

            rows_to_insert: list[dict[str, Any]] = []

            for _, row in df.iterrows():
                cid = str(row["customer_id"])
                current = existing.get(cid)

                if current is None:
                    # Brand-new customer — insert directly.
                    rows_to_insert.append(
                        {
                            "customer_id": cid,
                            "first_name": row["first_name"],
                            "last_name": row["last_name"],
                            "email": row.get("email"),
                            "phone": row.get("phone"),
                            "country": row.get("country"),
                            "city": row.get("city"),
                            "segment": row["segment"],
                            "signup_date": row["signup_date"],
                            "is_active": bool(row["is_active"]),
                            "effective_from": today,
                            "effective_to": None,
                            "is_current": True,
                        }
                    )
                else:
                    # Check whether any SCD Type 2 tracked column has changed.
                    changed = (
                        str(row.get("segment", "")) != str(current["segment"] or "")
                        or str(row.get("city", "")) != str(current["city"] or "")
                        or str(row.get("country", "")) != str(current["country"] or "")
                    )
                    if changed:
                        # Expire the existing record.
                        conn.execute(
                            text(
                                """
                                UPDATE dim_customer
                                SET    is_current  = FALSE,
                                       effective_to = :today,
                                       _updated_at  = NOW()
                                WHERE  customer_key = :key
                                """
                            ),
                            {"today": today, "key": current["customer_key"]},
                        )
                        # Queue new current record.
                        rows_to_insert.append(
                            {
                                "customer_id": cid,
                                "first_name": row["first_name"],
                                "last_name": row["last_name"],
                                "email": row.get("email"),
                                "phone": row.get("phone"),
                                "country": row.get("country"),
                                "city": row.get("city"),
                                "segment": row["segment"],
                                "signup_date": row["signup_date"],
                                "is_active": bool(row["is_active"]),
                                "effective_from": today,
                                "effective_to": None,
                                "is_current": True,
                            }
                        )
                    # If nothing changed, leave the existing row untouched.

            if rows_to_insert:
                insert_sql = text(
                    """
                    INSERT INTO dim_customer (
                        customer_id, first_name, last_name, email, phone,
                        country, city, segment, signup_date, is_active,
                        effective_from, effective_to, is_current
                    ) VALUES (
                        :customer_id, :first_name, :last_name, :email, :phone,
                        :country, :city, :segment, :signup_date, :is_active,
                        :effective_from, :effective_to, :is_current
                    )
                    """
                )
                conn.execute(insert_sql, rows_to_insert)
                inserted_count = len(rows_to_insert)

        log.info(
            "load_dimension_customers: %d new/updated records inserted into dim_customer.",
            inserted_count,
        )
        return inserted_count

    def load_dimension_products(self, df: pd.DataFrame) -> int:
        """Upsert product rows into ``dim_product`` (Type 1 — overwrite).

        Uses ``INSERT … ON CONFLICT (product_id) DO UPDATE`` so that price and
        attribute changes are reflected immediately without creating new rows.

        Parameters
        ----------
        df
            Transformed product DataFrame with columns:
            ``product_id``, ``product_name``, ``category``, ``sub_category``,
            ``brand``, ``unit_price``, ``cost``, ``margin_pct``, ``is_active``.

        Returns
        -------
        int
            Number of rows upserted (inserted + updated).

        Raises
        ------
        ValueError
            If *df* is missing required columns.
        """
        required = [
            "product_id", "product_name", "category", "sub_category",
            "brand", "unit_price", "cost", "margin_pct", "is_active",
        ]
        self._require_columns(df, required, "load_dimension_products")

        if df.empty:
            log.warning("load_dimension_products called with empty DataFrame; skipping.")
            return 0

        upsert_sql = text(
            """
            INSERT INTO dim_product (
                product_id, product_name, category, sub_category, brand,
                unit_price, cost, margin_pct, is_active
            ) VALUES (
                :product_id, :product_name, :category, :sub_category, :brand,
                :unit_price, :cost, :margin_pct, :is_active
            )
            ON CONFLICT (product_id) DO UPDATE
            SET
                product_name = EXCLUDED.product_name,
                category     = EXCLUDED.category,
                sub_category = EXCLUDED.sub_category,
                brand        = EXCLUDED.brand,
                unit_price   = EXCLUDED.unit_price,
                cost         = EXCLUDED.cost,
                margin_pct   = EXCLUDED.margin_pct,
                is_active    = EXCLUDED.is_active,
                _updated_at  = NOW()
            """
        )

        records = df[required].to_dict(orient="records")

        with self._engine.begin() as conn:
            conn.execute(upsert_sql, records)

        log.info(
            "load_dimension_products: %d rows upserted into dim_product.", len(records)
        )
        return len(records)

    # ------------------------------------------------------------------
    # Facts
    # ------------------------------------------------------------------

    def load_fact_orders(self, df: pd.DataFrame) -> int:
        """Upsert order rows into ``fact_orders``.

        The incoming DataFrame carries a ``customer_id`` (natural key).  This
        method resolves it to the current ``customer_key`` surrogate FK before
        writing; orders whose ``customer_id`` has no matching current row in
        ``dim_customer`` are dropped with a warning.

        Parameters
        ----------
        df
            Transformed orders DataFrame with columns:
            ``order_id``, ``customer_id``, ``date_key``, ``status``,
            ``payment_method``, ``gross_amount``, ``discount_amount``,
            ``tax_amount``, ``net_amount``, ``currency``.

        Returns
        -------
        int
            Number of rows upserted.

        Raises
        ------
        ValueError
            If *df* is missing required columns.
        """
        required = [
            "order_id", "customer_id", "date_key", "status",
            "payment_method", "gross_amount", "discount_amount",
            "tax_amount", "net_amount", "currency",
        ]
        self._require_columns(df, required, "load_fact_orders")

        if df.empty:
            log.warning("load_fact_orders called with empty DataFrame; skipping.")
            return 0

        with self._engine.begin() as conn:
            # Resolve customer_id → customer_key (current rows only).
            customer_ids = df["customer_id"].unique().tolist()
            placeholders = ", ".join(f":id_{i}" for i in range(len(customer_ids)))
            id_params: dict[str, Any] = {f"id_{i}": cid for i, cid in enumerate(customer_ids)}

            key_result = conn.execute(
                text(
                    f"""
                    SELECT customer_id, customer_key
                    FROM   dim_customer
                    WHERE  customer_id IN ({placeholders})
                      AND  is_current = TRUE
                    """
                ),
                id_params,
            )
            key_map: dict[str, int] = {
                row.customer_id: row.customer_key for row in key_result
            }

            df_work = df.copy()
            df_work["customer_key"] = df_work["customer_id"].map(key_map)

            missing = df_work["customer_key"].isna().sum()
            if missing:
                log.warning(
                    "load_fact_orders: %d order(s) dropped — no matching current "
                    "dim_customer row.",
                    missing,
                )
            df_work = df_work.dropna(subset=["customer_key"])
            if df_work.empty:
                log.error("load_fact_orders: all rows dropped; nothing to insert.")
                return 0

            df_work["customer_key"] = df_work["customer_key"].astype("int64")

            upsert_sql = text(
                """
                INSERT INTO fact_orders (
                    order_id, customer_key, date_key, status, payment_method,
                    gross_amount, discount_amount, tax_amount, net_amount, currency
                ) VALUES (
                    :order_id, :customer_key, :date_key, :status, :payment_method,
                    :gross_amount, :discount_amount, :tax_amount, :net_amount, :currency
                )
                ON CONFLICT (order_id) DO UPDATE
                SET
                    customer_key    = EXCLUDED.customer_key,
                    date_key        = EXCLUDED.date_key,
                    status          = EXCLUDED.status,
                    payment_method  = EXCLUDED.payment_method,
                    gross_amount    = EXCLUDED.gross_amount,
                    discount_amount = EXCLUDED.discount_amount,
                    tax_amount      = EXCLUDED.tax_amount,
                    net_amount      = EXCLUDED.net_amount,
                    currency        = EXCLUDED.currency,
                    _updated_at     = NOW()
                """
            )

            fact_cols = [
                "order_id", "customer_key", "date_key", "status", "payment_method",
                "gross_amount", "discount_amount", "tax_amount", "net_amount", "currency",
            ]
            records = df_work[fact_cols].to_dict(orient="records")
            conn.execute(upsert_sql, records)

        log.info("load_fact_orders: %d rows upserted into fact_orders.", len(records))
        return len(records)

    def load_fact_order_items(self, df: pd.DataFrame) -> int:
        """Upsert order-item rows into ``fact_order_items``.

        Resolves ``product_id`` → ``product_key`` (surrogate FK).  Rows with
        no matching product in ``dim_product`` are dropped with a warning.

        Parameters
        ----------
        df
            Transformed order-items DataFrame with columns:
            ``order_item_id``, ``order_id``, ``product_id``, ``date_key``,
            ``quantity``, ``unit_price``, ``line_discount``, ``line_revenue``.

        Returns
        -------
        int
            Number of rows upserted.

        Raises
        ------
        ValueError
            If *df* is missing required columns.
        """
        required = [
            "order_item_id", "order_id", "product_id", "date_key",
            "quantity", "unit_price", "line_discount", "line_revenue",
        ]
        self._require_columns(df, required, "load_fact_order_items")

        if df.empty:
            log.warning("load_fact_order_items called with empty DataFrame; skipping.")
            return 0

        with self._engine.begin() as conn:
            # Resolve product_id → product_key.
            product_ids = df["product_id"].unique().tolist()
            placeholders = ", ".join(f":pid_{i}" for i in range(len(product_ids)))
            pid_params: dict[str, Any] = {f"pid_{i}": pid for i, pid in enumerate(product_ids)}

            key_result = conn.execute(
                text(
                    f"""
                    SELECT product_id, product_key
                    FROM   dim_product
                    WHERE  product_id IN ({placeholders})
                    """
                ),
                pid_params,
            )
            key_map: dict[str, int] = {
                row.product_id: row.product_key for row in key_result
            }

            df_work = df.copy()
            df_work["product_key"] = df_work["product_id"].map(key_map)

            missing = df_work["product_key"].isna().sum()
            if missing:
                log.warning(
                    "load_fact_order_items: %d row(s) dropped — no matching "
                    "dim_product row.",
                    missing,
                )
            df_work = df_work.dropna(subset=["product_key"])
            if df_work.empty:
                log.error("load_fact_order_items: all rows dropped; nothing to insert.")
                return 0

            df_work["product_key"] = df_work["product_key"].astype("int64")

            upsert_sql = text(
                """
                INSERT INTO fact_order_items (
                    order_item_id, order_id, product_key, date_key,
                    quantity, unit_price, line_discount, line_revenue
                ) VALUES (
                    :order_item_id, :order_id, :product_key, :date_key,
                    :quantity, :unit_price, :line_discount, :line_revenue
                )
                ON CONFLICT (order_item_id) DO UPDATE
                SET
                    order_id      = EXCLUDED.order_id,
                    product_key   = EXCLUDED.product_key,
                    date_key      = EXCLUDED.date_key,
                    quantity      = EXCLUDED.quantity,
                    unit_price    = EXCLUDED.unit_price,
                    line_discount = EXCLUDED.line_discount,
                    line_revenue  = EXCLUDED.line_revenue,
                    _updated_at   = NOW()
                """
            )

            fact_cols = [
                "order_item_id", "order_id", "product_key", "date_key",
                "quantity", "unit_price", "line_discount", "line_revenue",
            ]
            records = df_work[fact_cols].to_dict(orient="records")
            conn.execute(upsert_sql, records)

        log.info(
            "load_fact_order_items: %d rows upserted into fact_order_items.", len(records)
        )
        return len(records)

    # ------------------------------------------------------------------
    # Marts
    # ------------------------------------------------------------------

    def refresh_marts(self) -> None:
        """Refresh all analytical materialized views concurrently.

        Calls ``REFRESH MATERIALIZED VIEW CONCURRENTLY`` for each view in
        sequence.  The ``CONCURRENTLY`` option avoids locking readers, but
        requires a unique index on each view — which the SQL DDL creates.

        Each view is refreshed in its own transaction so that a failure in
        one view does not prevent the others from being attempted.

        Raises
        ------
        sqlalchemy.exc.SQLAlchemyError
            Re-raised after logging if a refresh fails.
        """
        log.info("Refreshing %d materialized view(s) …", len(_MART_VIEWS))
        errors: list[tuple[str, Exception]] = []

        for view_name in _MART_VIEWS:
            try:
                # Each REFRESH runs in its own auto-commit transaction because
                # Postgres does not allow REFRESH MATERIALIZED VIEW inside an
                # explicit transaction block when using CONCURRENTLY.
                with self._engine.connect() as conn:
                    conn.execution_options(isolation_level="AUTOCOMMIT")
                    conn.execute(
                        text(f"REFRESH MATERIALIZED VIEW CONCURRENTLY {view_name}")
                    )
                log.info("Refreshed materialized view: %s", view_name)
            except Exception as exc:
                log.error("Failed to refresh %s: %s", view_name, exc, exc_info=True)
                errors.append((view_name, exc))

        if errors:
            failed_views = ", ".join(name for name, _ in errors)
            raise RuntimeError(
                f"refresh_marts: {len(errors)} view(s) failed to refresh: {failed_views}"
            ) from errors[0][1]

        log.info("All materialized views refreshed successfully.")
