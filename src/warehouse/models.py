"""SQLAlchemy 1.4 ORM models for the e-commerce warehouse star schema.

Each class maps to one table in the Postgres warehouse.  Column types mirror
the SQL DDL exactly (``NUMERIC(10,2)``, ``BIGSERIAL``, etc.) so that
``engine.reflect()`` or ``Base.metadata.create_all()`` produce a schema
identical to the hand-written SQL files.

Schemas
-------
- ``staging``   → ``StagingCustomer``, ``StagingProduct``, ``StagingOrder``,
                  ``StagingOrderItem``
- ``public``    → ``DimDate``, ``DimCustomer``, ``DimProduct``,
                  ``FactOrder``, ``FactOrderItem``

Usage
-----
>>> from src.warehouse.models import Base, DimCustomer
>>> Base.metadata.create_all(engine)  # idempotent DDL generation
"""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Integer,
    Numeric,
    SmallInteger,
    String,
    Text,
    func,
)
from sqlalchemy.orm import declarative_base

Base = declarative_base()


# ---------------------------------------------------------------------------
# Staging layer  (schema: staging)
# ---------------------------------------------------------------------------


class StagingCustomer(Base):
    """Raw customer rows — truncated and reloaded on every ETL run.

    Maps to ``staging.stg_customers``.
    """

    __tablename__ = "stg_customers"
    __table_args__ = {"schema": "staging"}

    # psycopg2 SERIAL pseudo-column as a surrogate PK so SQLAlchemy is happy.
    _row_id = Column("_row_id", Integer, primary_key=True, autoincrement=True)

    customer_id = Column(Text, nullable=False)
    first_name = Column(Text)
    last_name = Column(Text)
    email = Column(Text)
    phone = Column(Text)
    country = Column(Text)
    city = Column(Text)
    segment = Column(Text)
    signup_date = Column(Date)
    is_active = Column(Boolean)
    _loaded_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    def __repr__(self) -> str:
        return (
            f"<StagingCustomer customer_id={self.customer_id!r} "
            f"segment={self.segment!r}>"
        )


class StagingProduct(Base):
    """Raw product rows — truncated and reloaded on every ETL run.

    Maps to ``staging.stg_products``.
    """

    __tablename__ = "stg_products"
    __table_args__ = {"schema": "staging"}

    _row_id = Column("_row_id", Integer, primary_key=True, autoincrement=True)

    product_id = Column(Text, nullable=False)
    product_name = Column(Text)
    category = Column(Text)
    sub_category = Column(Text)
    brand = Column(Text)
    unit_price = Column(Numeric(10, 2))
    cost = Column(Numeric(10, 2))
    margin_pct = Column(Numeric(6, 4))
    is_active = Column(Boolean)
    _loaded_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    def __repr__(self) -> str:
        return (
            f"<StagingProduct product_id={self.product_id!r} "
            f"category={self.category!r}>"
        )


class StagingOrder(Base):
    """Raw order header rows — truncated and reloaded on every ETL run.

    Maps to ``staging.stg_orders``.
    """

    __tablename__ = "stg_orders"
    __table_args__ = {"schema": "staging"}

    _row_id = Column("_row_id", Integer, primary_key=True, autoincrement=True)

    order_id = Column(Text, nullable=False)
    customer_id = Column(Text)
    order_date = Column(Date)
    date_key = Column(Integer)
    status = Column(Text)
    payment_method = Column(Text)
    gross_amount = Column(Numeric(12, 2))
    discount_amount = Column(Numeric(12, 2))
    tax_amount = Column(Numeric(12, 2))
    net_amount = Column(Numeric(12, 2))
    currency = Column(String(3))
    _loaded_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    def __repr__(self) -> str:
        return (
            f"<StagingOrder order_id={self.order_id!r} "
            f"status={self.status!r} net_amount={self.net_amount}>"
        )


class StagingOrderItem(Base):
    """Raw order-item line rows — truncated and reloaded on every ETL run.

    Maps to ``staging.stg_order_items``.
    """

    __tablename__ = "stg_order_items"
    __table_args__ = {"schema": "staging"}

    _row_id = Column("_row_id", Integer, primary_key=True, autoincrement=True)

    order_item_id = Column(Text, nullable=False)
    order_id = Column(Text)
    product_id = Column(Text)
    date_key = Column(Integer)
    quantity = Column(Integer)
    unit_price = Column(Numeric(10, 2))
    line_discount = Column(Numeric(10, 2))
    line_revenue = Column(Numeric(12, 2))
    _loaded_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    def __repr__(self) -> str:
        return (
            f"<StagingOrderItem order_item_id={self.order_item_id!r} "
            f"order_id={self.order_id!r} line_revenue={self.line_revenue}>"
        )


# ---------------------------------------------------------------------------
# Dimension layer  (schema: public)
# ---------------------------------------------------------------------------


class DimDate(Base):
    """Pre-populated date dimension. Never written by the daily ETL.

    Maps to ``public.dim_date``.  The ``date_key`` is an integer in the
    form ``YYYYMMDD`` (e.g. ``20260514``).
    """

    __tablename__ = "dim_date"

    date_key = Column(Integer, primary_key=True)
    full_date = Column(Date, nullable=False, unique=True)
    day = Column(SmallInteger, nullable=False)
    month = Column(SmallInteger, nullable=False)
    month_name = Column(String(10), nullable=False)
    quarter = Column(SmallInteger, nullable=False)
    year = Column(SmallInteger, nullable=False)
    day_of_week = Column(SmallInteger, nullable=False)  # 1=Mon … 7=Sun (ISO)
    day_name = Column(String(10), nullable=False)
    week_of_year = Column(SmallInteger, nullable=False)
    is_weekend = Column(Boolean, nullable=False)

    def __repr__(self) -> str:
        return (
            f"<DimDate date_key={self.date_key} "
            f"full_date={self.full_date!r}>"
        )


class DimCustomer(Base):
    """Customer dimension with SCD Type 2 support.

    Maps to ``public.dim_customer``.  Each change in ``segment``, ``city``,
    or ``country`` closes the current row (``is_current=False``,
    ``effective_to=<today>``) and opens a new one.
    """

    __tablename__ = "dim_customer"

    customer_key = Column(BigInteger, primary_key=True, autoincrement=True)
    customer_id = Column(Text, nullable=False)
    first_name = Column(Text, nullable=False)
    last_name = Column(Text, nullable=False)
    email = Column(Text)
    phone = Column(Text)
    country = Column(Text)
    city = Column(Text)
    segment = Column(Text, nullable=False)
    signup_date = Column(Date, nullable=False)
    is_active = Column(Boolean, nullable=False, default=True)
    # SCD Type 2 tracking columns
    effective_from = Column(Date, nullable=False, server_default=func.current_date())
    effective_to = Column(Date)           # NULL means this is the current record
    is_current = Column(Boolean, nullable=False, default=True)
    _inserted_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    _updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    def __repr__(self) -> str:
        return (
            f"<DimCustomer customer_key={self.customer_key} "
            f"customer_id={self.customer_id!r} segment={self.segment!r} "
            f"is_current={self.is_current}>"
        )


class DimProduct(Base):
    """Product dimension (Type 1 — overwrite on change).

    Maps to ``public.dim_product``.
    """

    __tablename__ = "dim_product"

    product_key = Column(BigInteger, primary_key=True, autoincrement=True)
    product_id = Column(Text, nullable=False, unique=True)
    product_name = Column(Text, nullable=False)
    category = Column(Text, nullable=False)
    sub_category = Column(Text, nullable=False)
    brand = Column(Text, nullable=False)
    unit_price = Column(Numeric(10, 2), nullable=False)
    cost = Column(Numeric(10, 2), nullable=False)
    margin_pct = Column(Numeric(6, 4))
    is_active = Column(Boolean, nullable=False, default=True)
    _inserted_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    _updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    def __repr__(self) -> str:
        return (
            f"<DimProduct product_key={self.product_key} "
            f"product_id={self.product_id!r} category={self.category!r}>"
        )


# ---------------------------------------------------------------------------
# Fact layer  (schema: public)
# ---------------------------------------------------------------------------


class FactOrder(Base):
    """Order header fact table (one row per order).

    Maps to ``public.fact_orders``.
    """

    __tablename__ = "fact_orders"

    order_id = Column(Text, primary_key=True)
    customer_key = Column(BigInteger, nullable=False)
    date_key = Column(Integer, nullable=False)
    status = Column(Text, nullable=False)
    payment_method = Column(Text, nullable=False)
    gross_amount = Column(Numeric(12, 2), nullable=False)
    discount_amount = Column(Numeric(12, 2), nullable=False, default=0)
    tax_amount = Column(Numeric(12, 2), nullable=False, default=0)
    net_amount = Column(Numeric(12, 2), nullable=False)
    currency = Column(String(3), nullable=False, default="USD")
    _inserted_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    _updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    def __repr__(self) -> str:
        return (
            f"<FactOrder order_id={self.order_id!r} "
            f"customer_key={self.customer_key} net_amount={self.net_amount}>"
        )


class FactOrderItem(Base):
    """Order line-item fact table (one row per order × product combination).

    Maps to ``public.fact_order_items``.
    """

    __tablename__ = "fact_order_items"

    order_item_id = Column(Text, primary_key=True)
    order_id = Column(Text, nullable=False)
    product_key = Column(BigInteger, nullable=False)
    date_key = Column(Integer, nullable=False)
    quantity = Column(Integer, nullable=False)
    unit_price = Column(Numeric(10, 2), nullable=False)
    line_discount = Column(Numeric(10, 2), nullable=False, default=0)
    line_revenue = Column(Numeric(12, 2), nullable=False)
    _inserted_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    _updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    def __repr__(self) -> str:
        return (
            f"<FactOrderItem order_item_id={self.order_item_id!r} "
            f"order_id={self.order_id!r} product_key={self.product_key} "
            f"line_revenue={self.line_revenue}>"
        )
