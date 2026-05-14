"""Shared pytest fixtures for the e-commerce ETL pipeline test suite.

Fixtures are grouped into three categories:

    1. Raw (untransformed) DataFrames — mimicking CSV input.
    2. Transformed (clean) DataFrames — matching each dimension/fact output
       schema, suitable for quality-check and loader tests.
    3. Helper fixtures — ``bad_df`` with intentional data-quality issues.
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest


# ---------------------------------------------------------------------------
# Raw (CSV-like) fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def raw_customers_df() -> pd.DataFrame:
    """Raw customer rows as they would arrive from the CSV extractor.

    Column names and values are intentionally "dirty" — mixed case, extra
    whitespace, phone numbers with formatting — to exercise the transform layer.
    """
    return pd.DataFrame(
        {
            "customer_id": ["C001", "C002", "C003", "C004", "C005"],
            "first_name": ["  alice ", "BOB", "Carol", "dave", "Eve"],
            "last_name": ["smith", "JONES", "Williams", "brown", "Davis"],
            "email": ["Alice@Example.COM", "bob.jones@mail.com", "carol@corp.org", "DAVE@test.net", "eve@example.io"],
            "phone": ["(555) 123-4567", "+1-800-555-0199", "555.000.1234", "5550009876", "1 555 876 5432"],
            "country": ["united states", "Canada", "UNITED KINGDOM", "Australia", "Germany"],
            "city": ["new york", "toronto", "london", "sydney", "berlin"],
            "segment": ["premium", "standard", "VIP", "PREMIUM", "unknown"],
            "signup_date": ["2021-03-15", "2020-11-01", "2022-06-30", "2019-08-14", "2023-01-22"],
            "is_active": [True, True, False, True, True],
        }
    )


@pytest.fixture()
def raw_products_df() -> pd.DataFrame:
    """Raw product rows as they would arrive from the CSV extractor."""
    return pd.DataFrame(
        {
            "product_id": ["P001", "P002", "P003", "P004", "P005"],
            "product_name": [
                "  Wireless Headphones  ",
                "Running Shoes",
                "Coffee Maker",
                "Yoga Mat",
                "Python Programming Book",
            ],
            "category": ["electronics", "APPAREL", "Home", "sports", "books"],
            "sub_category": ["Audio", "Footwear", "Kitchen", "Fitness", "Programming"],
            "brand": ["SoundCo", "SpeedStep", "BrewMaster", "FlexLife", "O'Reilly"],
            "unit_price": ["79.99", "129.50", "54.00", "35.00", "49.99"],
            "cost": ["35.00", "62.00", "22.50", "12.00", "18.00"],
            "is_active": [True, True, True, False, True],
        }
    )


@pytest.fixture()
def raw_orders_df() -> pd.DataFrame:
    """Raw order rows as they would arrive from the CSV extractor."""
    return pd.DataFrame(
        {
            "order_id": [f"ORD{i:03d}" for i in range(1, 11)],
            "customer_id": ["C001", "C002", "C003", "C001", "C004", "C002", "C005", "C003", "C001", "C004"],
            "order_date": [
                "2024-01-10",
                "2024-01-12",
                "2024-01-15",
                "2024-01-20",
                "2024-02-01",
                "2024-02-05",
                "2024-02-10",
                "2024-02-14",
                "2024-02-20",
                "2024-02-28",
            ],
            "status": ["delivered", "shipped", "DELIVERED", "placed", "cancelled", "delivered", "refunded", "shipped", "Delivered", "placed"],
            "payment_method": [
                "credit_card", "paypal", "debit_card", "credit_card", "bank_transfer",
                "wallet", "credit_card", "paypal", "debit_card", "credit_card",
            ],
            "gross_amount": ["250.00", "89.50", "340.00", "55.00", "125.00", "480.00", "99.00", "210.00", "175.00", "320.00"],
            "discount_amount": ["25.00", "0.00", "34.00", "0.00", "12.50", "48.00", "9.90", "21.00", "17.50", "32.00"],
            "tax_amount": ["20.00", "7.16", "27.20", "4.40", "10.00", "38.40", "7.92", "16.80", "14.00", "25.60"],
            "currency": ["USD", "USD", "USD", "USD", "USD", "USD", "USD", "USD", "USD", "USD"],
        }
    )


# ---------------------------------------------------------------------------
# Transformed (clean) fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def sample_customers_df() -> pd.DataFrame:
    """Five clean customer rows matching the ``dim_customer`` output schema."""
    return pd.DataFrame(
        {
            "customer_id": ["C001", "C002", "C003", "C004", "C005"],
            "first_name": ["Alice", "Bob", "Carol", "Dave", "Eve"],
            "last_name": ["Smith", "Jones", "Williams", "Brown", "Davis"],
            "email": ["alice@example.com", "bob.jones@mail.com", "carol@corp.org", "dave@test.net", "eve@example.io"],
            "phone": ["5551234567", "18005550199", "5550001234", "5550009876", "15558765432"],
            "country": ["United States", "Canada", "United Kingdom", "Australia", "Germany"],
            "city": ["New York", "Toronto", "London", "Sydney", "Berlin"],
            "segment": ["Premium", "Standard", "VIP", "Premium", "Standard"],
            "signup_date": [
                date(2021, 3, 15),
                date(2020, 11, 1),
                date(2022, 6, 30),
                date(2019, 8, 14),
                date(2023, 1, 22),
            ],
            "is_active": [True, True, False, True, True],
        }
    )


@pytest.fixture()
def sample_products_df() -> pd.DataFrame:
    """Five clean product rows matching the ``dim_product`` output schema."""
    return pd.DataFrame(
        {
            "product_id": ["P001", "P002", "P003", "P004", "P005"],
            "product_name": ["Wireless Headphones", "Running Shoes", "Coffee Maker", "Yoga Mat", "Python Programming Book"],
            "category": ["Electronics", "Apparel", "Home", "Sports", "Books"],
            "sub_category": ["Audio", "Footwear", "Kitchen", "Fitness", "Programming"],
            "brand": ["SoundCo", "SpeedStep", "BrewMaster", "FlexLife", "O'Reilly"],
            "unit_price": [79.99, 129.50, 54.00, 35.00, 49.99],
            "cost": [35.00, 62.00, 22.50, 12.00, 18.00],
            "margin_pct": [
                round((79.99 - 35.00) / 79.99, 4),
                round((129.50 - 62.00) / 129.50, 4),
                round((54.00 - 22.50) / 54.00, 4),
                round((35.00 - 12.00) / 35.00, 4),
                round((49.99 - 18.00) / 49.99, 4),
            ],
            "is_active": [True, True, True, False, True],
        }
    )


@pytest.fixture()
def sample_orders_df() -> pd.DataFrame:
    """Ten clean order rows matching the ``fact_orders`` output schema."""
    rows = [
        ("ORD001", "C001", date(2024, 1, 10), 20240110, "delivered", "credit_card", 250.00, 25.00, 20.00, 245.00, "USD"),
        ("ORD002", "C002", date(2024, 1, 12), 20240112, "shipped", "paypal", 89.50, 0.00, 7.16, 96.66, "USD"),
        ("ORD003", "C003", date(2024, 1, 15), 20240115, "delivered", "debit_card", 340.00, 34.00, 27.20, 333.20, "USD"),
        ("ORD004", "C001", date(2024, 1, 20), 20240120, "placed", "credit_card", 55.00, 0.00, 4.40, 59.40, "USD"),
        ("ORD005", "C004", date(2024, 2, 1), 20240201, "cancelled", "bank_transfer", 125.00, 12.50, 10.00, 122.50, "USD"),
        ("ORD006", "C002", date(2024, 2, 5), 20240205, "delivered", "wallet", 480.00, 48.00, 38.40, 470.40, "USD"),
        ("ORD007", "C005", date(2024, 2, 10), 20240210, "refunded", "credit_card", 99.00, 9.90, 7.92, 97.02, "USD"),
        ("ORD008", "C003", date(2024, 2, 14), 20240214, "shipped", "paypal", 210.00, 21.00, 16.80, 205.80, "USD"),
        ("ORD009", "C001", date(2024, 2, 20), 20240220, "delivered", "debit_card", 175.00, 17.50, 14.00, 171.50, "USD"),
        ("ORD010", "C004", date(2024, 2, 28), 20240228, "placed", "credit_card", 320.00, 32.00, 25.60, 313.60, "USD"),
    ]
    columns = [
        "order_id", "customer_id", "order_date", "date_key",
        "status", "payment_method", "gross_amount", "discount_amount",
        "tax_amount", "net_amount", "currency",
    ]
    return pd.DataFrame(rows, columns=columns)


@pytest.fixture()
def sample_order_items_df() -> pd.DataFrame:
    """Twenty clean order-item rows matching the ``fact_order_items`` output schema."""
    # Two items per order (ORD001–ORD010)
    rows = []
    for i, (order_id, date_key) in enumerate(
        [
            ("ORD001", 20240110),
            ("ORD002", 20240112),
            ("ORD003", 20240115),
            ("ORD004", 20240120),
            ("ORD005", 20240201),
            ("ORD006", 20240205),
            ("ORD007", 20240210),
            ("ORD008", 20240214),
            ("ORD009", 20240220),
            ("ORD010", 20240228),
        ],
        start=1,
    ):
        product_id_a = f"P{(i % 5) + 1:03d}"
        product_id_b = f"P{((i + 1) % 5) + 1:03d}"
        unit_price_a = round(19.99 + i * 5, 2)
        unit_price_b = round(9.99 + i * 3, 2)
        qty_a, qty_b = i % 3 + 1, i % 4 + 1
        discount_a = round(unit_price_a * 0.05, 2)
        discount_b = 0.00
        rev_a = round(qty_a * unit_price_a - discount_a, 2)
        rev_b = round(qty_b * unit_price_b - discount_b, 2)

        rows.append(
            (f"OI{i*2-1:03d}", order_id, product_id_a, date_key, qty_a, unit_price_a, discount_a, rev_a)
        )
        rows.append(
            (f"OI{i*2:03d}", order_id, product_id_b, date_key, qty_b, unit_price_b, discount_b, rev_b)
        )

    columns = [
        "order_item_id", "order_id", "product_id", "date_key",
        "quantity", "unit_price", "line_discount", "line_revenue",
    ]
    return pd.DataFrame(rows, columns=columns)


# ---------------------------------------------------------------------------
# Bad-data fixture
# ---------------------------------------------------------------------------


@pytest.fixture()
def bad_df() -> pd.DataFrame:
    """DataFrame with intentional data-quality problems.

    Issues present:
    * ``customer_id`` is null in rows 1 and 3.
    * ``email`` is null in row 2.
    * ``customer_id`` is duplicated across rows 0 and 4 (both "C001").
    * ``amount`` contains a negative value in row 2.
    * ``status`` contains a disallowed value ("unknown") in row 3.
    """
    return pd.DataFrame(
        {
            "customer_id": ["C001", None, "C003", None, "C001"],
            "email": ["a@example.com", None, "c@example.com", "d@example.com", "e@example.com"],
            "amount": [100.00, 50.00, -25.00, 200.00, 75.00],
            "status": ["placed", "delivered", "shipped", "unknown", "cancelled"],
        }
    )
