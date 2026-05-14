"""generate_sample_data.py — Synthetic e-commerce data generator.

Produces four CSV files in ``data/raw/`` that feed the daily ETL pipeline:

    customers.csv       — customer master (dim_customer)
    products.csv        — product catalogue (dim_product)
    orders.csv          — order headers (fact_orders)
    order_items.csv     — order line items (fact_order_items)

Usage
-----
    python data/generate_sample_data.py
    python data/generate_sample_data.py --customers 1500 --products 250 --orders 6000

All randomness is seeded (Faker seed=42, random.seed=42) so runs are fully
reproducible.  Progress is printed every 500 records; a summary table is
printed at the end.
"""

from __future__ import annotations

import argparse
import csv
import os
import random
import sys
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Faker is an optional dependency checked at import time so we can give a
# clear error message rather than an AttributeError buried in a traceback.
# ---------------------------------------------------------------------------
try:
    from faker import Faker
except ImportError as exc:  # pragma: no cover
    sys.exit(
        "ERROR: 'faker' is not installed.  Run:  pip install faker\n"
        f"       (original error: {exc})"
    )

# ---------------------------------------------------------------------------
# Reproducibility
# ---------------------------------------------------------------------------
FAKER_SEED = 42
RANDOM_SEED = 42

fake = Faker()
Faker.seed(FAKER_SEED)
random.seed(RANDOM_SEED)

# ---------------------------------------------------------------------------
# Output directory
# ---------------------------------------------------------------------------
_SCRIPT_DIR = Path(__file__).resolve().parent
RAW_DIR = _SCRIPT_DIR / "raw"

# ---------------------------------------------------------------------------
# Domain constants
# ---------------------------------------------------------------------------

# Customer segments (value, cumulative weight)
_SEGMENTS: list[str] = ["Standard", "Premium", "VIP"]
_SEGMENT_WEIGHTS: list[float] = [0.60, 0.30, 0.10]

# Order statuses with realistic distribution
_ORDER_STATUSES: list[str] = [
    "placed",
    "shipped",
    "delivered",
    "cancelled",
    "returned",
]
_ORDER_STATUS_WEIGHTS: list[float] = [0.05, 0.10, 0.70, 0.10, 0.05]

# Payment methods
_PAYMENT_METHODS: list[str] = [
    "credit_card",
    "debit_card",
    "paypal",
    "bank_transfer",
    "wallet",
]
_PAYMENT_METHOD_WEIGHTS: list[float] = [0.40, 0.25, 0.20, 0.10, 0.05]

# Product categories with price ranges (min, max) and sub-categories
_CATEGORIES: dict[str, dict[str, Any]] = {
    "Electronics": {
        "price_range": (29.99, 1_499.99),
        "sub_categories": [
            "Smartphones",
            "Laptops",
            "Tablets",
            "Headphones",
            "Cameras",
            "Smart Home",
        ],
    },
    "Apparel": {
        "price_range": (9.99, 299.99),
        "sub_categories": ["Men's", "Women's", "Kids'", "Footwear", "Accessories"],
    },
    "Home": {
        "price_range": (14.99, 799.99),
        "sub_categories": [
            "Furniture",
            "Kitchen",
            "Bedding",
            "Decor",
            "Cleaning",
        ],
    },
    "Beauty": {
        "price_range": (7.99, 149.99),
        "sub_categories": [
            "Skincare",
            "Haircare",
            "Makeup",
            "Fragrance",
            "Personal Care",
        ],
    },
    "Toys": {
        "price_range": (4.99, 199.99),
        "sub_categories": [
            "Action Figures",
            "Board Games",
            "Educational",
            "Outdoor",
            "Dolls",
        ],
    },
    "Books": {
        "price_range": (4.99, 59.99),
        "sub_categories": [
            "Fiction",
            "Non-Fiction",
            "Science",
            "Biography",
            "Children's",
        ],
    },
    "Sports": {
        "price_range": (9.99, 499.99),
        "sub_categories": [
            "Fitness",
            "Outdoor",
            "Team Sports",
            "Water Sports",
            "Cycling",
        ],
    },
    "Grocery": {
        "price_range": (0.99, 49.99),
        "sub_categories": [
            "Snacks",
            "Beverages",
            "Dairy",
            "Bakery",
            "Organic",
        ],
    },
}

_CATEGORY_NAMES: list[str] = list(_CATEGORIES.keys())

# Date boundaries
_SIGNUP_START = date(2020, 1, 1)
_SIGNUP_END = date(2024, 12, 31)
_ORDER_START = date(2023, 1, 1)
_ORDER_END = date(2026, 12, 31)

# Progress reporting cadence
_PROGRESS_INTERVAL = 500


# ===========================================================================
# Utility helpers
# ===========================================================================


def _weighted_choice(choices: list[str], weights: list[float]) -> str:
    """Return a single randomly chosen element from *choices* using *weights*.

    Parameters
    ----------
    choices:
        List of string values to choose from.
    weights:
        Corresponding probability weights (do not need to sum to 1.0).

    Returns
    -------
    str
        The selected choice.
    """
    return random.choices(choices, weights=weights, k=1)[0]


def _random_date(start: date, end: date) -> date:
    """Return a uniformly random date between *start* and *end* inclusive.

    Parameters
    ----------
    start:
        Inclusive lower bound.
    end:
        Inclusive upper bound.

    Returns
    -------
    date
        A random date in [start, end].
    """
    delta_days = (end - start).days
    return start + timedelta(days=random.randint(0, delta_days))


def _round2(value: float) -> float:
    """Round *value* to 2 decimal places."""
    return round(value, 2)


def _print_progress(entity: str, current: int, total: int) -> None:
    """Print a progress line if *current* is a multiple of ``_PROGRESS_INTERVAL``
    or equals *total*.

    Parameters
    ----------
    entity:
        Human-readable entity name (e.g. ``"customers"``).
    current:
        1-based record index.
    total:
        Total number of records to generate.
    """
    if current % _PROGRESS_INTERVAL == 0 or current == total:
        pct = current / total * 100
        print(f"  [{entity}] {current:>6,} / {total:,}  ({pct:.0f}%)", flush=True)


# ===========================================================================
# Generator functions
# ===========================================================================


def generate_customers(n: int, output_path: Path) -> list[str]:
    """Generate *n* synthetic customer records and write them to *output_path*.

    Schema
    ------
    customer_id   str   UUID v4 (natural key)
    first_name    str
    last_name     str
    email         str   unique, lower-case
    phone         str   E.164-like digits
    country       str
    city          str
    segment       str   Standard / Premium / VIP (60 / 30 / 10 %)
    signup_date   date  YYYY-MM-DD in [2020, 2024]
    is_active     bool  True 95 % of the time

    Parameters
    ----------
    n:
        Number of customers to generate.
    output_path:
        Destination CSV file path (will be created/overwritten).

    Returns
    -------
    list[str]
        List of generated ``customer_id`` values (UUIDs).
    """
    print(f"\nGenerating {n:,} customers → {output_path}")
    customer_ids: list[str] = []

    fieldnames = [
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

    with output_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()

        seen_emails: set[str] = set()

        for i in range(1, n + 1):
            cid = str(uuid.uuid4())
            customer_ids.append(cid)

            first = fake.first_name()
            last = fake.last_name()

            # Build a deterministic-ish unique email
            base_email = f"{first.lower()}.{last.lower()}{random.randint(1, 9999)}@{fake.free_email_domain()}"
            email = base_email
            # Guarantee uniqueness in the very unlikely collision case
            suffix = 0
            while email in seen_emails:
                suffix += 1
                email = f"{first.lower()}.{last.lower()}{random.randint(1, 9999)}.{suffix}@{fake.free_email_domain()}"
            seen_emails.add(email)

            phone_raw = fake.msisdn()
            # Keep only digits, prefix with +
            phone = "+" + "".join(ch for ch in phone_raw if ch.isdigit())[:12]

            writer.writerow(
                {
                    "customer_id": cid,
                    "first_name": first,
                    "last_name": last,
                    "email": email,
                    "phone": phone,
                    "country": fake.country(),
                    "city": fake.city(),
                    "segment": _weighted_choice(_SEGMENTS, _SEGMENT_WEIGHTS),
                    "signup_date": _random_date(_SIGNUP_START, _SIGNUP_END).isoformat(),
                    "is_active": random.random() < 0.95,
                }
            )
            _print_progress("customers", i, n)

    return customer_ids


def generate_products(n: int, output_path: Path) -> list[dict[str, Any]]:
    """Generate *n* synthetic product records and write them to *output_path*.

    Schema
    ------
    product_id    str   UUID v4
    product_name  str
    category      str   one of eight main categories
    sub_category  str
    brand         str
    unit_price    float realistic for the category
    cost          float 60–80 % of unit_price
    is_active     bool  True 90 % of the time

    Parameters
    ----------
    n:
        Number of products to generate.
    output_path:
        Destination CSV file path.

    Returns
    -------
    list[dict[str, Any]]
        List of dicts with keys ``product_id``, ``unit_price`` (used later
        when generating order items).
    """
    print(f"\nGenerating {n:,} products → {output_path}")
    product_catalogue: list[dict[str, Any]] = []

    fieldnames = [
        "product_id",
        "product_name",
        "category",
        "sub_category",
        "brand",
        "unit_price",
        "cost",
        "is_active",
    ]

    with output_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()

        for i in range(1, n + 1):
            pid = str(uuid.uuid4())
            category = random.choice(_CATEGORY_NAMES)
            cat_info = _CATEGORIES[category]
            sub_category = random.choice(cat_info["sub_categories"])
            price_min, price_max = cat_info["price_range"]

            unit_price = _round2(random.uniform(price_min, price_max))
            cost_ratio = random.uniform(0.60, 0.80)
            cost = _round2(unit_price * cost_ratio)

            # Compose a plausible product name
            adjective = fake.word(ext_word_list=[
                "Pro", "Ultra", "Premium", "Classic", "Slim", "Smart",
                "Essential", "Advanced", "Deluxe", "Select",
            ])
            product_name = f"{adjective} {fake.word().title()} {category} {random.randint(100, 999)}"

            row = {
                "product_id": pid,
                "product_name": product_name,
                "category": category,
                "sub_category": sub_category,
                "brand": fake.company().split()[0],  # Use first word for brevity
                "unit_price": unit_price,
                "cost": cost,
                "is_active": random.random() < 0.90,
            }
            writer.writerow(row)
            product_catalogue.append({"product_id": pid, "unit_price": unit_price})
            _print_progress("products", i, n)

    return product_catalogue


def generate_orders(
    n: int,
    customer_ids: list[str],
    product_catalogue: list[dict[str, Any]],
    orders_path: Path,
    order_items_path: Path,
    items_per_order_avg: int = 3,
) -> tuple[int, int]:
    """Generate *n* orders (and their line items) writing two CSV files.

    Each order gets between 1 and 5 line items (average ≈ *items_per_order_avg*).
    Financial amounts on the order header are derived from the line items:

        gross_amount  = sum of (qty × unit_price) across items
        discount_amt  = 0–15 % of gross
        tax_amount    = 8 % of gross
        net_amount    = gross − discount + tax

    Order-item line discounts are applied independently (0–5 % chance per item).

    Parameters
    ----------
    n:
        Number of order headers to generate.
    customer_ids:
        Pool of customer IDs to assign orders to.
    product_catalogue:
        List of ``{"product_id": str, "unit_price": float}`` dicts.
    orders_path:
        Destination CSV for order headers.
    order_items_path:
        Destination CSV for order line items.
    items_per_order_avg:
        Approximate average number of line items per order (unused directly
        but documents intent; actual range is 1–5 with triangular dist).

    Returns
    -------
    tuple[int, int]
        ``(orders_written, order_items_written)``
    """
    print(f"\nGenerating {n:,} orders → {orders_path}")
    print(f"  (order items → {order_items_path})")

    order_fieldnames = [
        "order_id",
        "customer_id",
        "order_date",
        "status",
        "payment_method",
        "gross_amount",
        "discount_amount",
        "tax_amount",
        "net_amount",
        "currency",
    ]
    item_fieldnames = [
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "line_discount",
        "line_revenue",
    ]

    orders_written = 0
    items_written = 0

    with (
        orders_path.open("w", newline="", encoding="utf-8") as orders_fh,
        order_items_path.open("w", newline="", encoding="utf-8") as items_fh,
    ):
        order_writer = csv.DictWriter(orders_fh, fieldnames=order_fieldnames)
        item_writer = csv.DictWriter(items_fh, fieldnames=item_fieldnames)
        order_writer.writeheader()
        item_writer.writeheader()

        for i in range(1, n + 1):
            order_id = str(uuid.uuid4())
            customer_id = random.choice(customer_ids)
            order_date = _random_date(_ORDER_START, _ORDER_END)

            # Number of line items: triangular distribution 1..5 ~ avg 3
            num_items = int(random.triangular(1, 5, 3))
            num_items = max(1, min(5, num_items))

            # Avoid duplicate products in the same order
            chosen_products = random.sample(
                product_catalogue, min(num_items, len(product_catalogue))
            )

            gross_amount = 0.0
            line_rows: list[dict[str, Any]] = []

            for product in chosen_products:
                qty = random.randint(1, 5)
                unit_price = product["unit_price"]

                # 5 % chance of a per-item discount (0–5 %)
                if random.random() < 0.05:
                    line_discount = _round2(unit_price * qty * random.uniform(0.00, 0.05))
                else:
                    line_discount = 0.0

                line_revenue = _round2(unit_price * qty - line_discount)
                line_revenue = max(0.0, line_revenue)
                gross_amount += _round2(unit_price * qty)

                line_rows.append(
                    {
                        "order_item_id": str(uuid.uuid4()),
                        "order_id": order_id,
                        "product_id": product["product_id"],
                        "quantity": qty,
                        "unit_price": unit_price,
                        "line_discount": line_discount,
                        "line_revenue": line_revenue,
                    }
                )

            gross_amount = _round2(gross_amount)

            # Order-level discount: 0–15 % of gross
            discount_pct = random.uniform(0.0, 0.15)
            discount_amount = _round2(gross_amount * discount_pct)
            tax_amount = _round2(gross_amount * 0.08)
            net_amount = _round2(gross_amount - discount_amount + tax_amount)

            order_writer.writerow(
                {
                    "order_id": order_id,
                    "customer_id": customer_id,
                    "order_date": order_date.isoformat(),
                    "status": _weighted_choice(_ORDER_STATUSES, _ORDER_STATUS_WEIGHTS),
                    "payment_method": _weighted_choice(
                        _PAYMENT_METHODS, _PAYMENT_METHOD_WEIGHTS
                    ),
                    "gross_amount": gross_amount,
                    "discount_amount": discount_amount,
                    "tax_amount": tax_amount,
                    "net_amount": net_amount,
                    "currency": "USD",
                }
            )
            orders_written += 1

            for row in line_rows:
                item_writer.writerow(row)
                items_written += 1

            _print_progress("orders", i, n)

    return orders_written, items_written


# ===========================================================================
# Summary printer
# ===========================================================================


def _print_summary(counts: dict[str, int], output_dir: Path) -> None:
    """Print a formatted summary table to stdout.

    Parameters
    ----------
    counts:
        Mapping of ``{description: count}``.
    output_dir:
        Directory where files were written (printed for reference).
    """
    separator = "=" * 52
    print("\n" + separator)
    print("  DATA GENERATION SUMMARY")
    print(f"  Output directory: {output_dir}")
    print(separator)
    print(f"  {'Entity':<30} {'Records':>16}")
    print("-" * 52)
    for name, count in counts.items():
        print(f"  {name:<30} {count:>16,}")
    print(separator + "\n")


# ===========================================================================
# CLI entry point
# ===========================================================================


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments.

    Returns
    -------
    argparse.Namespace
        Parsed arguments with attributes ``customers``, ``products``,
        ``orders``.
    """
    parser = argparse.ArgumentParser(
        description="Generate synthetic e-commerce CSV data for the ETL pipeline.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--customers",
        type=int,
        default=1_500,
        metavar="N",
        help="Number of customer records to generate.",
    )
    parser.add_argument(
        "--products",
        type=int,
        default=250,
        metavar="N",
        help="Number of product records to generate.",
    )
    parser.add_argument(
        "--orders",
        type=int,
        default=6_000,
        metavar="N",
        help="Number of order records to generate (~3 line items each).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=RAW_DIR,
        metavar="DIR",
        help="Directory to write output CSV files into.",
    )
    return parser.parse_args()


def main() -> None:
    """Entry point: parse args, create output dir, run generators, print summary.

    Raises
    ------
    ValueError
        If any argument is non-positive.
    OSError
        If the output directory cannot be created.
    """
    args = parse_args()

    # Validate arguments
    for name in ("customers", "products", "orders"):
        value: int = getattr(args, name)
        if value <= 0:
            sys.exit(f"ERROR: --{name} must be a positive integer, got {value}")

    output_dir: Path = args.output_dir
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        sys.exit(f"ERROR: Cannot create output directory '{output_dir}': {exc}")

    print(f"Seed: Faker={FAKER_SEED}, random={RANDOM_SEED}")
    print(f"Output directory: {output_dir}")

    # ---- Customers --------------------------------------------------------
    customers_path = output_dir / "customers.csv"
    customer_ids = generate_customers(n=args.customers, output_path=customers_path)

    # ---- Products ---------------------------------------------------------
    products_path = output_dir / "products.csv"
    product_catalogue = generate_products(n=args.products, output_path=products_path)

    # ---- Orders + Order Items --------------------------------------------
    orders_path = output_dir / "orders.csv"
    order_items_path = output_dir / "order_items.csv"
    orders_written, items_written = generate_orders(
        n=args.orders,
        customer_ids=customer_ids,
        product_catalogue=product_catalogue,
        orders_path=orders_path,
        order_items_path=order_items_path,
        items_per_order_avg=3,
    )

    # ---- Summary ----------------------------------------------------------
    _print_summary(
        counts={
            "Customers": len(customer_ids),
            "Products": len(product_catalogue),
            "Orders": orders_written,
            "Order Items": items_written,
        },
        output_dir=output_dir,
    )


if __name__ == "__main__":
    main()
