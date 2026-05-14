"""Warehouse schema bootstrap.

Executes the four SQL schema files in order and pre-populates ``dim_date``
with a 10-year range (2020-01-01 → 2029-12-31).

This module is intentionally self-contained — it uses ``psycopg2`` directly
rather than SQLAlchemy so it can run before Airflow and its connection pool
are available.

Usage
-----
As a library::

    from src.warehouse.bootstrap import bootstrap_schema
    bootstrap_schema()                          # reads env vars
    bootstrap_schema(host="localhost", port=5433)

As a CLI script::

    python -m src.warehouse.bootstrap
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import date
from pathlib import Path
from typing import Any

import psycopg2
import psycopg2.extras

from src.logger import get_logger
from src.utils.date_utils import generate_date_dimension

log = get_logger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
_SQL_FILES: list[str] = [
    "001_staging.sql",
    "002_dimensions.sql",
    "003_facts.sql",
    "004_marts.sql",
]

_DATE_DIMENSION_START = date(2020, 1, 1)
_DATE_DIMENSION_END = date(2029, 12, 31)

_DEFAULT_SQL_DIR = Path(__file__).resolve().parent.parent.parent / "sql" / "schema"


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _build_conn_params(
    host: str | None,
    port: int | None,
    user: str | None,
    password: str | None,
    database: str | None,
) -> dict[str, Any]:
    """Merge explicit kwargs with environment-variable fallbacks.

    Env vars: WAREHOUSE_HOST, WAREHOUSE_PORT, WAREHOUSE_USER,
              WAREHOUSE_PASSWORD, WAREHOUSE_DB.
    """
    return {
        "host": host or os.environ.get("WAREHOUSE_HOST", "localhost"),
        "port": int(port or os.environ.get("WAREHOUSE_PORT", 5432)),
        "user": user or os.environ.get("WAREHOUSE_USER", "warehouse"),
        "password": password or os.environ.get("WAREHOUSE_PASSWORD", "warehouse"),
        "dbname": database or os.environ.get("WAREHOUSE_DB", "ecommerce_dw"),
    }


def _execute_sql_file(cursor: Any, path: Path) -> None:
    """Read *path* and execute its contents as a single SQL statement batch.

    Parameters
    ----------
    cursor
        An open psycopg2 cursor.
    path
        Absolute path to the ``.sql`` file.

    Raises
    ------
    FileNotFoundError
        If *path* does not exist.
    psycopg2.Error
        If PostgreSQL rejects any statement in the file.
    """
    if not path.exists():
        raise FileNotFoundError(f"SQL schema file not found: {path}")

    sql_text = path.read_text(encoding="utf-8")
    log.info("Executing SQL file: %s", path.name)
    cursor.execute(sql_text)
    log.info("Finished executing: %s", path.name)


def _populate_dim_date(conn: Any) -> None:
    """Insert the 10-year date dimension into ``dim_date``.

    Uses ``INSERT … ON CONFLICT DO NOTHING`` so the function is idempotent —
    safe to re-run after the initial bootstrap without duplicating rows.

    Parameters
    ----------
    conn
        An open psycopg2 connection (not yet committed).
    """
    log.info(
        "Generating date dimension from %s to %s",
        _DATE_DIMENSION_START.isoformat(),
        _DATE_DIMENSION_END.isoformat(),
    )
    df = generate_date_dimension(_DATE_DIMENSION_START, _DATE_DIMENSION_END)
    records = df.to_dict(orient="records")

    insert_sql = """
        INSERT INTO dim_date (
            date_key, full_date, day, month, month_name,
            quarter, year, day_of_week, day_name, week_of_year, is_weekend
        ) VALUES (
            %(date_key)s, %(full_date)s, %(day)s, %(month)s, %(month_name)s,
            %(quarter)s, %(year)s, %(day_of_week)s, %(day_name)s,
            %(week_of_year)s, %(is_weekend)s
        )
        ON CONFLICT (date_key) DO NOTHING
    """

    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, insert_sql, records, page_size=1000)

    row_count = len(records)
    log.info("dim_date upsert complete — %d rows processed", row_count)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def bootstrap_schema(
    host: str | None = None,
    port: int | None = None,
    user: str | None = None,
    password: str | None = None,
    database: str | None = None,
    sql_dir: str | Path | None = None,
) -> None:
    """Bootstrap the warehouse schema by executing all SQL files in order.

    Executes ``001_staging.sql``, ``002_dimensions.sql``, ``003_facts.sql``,
    and ``004_marts.sql`` from *sql_dir*, then pre-populates ``dim_date``.

    All steps run inside a single transaction; any failure triggers a full
    rollback so the schema is never left in a half-applied state.

    Parameters
    ----------
    host
        Postgres hostname. Falls back to the ``WAREHOUSE_HOST`` env var,
        then ``"localhost"``.
    port
        Postgres port. Falls back to ``WAREHOUSE_PORT``, then ``5432``.
    user
        Postgres username. Falls back to ``WAREHOUSE_USER``, then
        ``"warehouse"``.
    password
        Postgres password. Falls back to ``WAREHOUSE_PASSWORD``, then
        ``"warehouse"``.
    database
        Database name. Falls back to ``WAREHOUSE_DB``, then
        ``"ecommerce_dw"``.
    sql_dir
        Directory containing the numbered ``.sql`` files. Defaults to
        ``<repo_root>/sql/schema/``.

    Raises
    ------
    FileNotFoundError
        If any expected SQL file is missing.
    psycopg2.OperationalError
        If the database connection cannot be established.
    psycopg2.Error
        If any SQL statement fails.
    """
    conn_params = _build_conn_params(host, port, user, password, database)
    schema_dir = Path(sql_dir) if sql_dir else _DEFAULT_SQL_DIR

    log.info(
        "Connecting to warehouse — host=%s port=%s db=%s",
        conn_params["host"],
        conn_params["port"],
        conn_params["dbname"],
    )

    conn: psycopg2.extensions.connection | None = None
    try:
        conn = psycopg2.connect(**conn_params)
        # autocommit=False (default) — we control the transaction manually.
        conn.autocommit = False

        with conn.cursor() as cur:
            for filename in _SQL_FILES:
                sql_path = schema_dir / filename
                _execute_sql_file(cur, sql_path)

        log.info("All schema files executed; populating dim_date …")
        _populate_dim_date(conn)

        conn.commit()
        log.info("Bootstrap complete — warehouse schema is ready.")

    except Exception as exc:
        log.exception("Bootstrap failed: %s", exc)
        if conn is not None:
            try:
                conn.rollback()
                log.warning("Transaction rolled back.")
            except Exception as rb_exc:
                log.error("Rollback also failed: %s", rb_exc)
        raise

    finally:
        if conn is not None:
            conn.close()
            log.debug("Database connection closed.")


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        stream=sys.stdout,
    )
    try:
        bootstrap_schema()
    except Exception as exc:
        log.critical("Bootstrap terminated with error: %s", exc)
        sys.exit(1)
