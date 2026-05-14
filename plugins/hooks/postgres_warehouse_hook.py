"""PostgreSQL Data Warehouse Hook.

Extends Airflow's built-in ``PostgresHook`` with warehouse-specific helpers:
    * connection pooling via SQLAlchemy
    * idempotent bulk upsert (INSERT … ON CONFLICT DO UPDATE)
    * schema bootstrap utilities
    * typed query execution returning pandas DataFrames
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Any, Generator, Iterable, Sequence

import pandas as pd
import sqlalchemy as sa
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import text
from sqlalchemy.engine import Engine

log = logging.getLogger(__name__)


class PostgresWarehouseHook(PostgresHook):
    """Extended hook for the e-commerce data warehouse.

    Parameters
    ----------
    conn_id
        Airflow connection ID (must be a Postgres connection).
    schema
        Target schema override (defaults to the connection's schema).
    pool_size
        SQLAlchemy connection pool size.
    pool_timeout
        Seconds to wait for a connection from the pool.
    """

    conn_name_attr = "warehouse_conn_id"
    default_conn_name = "warehouse_postgres"
    conn_type = "postgres"
    hook_name = "Postgres Warehouse"

    def __init__(
        self,
        warehouse_conn_id: str = "warehouse_postgres",
        schema: str | None = None,
        pool_size: int = 5,
        pool_timeout: int = 30,
    ) -> None:
        super().__init__(postgres_conn_id=warehouse_conn_id, schema=schema)
        self._pool_size = pool_size
        self._pool_timeout = pool_timeout
        self._engine: Engine | None = None

    # ------------------------------------------------------------------
    # Engine / connection management
    # ------------------------------------------------------------------
    def get_sqlalchemy_engine(self) -> Engine:
        """Return (and cache) a pooled SQLAlchemy engine."""
        if self._engine is None:
            conn = self.get_connection(self.postgres_conn_id)
            url = (
                f"postgresql+psycopg2://{conn.login}:{conn.password}"
                f"@{conn.host}:{conn.port or 5432}/{conn.schema}"
            )
            self._engine = sa.create_engine(
                url,
                pool_size=self._pool_size,
                pool_timeout=self._pool_timeout,
                pool_pre_ping=True,
            )
            log.info("Created SQLAlchemy engine for %s@%s", conn.login, conn.host)
        return self._engine

    @contextmanager
    def managed_connection(self) -> Generator[sa.engine.Connection, None, None]:
        """Yield a SQLAlchemy connection inside an auto-committed transaction."""
        engine = self.get_sqlalchemy_engine()
        with engine.begin() as conn:
            yield conn

    # ------------------------------------------------------------------
    # Query helpers
    # ------------------------------------------------------------------
    def query_to_df(self, sql: str, params: dict[str, Any] | None = None) -> pd.DataFrame:
        """Execute ``sql`` and return the result as a DataFrame.

        Parameters
        ----------
        sql
            SQL string (may use ``:param`` style placeholders).
        params
            Optional bind parameters.
        """
        with self.managed_connection() as conn:
            return pd.read_sql(text(sql), conn, params=params)

    def execute_statement(self, sql: str, params: dict[str, Any] | None = None) -> int:
        """Execute a DML statement and return the row-count affected.

        Parameters
        ----------
        sql
            SQL DML statement.
        params
            Optional bind parameters.

        Returns
        -------
        int
            Number of rows affected.
        """
        with self.managed_connection() as conn:
            result = conn.execute(text(sql), params or {})
            affected = result.rowcount
            log.debug("Executed statement — %d rows affected", affected)
            return affected

    def execute_sql_file(self, path: str) -> None:
        """Read ``path`` and execute its contents as a single SQL statement."""
        with open(path, "r", encoding="utf-8") as f:
            sql = f.read()
        with self.managed_connection() as conn:
            conn.execute(text(sql))
        log.info("Executed SQL file: %s", path)

    # ------------------------------------------------------------------
    # Upsert
    # ------------------------------------------------------------------
    def upsert_dataframe(
        self,
        df: pd.DataFrame,
        table: str,
        conflict_columns: Sequence[str],
        update_columns: Sequence[str] | None = None,
        schema: str = "public",
        chunk_size: int = 5_000,
    ) -> int:
        """Idempotent upsert of ``df`` into ``schema.table``.

        Uses ``INSERT … ON CONFLICT (conflict_columns) DO UPDATE`` so it is
        safe to re-run for the same logical batch.

        Parameters
        ----------
        df
            DataFrame whose column names match the target table.
        table
            Target table name.
        conflict_columns
            Columns that define the unique constraint for conflict detection.
        update_columns
            Columns to update on conflict. Defaults to all non-conflict cols.
        schema
            Postgres schema (default ``public``).
        chunk_size
            Max rows per INSERT statement.

        Returns
        -------
        int
            Total rows processed.
        """
        if df.empty:
            log.info("upsert_dataframe: empty DataFrame for %s.%s — skipping", schema, table)
            return 0

        cols = list(df.columns)
        upd_cols = update_columns or [c for c in cols if c not in conflict_columns]

        conflict_str = ", ".join(conflict_columns)
        update_str = ", ".join(f"{c} = EXCLUDED.{c}" for c in upd_cols)
        if upd_cols:
            on_conflict = f"DO UPDATE SET {update_str}"
        else:
            on_conflict = "DO NOTHING"

        col_str = ", ".join(cols)
        placeholder_str = ", ".join(f":{c}" for c in cols)

        sql = (
            f"INSERT INTO {schema}.{table} ({col_str})\n"
            f"VALUES ({placeholder_str})\n"
            f"ON CONFLICT ({conflict_str}) {on_conflict}"
        )

        total = 0
        with self.managed_connection() as conn:
            for start in range(0, len(df), chunk_size):
                chunk = df.iloc[start : start + chunk_size]
                records = chunk.where(pd.notnull(chunk), None).to_dict("records")
                conn.execute(text(sql), records)
                total += len(chunk)
                log.debug(
                    "Upserted %d/%d rows into %s.%s", total, len(df), schema, table
                )

        log.info("Upsert complete — %d rows into %s.%s", total, schema, table)
        return total

    def truncate_table(self, table: str, schema: str = "public") -> None:
        """Truncate a table (used for staging resets)."""
        with self.managed_connection() as conn:
            conn.execute(text(f"TRUNCATE TABLE {schema}.{table} RESTART IDENTITY CASCADE"))
        log.info("Truncated %s.%s", schema, table)

    def refresh_materialized_view(self, view: str, concurrently: bool = True) -> None:
        """Refresh a materialized view.

        Parameters
        ----------
        view
            View name (optionally schema-qualified).
        concurrently
            Use ``CONCURRENTLY`` for zero-downtime refresh (requires a unique index).
        """
        mode = "CONCURRENTLY" if concurrently else ""
        with self.managed_connection() as conn:
            conn.execute(text(f"REFRESH MATERIALIZED VIEW {mode} {view}"))
        log.info("Refreshed materialized view: %s", view)

    def table_row_count(self, table: str, schema: str = "public") -> int:
        """Return the current row count of a table."""
        with self.managed_connection() as conn:
            result = conn.execute(text(f"SELECT COUNT(*) FROM {schema}.{table}"))
            return int(result.scalar())

    def table_exists(self, table: str, schema: str = "public") -> bool:
        """Return True if the table exists."""
        sql = """
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = :schema AND table_name = :table
            )
        """
        with self.managed_connection() as conn:
            result = conn.execute(text(sql), {"schema": schema, "table": table})
            return bool(result.scalar())
