"""Custom Airflow hooks."""

from plugins.hooks.postgres_warehouse_hook import PostgresWarehouseHook

__all__ = ["PostgresWarehouseHook"]
