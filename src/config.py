"""Typed configuration loader.

Reads the YAML configuration file at ``config/config.yaml`` and merges it with
environment-variable overrides. Returns immutable, validated pydantic models.

Usage
-----
>>> from src.config import get_config
>>> cfg = get_config()
>>> cfg.warehouse.host
'postgres-warehouse'
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field, field_validator


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
class WarehouseConfig(BaseModel):
    """Connection details for the analytical Postgres warehouse."""

    host: str = Field(..., description="Hostname of the Postgres warehouse")
    port: int = Field(5432, ge=1, le=65535)
    user: str
    password: str
    database: str
    pool_size: int = Field(5, ge=1, le=50)
    pool_timeout: int = Field(30, ge=1, le=300)

    @property
    def sqlalchemy_url(self) -> str:
        """Return the SQLAlchemy connection URL."""
        return (
            f"postgresql+psycopg2://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )


class PathsConfig(BaseModel):
    """Filesystem locations used by the pipeline."""

    data_root: Path = Field(Path("/opt/airflow/data"))
    raw_dir: Path = Field(Path("/opt/airflow/data/raw"))
    sql_dir: Path = Field(Path("/opt/airflow/sql"))

    @field_validator("data_root", "raw_dir", "sql_dir", mode="before")
    @classmethod
    def _expand(cls, v: Any) -> Path:
        return Path(os.path.expandvars(str(v))).expanduser()


class QualityThresholds(BaseModel):
    """Tunable thresholds for data-quality gates."""

    max_null_pct: float = Field(0.01, ge=0.0, le=1.0)
    min_row_count: int = Field(1, ge=0)
    max_row_count: int = Field(10_000_000, ge=1)
    duplicate_pct_threshold: float = Field(0.0, ge=0.0, le=1.0)


class PipelineConfig(BaseModel):
    """Top-level pipeline configuration."""

    env: str = "local"
    log_level: str = "INFO"
    warehouse: WarehouseConfig
    paths: PathsConfig
    quality: QualityThresholds = Field(default_factory=QualityThresholds)
    batch_size: int = Field(5_000, ge=1)


# ---------------------------------------------------------------------------
# Loader
# ---------------------------------------------------------------------------
_DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent.parent / "config" / "config.yaml"


def _load_yaml(path: Path) -> dict[str, Any]:
    """Load and return a YAML file as a dict (empty dict if missing)."""
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def _apply_env_overrides(raw: dict[str, Any]) -> dict[str, Any]:
    """Overlay env-var values onto the raw YAML dict.

    Env vars take precedence so that the same image can be deployed across
    environments without code changes.
    """
    raw.setdefault("warehouse", {})
    raw["warehouse"]["host"] = os.getenv("WAREHOUSE_HOST", raw["warehouse"].get("host", "localhost"))
    raw["warehouse"]["port"] = int(os.getenv("WAREHOUSE_PORT", raw["warehouse"].get("port", 5432)))
    raw["warehouse"]["user"] = os.getenv("WAREHOUSE_USER", raw["warehouse"].get("user", "warehouse"))
    raw["warehouse"]["password"] = os.getenv(
        "WAREHOUSE_PASSWORD", raw["warehouse"].get("password", "warehouse")
    )
    raw["warehouse"]["database"] = os.getenv(
        "WAREHOUSE_DB", raw["warehouse"].get("database", "ecommerce_dw")
    )

    raw.setdefault("paths", {})
    if os.getenv("DATA_ROOT"):
        raw["paths"]["data_root"] = os.environ["DATA_ROOT"]
        raw["paths"].setdefault("raw_dir", f"{os.environ['DATA_ROOT']}/raw")

    raw["env"] = os.getenv("PIPELINE_ENV", raw.get("env", "local"))
    raw["log_level"] = os.getenv("LOG_LEVEL", raw.get("log_level", "INFO"))
    return raw


@lru_cache(maxsize=1)
def get_config(path: str | Path | None = None) -> PipelineConfig:
    """Load and cache the validated pipeline configuration.

    Parameters
    ----------
    path
        Optional override of the YAML path (mostly for tests).

    Returns
    -------
    PipelineConfig
        Validated, immutable configuration object.
    """
    cfg_path = Path(path) if path else _DEFAULT_CONFIG_PATH
    raw = _load_yaml(cfg_path)
    merged = _apply_env_overrides(raw)
    return PipelineConfig.model_validate(merged)


def reset_config_cache() -> None:
    """Clear the cached config (used by tests)."""
    get_config.cache_clear()
