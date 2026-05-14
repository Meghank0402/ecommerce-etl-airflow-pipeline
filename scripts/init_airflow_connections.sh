#!/usr/bin/env bash
# =============================================================================
# init_airflow_connections.sh
#
# Creates all Airflow connections required by the e-commerce ETL pipeline.
# Run this script once after deploying Airflow, or re-run at any time to
# update existing connections (--overwrite makes it idempotent).
#
# Usage:
#   bash scripts/init_airflow_connections.sh
#
# The script reads connection parameters from a .env file if one exists in
# the repository root.  If no .env file is found the hardcoded defaults below
# are used.  Any value can be overridden by exporting it before running:
#
#   WAREHOUSE_PASSWORD=s3cr3t bash scripts/init_airflow_connections.sh
#
# The script must be run where the `airflow` CLI is available, i.e. inside the
# airflow-webserver or airflow-worker container:
#
#   docker compose exec airflow-webserver bash scripts/init_airflow_connections.sh
# =============================================================================

set -euo pipefail

# ---------------------------------------------------------------------------
# Locate the repository root (one level above this script's directory).
# ---------------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

# ---------------------------------------------------------------------------
# Load .env if present.
# Exported variables already in the shell take precedence over .env.
# ---------------------------------------------------------------------------
ENV_FILE="${REPO_ROOT}/.env"
if [[ -f "${ENV_FILE}" ]]; then
    echo "[init_airflow_connections] Loading environment from ${ENV_FILE}"
    # Export only KEY=VALUE lines; skip comments (#) and blank lines.
    while IFS='=' read -r key value; do
        # Skip blank lines and lines starting with #
        [[ -z "${key}" || "${key}" =~ ^# ]] && continue
        # Strip inline comments and surrounding quotes from value
        value="${value%%#*}"
        value="${value%"${value##*[![:space:]]}"}"  # trim trailing whitespace
        value="${value#\"}" value="${value%\"}"       # remove surrounding "
        value="${value#\'}" value="${value%\'}"       # remove surrounding '
        # Only set if not already exported
        if [[ -z "${!key+_}" ]]; then
            export "${key}=${value}"
        fi
    done < "${ENV_FILE}"
else
    echo "[init_airflow_connections] No .env found at ${ENV_FILE}; using defaults."
fi

# ---------------------------------------------------------------------------
# Connection parameter defaults.
# Precedence: pre-exported shell variable > .env value > default below.
# ---------------------------------------------------------------------------

# --- Postgres: E-commerce data warehouse ----
: "${WAREHOUSE_HOST:=postgres-warehouse}"
: "${WAREHOUSE_PORT:=5432}"
: "${WAREHOUSE_USER:=warehouse}"
: "${WAREHOUSE_PASSWORD:=warehouse}"
: "${WAREHOUSE_DB:=ecommerce_dw}"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

log() { echo "[init_airflow_connections] $*"; }

section() {
    echo ""
    echo "============================================================"
    echo " $*"
    echo "============================================================"
}

# add_or_overwrite_connection <conn_id> [airflow connections add flags...]
# Deletes the existing connection (if any) then creates it fresh.
# Using --overwrite is cleaner but was added only in Airflow 2.3; the
# delete-then-add pattern works across all 2.x versions.
add_connection() {
    local conn_id="$1"
    shift
    log "Registering connection: ${conn_id}"
    # Suppress "connection not found" errors on first run.
    airflow connections delete "${conn_id}" 2>/dev/null || true
    airflow connections add "${conn_id}" "$@"
    log "  OK: ${conn_id}"
}

# ---------------------------------------------------------------------------
# 1. warehouse_postgres — analytical Postgres data warehouse
#    Used by: PostgresWarehouseHook, PostgresUpsertOperator, WarehouseLoader
# ---------------------------------------------------------------------------
section "1. warehouse_postgres (analytical data warehouse)"

add_connection "warehouse_postgres" \
    --conn-type     "postgres" \
    --conn-host     "${WAREHOUSE_HOST}" \
    --conn-port     "${WAREHOUSE_PORT}" \
    --conn-login    "${WAREHOUSE_USER}" \
    --conn-password "${WAREHOUSE_PASSWORD}" \
    --conn-schema   "${WAREHOUSE_DB}"

log "  host=${WAREHOUSE_HOST}  port=${WAREHOUSE_PORT}  db=${WAREHOUSE_DB}  user=${WAREHOUSE_USER}"

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------
section "Registered connections"
airflow connections list

echo ""
log "All connections registered successfully."
