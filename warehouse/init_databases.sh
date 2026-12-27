#!/usr/bin/env bash
set -euo pipefail

# =============================================================================
# BankFlow PostgreSQL Bootstrap Script
# Runs automatically on first container startup via /docker-entrypoint-initdb.d/
# Creates:
#   1. Dedicated Airflow metadata role & database
#   2. Dedicated BankFlow Data Warehouse role & database
#   3. Star Schema (dw), Staging (stg), and Audit (audit) schemas + tables + views
# =============================================================================

echo "[BankFlow DB Init] Creating roles and databases..."

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-EOSQL
    -- 1. Airflow metadata role and database
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = '${AIRFLOW_DB_USER}') THEN
            CREATE ROLE ${AIRFLOW_DB_USER} LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
        END IF;
    END
    \$\$;

    SELECT 'CREATE DATABASE ${AIRFLOW_DB_NAME} OWNER ${AIRFLOW_DB_USER}'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${AIRFLOW_DB_NAME}')\gexec

    -- 2. BankFlow Data Warehouse role and database
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = '${WAREHOUSE_DB_USER}') THEN
            CREATE ROLE ${WAREHOUSE_DB_USER} LOGIN PASSWORD '${WAREHOUSE_DB_PASSWORD}';
        END IF;
    END
    \$\$;

    SELECT 'CREATE DATABASE ${WAREHOUSE_DB_NAME} OWNER ${WAREHOUSE_DB_USER}'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${WAREHOUSE_DB_NAME}')\gexec
EOSQL

echo "[BankFlow DB Init] Initializing Data Warehouse schemas, tables, and views..."

for sql_file in \
    /opt/warehouse_sql/schema.sql \
    /opt/warehouse_sql/dimension_tables.sql \
    /opt/warehouse_sql/fact_tables.sql \
    /opt/warehouse_sql/audit_tables.sql \
    /opt/warehouse_sql/analytics_views.sql
do
    echo "[BankFlow DB Init] Executing ${sql_file}..."
    PGPASSWORD="${WAREHOUSE_DB_PASSWORD}" psql \
        -v ON_ERROR_STOP=1 \
        --username "${WAREHOUSE_DB_USER}" \
        --dbname "${WAREHOUSE_DB_NAME}" \
        -f "${sql_file}"
done

echo "[BankFlow DB Init] Initialization completed successfully."
