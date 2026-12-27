-- =============================================================================
-- BankFlow Data Warehouse: Schemas & Permissions
-- =============================================================================
-- Schema layout:
--   dw    : Power BI-ready Star Schema (dimensions, facts, and analytical marts)
--   stg   : Transient staging tables used for idempotent UPSERT merges
--   audit : Pipeline run logs, data quality metrics, and reconciliation history
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS audit;

COMMENT ON SCHEMA dw IS 'BankFlow Star Schema Data Warehouse for BI and Analytics';
COMMENT ON SCHEMA stg IS 'Staging area for idempotent batch merges into dw';
COMMENT ON SCHEMA audit IS 'Pipeline observability, reconciliation, and data quality logs';
