-- =============================================================================
-- BankFlow Data Warehouse: Audit, Monitoring & Reconciliation Tables
-- =============================================================================

-- Tracks each pipeline execution end-to-end
CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id                  VARCHAR(80) PRIMARY KEY,
    dag_id                  VARCHAR(100) NOT NULL,
    batch_id                VARCHAR(64) NOT NULL,
    status                  VARCHAR(30) NOT NULL, -- running, success, failed, warning
    started_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at             TIMESTAMPTZ,
    duration_seconds        NUMERIC(12, 2),
    records_extracted       BIGINT DEFAULT 0,
    records_processed       BIGINT DEFAULT 0,
    records_rejected        BIGINT DEFAULT 0,
    records_loaded          BIGINT DEFAULT 0,
    error_message           TEXT
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started ON audit.pipeline_runs (started_at DESC);


-- Entity-level reconciliation between Bronze, Silver, Quarantine, and Warehouse
CREATE TABLE IF NOT EXISTS audit.reconciliation_logs (
    reconciliation_id       BIGSERIAL PRIMARY KEY,
    run_id                  VARCHAR(80) NOT NULL REFERENCES audit.pipeline_runs (run_id),
    entity_name             VARCHAR(50) NOT NULL,
    bronze_row_count        BIGINT NOT NULL,
    silver_row_count        BIGINT NOT NULL,
    quarantine_row_count    BIGINT NOT NULL,
    warehouse_row_count     BIGINT NOT NULL,
    bronze_total_amount     NUMERIC(18, 2),
    silver_total_amount_usd NUMERIC(18, 2),
    warehouse_total_amount_usd NUMERIC(18, 2),
    count_variance          BIGINT NOT NULL,
    amount_variance         NUMERIC(18, 2),
    quarantine_breakdown    JSONB,
    reconciliation_status   VARCHAR(30) NOT NULL, -- matched, variance_explained, mismatch
    explanation             TEXT,
    checked_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_recon_run_id ON audit.reconciliation_logs (run_id);
CREATE INDEX IF NOT EXISTS idx_recon_entity ON audit.reconciliation_logs (entity_name, checked_at DESC);
