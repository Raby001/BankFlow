-- =============================================================================
-- BankFlow Data Warehouse: Fact Tables & Gold Analytical Marts
-- =============================================================================

-- 1. Core Atomic Fact Table: Individual Financial Transactions
CREATE TABLE IF NOT EXISTS dw.fact_transactions (
    transaction_id          VARCHAR(40) PRIMARY KEY,
    date_key                INTEGER NOT NULL REFERENCES dw.dim_date (date_key),
    account_key             INTEGER NOT NULL REFERENCES dw.dim_account (account_key),
    customer_key            INTEGER NOT NULL REFERENCES dw.dim_customer (customer_key),
    branch_key              INTEGER NOT NULL REFERENCES dw.dim_branch (branch_key),
    transaction_type_key    SMALLINT NOT NULL REFERENCES dw.dim_transaction_type (transaction_type_key),
    transaction_timestamp   TIMESTAMPTZ NOT NULL,
    currency                CHAR(3) NOT NULL,
    amount_original         NUMERIC(18, 2) NOT NULL CHECK (amount_original > 0),
    exchange_rate_to_usd    NUMERIC(12, 6) NOT NULL CHECK (exchange_rate_to_usd > 0),
    amount_usd              NUMERIC(18, 2) NOT NULL CHECK (amount_usd > 0),
    channel                 VARCHAR(30) NOT NULL,
    status                  VARCHAR(20) NOT NULL,
    merchant_category       VARCHAR(60),
    counterparty_account_id VARCHAR(32),
    batch_id                VARCHAR(64) NOT NULL,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_tx_date ON dw.fact_transactions (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_tx_account ON dw.fact_transactions (account_key);
CREATE INDEX IF NOT EXISTS idx_fact_tx_customer ON dw.fact_transactions (customer_key);
CREATE INDEX IF NOT EXISTS idx_fact_tx_branch ON dw.fact_transactions (branch_key);
CREATE INDEX IF NOT EXISTS idx_fact_tx_type ON dw.fact_transactions (transaction_type_key);
CREATE INDEX IF NOT EXISTS idx_fact_tx_date_branch ON dw.fact_transactions (date_key, branch_key);


-- 2. Aggregate Fact Table: Daily Transaction Summary (Gold Dataset #1)
CREATE TABLE IF NOT EXISTS dw.fact_daily_transaction_summary (
    date_key                INTEGER NOT NULL REFERENCES dw.dim_date (date_key),
    branch_key              INTEGER NOT NULL REFERENCES dw.dim_branch (branch_key),
    transaction_type_key    SMALLINT NOT NULL REFERENCES dw.dim_transaction_type (transaction_type_key),
    transaction_count       BIGINT NOT NULL,
    unique_accounts         BIGINT NOT NULL,
    unique_customers        BIGINT NOT NULL,
    total_amount_usd        NUMERIC(18, 2) NOT NULL,
    avg_amount_usd          NUMERIC(18, 2) NOT NULL,
    min_amount_usd          NUMERIC(18, 2) NOT NULL,
    max_amount_usd          NUMERIC(18, 2) NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (date_key, branch_key, transaction_type_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_daily_branch ON dw.fact_daily_transaction_summary (branch_key);
CREATE INDEX IF NOT EXISTS idx_fact_daily_type ON dw.fact_daily_transaction_summary (transaction_type_key);


-- 3. Gold Mart: Monthly Transaction Summary (Gold Dataset #2)
CREATE TABLE IF NOT EXISTS dw.gold_monthly_transaction_summary (
    year_month              CHAR(7) PRIMARY KEY,
    transaction_count       BIGINT NOT NULL,
    active_accounts         BIGINT NOT NULL,
    active_customers        BIGINT NOT NULL,
    total_amount_usd        NUMERIC(18, 2) NOT NULL,
    total_deposits_usd      NUMERIC(18, 2) NOT NULL,
    total_withdrawals_usd   NUMERIC(18, 2) NOT NULL,
    net_cashflow_usd        NUMERIC(18, 2) NOT NULL,
    avg_transaction_usd     NUMERIC(18, 2) NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 4. Gold Mart: Account Activity Analysis (Gold Dataset #6)
CREATE TABLE IF NOT EXISTS dw.gold_account_activity (
    account_key             INTEGER PRIMARY KEY REFERENCES dw.dim_account (account_key),
    account_id              VARCHAR(32) NOT NULL UNIQUE,
    customer_key            INTEGER NOT NULL REFERENCES dw.dim_customer (customer_key),
    branch_key              INTEGER NOT NULL REFERENCES dw.dim_branch (branch_key),
    transaction_count       BIGINT NOT NULL,
    total_inflow_usd        NUMERIC(18, 2) NOT NULL,
    total_outflow_usd       NUMERIC(18, 2) NOT NULL,
    net_flow_usd            NUMERIC(18, 2) NOT NULL,
    avg_transaction_usd     NUMERIC(18, 2) NOT NULL,
    first_transaction_date  DATE,
    last_transaction_date   DATE,
    activity_tier           VARCHAR(20) NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 5. Gold Mart: Customer Transaction Activity (Gold Dataset #7)
CREATE TABLE IF NOT EXISTS dw.gold_customer_activity (
    customer_key            INTEGER PRIMARY KEY REFERENCES dw.dim_customer (customer_key),
    customer_id             VARCHAR(32) NOT NULL UNIQUE,
    account_count           INTEGER NOT NULL,
    transaction_count       BIGINT NOT NULL,
    total_volume_usd        NUMERIC(18, 2) NOT NULL,
    total_deposits_usd      NUMERIC(18, 2) NOT NULL,
    total_withdrawals_usd   NUMERIC(18, 2) NOT NULL,
    avg_transaction_usd     NUMERIC(18, 2) NOT NULL,
    first_transaction_date  DATE,
    last_transaction_date   DATE,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 6. Gold Mart: Branch Performance (Gold Dataset #8)
CREATE TABLE IF NOT EXISTS dw.gold_branch_performance (
    branch_key              INTEGER PRIMARY KEY REFERENCES dw.dim_branch (branch_key),
    branch_id               VARCHAR(32) NOT NULL UNIQUE,
    total_accounts          BIGINT NOT NULL,
    active_customers        BIGINT NOT NULL,
    transaction_count       BIGINT NOT NULL,
    total_volume_usd        NUMERIC(18, 2) NOT NULL,
    total_deposits_usd      NUMERIC(18, 2) NOT NULL,
    total_withdrawals_usd   NUMERIC(18, 2) NOT NULL,
    net_deposit_flow_usd    NUMERIC(18, 2) NOT NULL,
    avg_transaction_usd     NUMERIC(18, 2) NOT NULL,
    volume_rank             INTEGER NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
