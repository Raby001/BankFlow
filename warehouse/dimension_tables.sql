-- =============================================================================
-- BankFlow Data Warehouse: Dimension Tables (Star Schema)
-- =============================================================================

-- 1. Date Dimension (Pre-populated 2020-01-01 to 2030-12-31)
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key         INTEGER PRIMARY KEY,         -- YYYYMMDD surrogate key
    full_date        DATE NOT NULL UNIQUE,
    day_of_week      SMALLINT NOT NULL,           -- 1=Monday .. 7=Sunday (ISO)
    day_name         VARCHAR(15) NOT NULL,
    day_of_month     SMALLINT NOT NULL,
    day_of_year      SMALLINT NOT NULL,
    week_of_year     SMALLINT NOT NULL,
    month_number     SMALLINT NOT NULL,
    month_name       VARCHAR(15) NOT NULL,
    year_month       CHAR(7) NOT NULL,            -- YYYY-MM
    quarter          SMALLINT NOT NULL,
    quarter_label    CHAR(7) NOT NULL,            -- YYYY-Q1
    year             SMALLINT NOT NULL,
    is_weekend       BOOLEAN NOT NULL
);

INSERT INTO dw.dim_date (
    date_key, full_date, day_of_week, day_name, day_of_month, day_of_year,
    week_of_year, month_number, month_name, year_month, quarter, quarter_label,
    year, is_weekend
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER            AS date_key,
    d::DATE                                     AS full_date,
    EXTRACT(ISODOW FROM d)::SMALLINT            AS day_of_week,
    TRIM(TO_CHAR(d, 'Day'))                     AS day_name,
    EXTRACT(DAY FROM d)::SMALLINT               AS day_of_month,
    EXTRACT(DOY FROM d)::SMALLINT               AS day_of_year,
    EXTRACT(WEEK FROM d)::SMALLINT              AS week_of_year,
    EXTRACT(MONTH FROM d)::SMALLINT             AS month_number,
    TRIM(TO_CHAR(d, 'Month'))                   AS month_name,
    TO_CHAR(d, 'YYYY-MM')                       AS year_month,
    EXTRACT(QUARTER FROM d)::SMALLINT           AS quarter,
    TO_CHAR(d, 'YYYY') || '-Q' || EXTRACT(QUARTER FROM d)::TEXT AS quarter_label,
    EXTRACT(YEAR FROM d)::SMALLINT              AS year,
    EXTRACT(ISODOW FROM d) IN (6, 7)            AS is_weekend
FROM generate_series('2020-01-01'::DATE, '2030-12-31'::DATE, INTERVAL '1 day') AS gs(d)
ON CONFLICT (date_key) DO NOTHING;

CREATE INDEX IF NOT EXISTS idx_dim_date_year_month ON dw.dim_date (year_month);
CREATE INDEX IF NOT EXISTS idx_dim_date_year_quarter ON dw.dim_date (year, quarter);


-- 2. Transaction Type Dimension
CREATE TABLE IF NOT EXISTS dw.dim_transaction_type (
    transaction_type_key  SMALLSERIAL PRIMARY KEY,
    transaction_type_code VARCHAR(30) NOT NULL UNIQUE,
    transaction_type_name VARCHAR(60) NOT NULL,
    cashflow_direction    VARCHAR(20) NOT NULL,   -- inflow, outflow, internal
    description           TEXT NOT NULL
);

INSERT INTO dw.dim_transaction_type (
    transaction_type_code, transaction_type_name, cashflow_direction, description
)
VALUES
    ('deposit',    'Deposit',    'inflow',   'Funds credited into a customer bank account'),
    ('withdrawal', 'Withdrawal', 'outflow',  'Funds debited as cash or cash-equivalent withdrawal'),
    ('transfer',   'Transfer',   'internal', 'Funds moved between bank accounts'),
    ('payment',    'Payment',    'outflow',  'Funds paid to merchants, utilities, or billers')
ON CONFLICT (transaction_type_code) DO NOTHING;


-- 3. Branch Dimension
CREATE TABLE IF NOT EXISTS dw.dim_branch (
    branch_key      SERIAL PRIMARY KEY,
    branch_id       VARCHAR(32) NOT NULL UNIQUE,
    branch_name     VARCHAR(120) NOT NULL,
    city            VARCHAR(80) NOT NULL,
    state           VARCHAR(80) NOT NULL,
    region          VARCHAR(50) NOT NULL,
    country         VARCHAR(60) NOT NULL DEFAULT 'United States',
    opened_date     DATE,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dim_branch_region ON dw.dim_branch (region);


-- 4. Customer Dimension
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key      SERIAL PRIMARY KEY,
    customer_id       VARCHAR(32) NOT NULL UNIQUE,
    first_name        VARCHAR(80) NOT NULL,
    last_name         VARCHAR(80) NOT NULL,
    full_name         VARCHAR(165) GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED,
    email             VARCHAR(150),
    phone             VARCHAR(40),
    date_of_birth     DATE,
    city              VARCHAR(80),
    state             VARCHAR(80),
    country           VARCHAR(60) DEFAULT 'United States',
    customer_segment  VARCHAR(40) NOT NULL DEFAULT 'retail', -- retail, affluent, business
    kyc_status        VARCHAR(30) NOT NULL DEFAULT 'verified',
    signup_date       DATE,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dim_customer_segment ON dw.dim_customer (customer_segment);
CREATE INDEX IF NOT EXISTS idx_dim_customer_state ON dw.dim_customer (state);


-- 5. Account Dimension
CREATE TABLE IF NOT EXISTS dw.dim_account (
    account_key       SERIAL PRIMARY KEY,
    account_id        VARCHAR(32) NOT NULL UNIQUE,
    customer_key      INTEGER NOT NULL REFERENCES dw.dim_customer (customer_key),
    branch_key        INTEGER NOT NULL REFERENCES dw.dim_branch (branch_key),
    account_number    VARCHAR(40) NOT NULL,
    account_type      VARCHAR(30) NOT NULL,       -- checking, savings, business, credit
    currency          CHAR(3) NOT NULL DEFAULT 'USD',
    status            VARCHAR(20) NOT NULL,       -- active, inactive, frozen, closed
    opened_date       DATE,
    opening_balance   NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dim_account_customer ON dw.dim_account (customer_key);
CREATE INDEX IF NOT EXISTS idx_dim_account_branch ON dw.dim_account (branch_key);
CREATE INDEX IF NOT EXISTS idx_dim_account_type_status ON dw.dim_account (account_type, status);
