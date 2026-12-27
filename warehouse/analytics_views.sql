-- =============================================================================
-- BankFlow Data Warehouse: Power BI Analytical Views
-- =============================================================================
-- Power BI can connect directly to the Star Schema tables in `dw` OR query
-- these curated analytical views for quick dashboards and validation.
-- =============================================================================

CREATE OR REPLACE VIEW dw.vw_deposits_and_withdrawals AS
SELECT
    d.full_date,
    d.year_month,
    b.branch_id,
    b.branch_name,
    b.region,
    SUM(CASE WHEN tt.transaction_type_code = 'deposit' THEN f.amount_usd ELSE 0 END)    AS total_deposits_usd,
    SUM(CASE WHEN tt.transaction_type_code = 'withdrawal' THEN f.amount_usd ELSE 0 END) AS total_withdrawals_usd,
    SUM(CASE WHEN tt.transaction_type_code = 'deposit' THEN f.amount_usd
             WHEN tt.transaction_type_code = 'withdrawal' THEN -f.amount_usd
             ELSE 0 END)                                                                AS net_deposit_flow_usd,
    COUNT(*) FILTER (WHERE tt.transaction_type_code = 'deposit')                        AS deposit_count,
    COUNT(*) FILTER (WHERE tt.transaction_type_code = 'withdrawal')                     AS withdrawal_count
FROM dw.fact_transactions f
JOIN dw.dim_date d ON f.date_key = d.date_key
JOIN dw.dim_branch b ON f.branch_key = b.branch_key
JOIN dw.dim_transaction_type tt ON f.transaction_type_key = tt.transaction_type_key
GROUP BY d.full_date, d.year_month, b.branch_id, b.branch_name, b.region;


CREATE OR REPLACE VIEW dw.vw_transaction_volume_by_branch AS
SELECT
    b.branch_id,
    b.branch_name,
    b.city,
    b.state,
    b.region,
    COUNT(f.transaction_id)          AS transaction_count,
    COUNT(DISTINCT f.account_key)    AS active_accounts,
    COUNT(DISTINCT f.customer_key)   AS active_customers,
    COALESCE(SUM(f.amount_usd), 0)   AS total_volume_usd,
    COALESCE(AVG(f.amount_usd), 0)   AS avg_transaction_usd
FROM dw.dim_branch b
LEFT JOIN dw.fact_transactions f ON b.branch_key = f.branch_key
GROUP BY b.branch_id, b.branch_name, b.city, b.state, b.region;


CREATE OR REPLACE VIEW dw.vw_transaction_volume_by_type AS
SELECT
    tt.transaction_type_code,
    tt.transaction_type_name,
    tt.cashflow_direction,
    COUNT(f.transaction_id)          AS transaction_count,
    COALESCE(SUM(f.amount_usd), 0)   AS total_volume_usd,
    COALESCE(AVG(f.amount_usd), 0)   AS avg_transaction_usd,
    ROUND(
        100.0 * COUNT(f.transaction_id) / NULLIF(SUM(COUNT(f.transaction_id)) OVER (), 0),
        2
    )                                AS pct_of_transactions
FROM dw.dim_transaction_type tt
LEFT JOIN dw.fact_transactions f ON tt.transaction_type_key = f.transaction_type_key
GROUP BY tt.transaction_type_code, tt.transaction_type_name, tt.cashflow_direction;
