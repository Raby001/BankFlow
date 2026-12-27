"""
BankFlow PySpark Job: Gold & Silver -> PostgreSQL Data Warehouse
----------------------------------------------------------------
Uses a production-grade Staging + Atomic SQL UPSERT pattern:
  1. Spark writes cleaned dimensions and Gold analytical tables to `stg.*` tables via JDBC.
  2. PostgreSQL executes transactional `INSERT INTO dw.* ... ON CONFLICT DO UPDATE` merges
     that resolve surrogate keys and enforce foreign key integrity.

Why this pattern?
  - 100% idempotent: re-running never duplicates rows or breaks Power BI relationships.
  - Preserves surrogate keys (`branch_key`, `customer_key`, `account_key`) across runs.
"""

from __future__ import annotations

import argparse
import logging

import psycopg2
from pyspark.sql import DataFrame

from config.settings import PostgresSettings, get_settings
from spark.jobs.spark_session import build_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("bankflow.spark.gold_to_warehouse")


def _stage_to_postgres(df: DataFrame, table_name: str, pg: PostgresSettings) -> int:
    """Write DataFrame to a transient PostgreSQL staging table (`stg.<table_name>`)."""
    row_count = df.count()
    (
        df.write.format("jdbc")
        .option("url", pg.jdbc_url)
        .option("dbtable", f"stg.{table_name}")
        .option("user", pg.user)
        .option("password", pg.password)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "2000")
        .mode("overwrite")
        .save()
    )
    logger.info("Staged %d rows -> stg.%s", row_count, table_name)
    return row_count


MERGE_SQL_STATEMENTS = [
    # 1. dim_branch
    """
    INSERT INTO dw.dim_branch (
        branch_id, branch_name, city, state, region, country, opened_date, is_active, updated_at
    )
    SELECT
        branch_id, branch_name, city, state, region, country, opened_date, is_active, updated_at
    FROM stg.dim_branch
    ON CONFLICT (branch_id) DO UPDATE SET
        branch_name = EXCLUDED.branch_name,
        city        = EXCLUDED.city,
        state       = EXCLUDED.state,
        region      = EXCLUDED.region,
        country     = EXCLUDED.country,
        opened_date = EXCLUDED.opened_date,
        is_active   = EXCLUDED.is_active,
        updated_at  = NOW();
    """,
    # 2. dim_customer
    """
    INSERT INTO dw.dim_customer (
        customer_id, first_name, last_name, email, phone, date_of_birth,
        city, state, country, customer_segment, kyc_status, signup_date, updated_at
    )
    SELECT
        customer_id, first_name, last_name, email, phone, date_of_birth,
        city, state, country, customer_segment, kyc_status, signup_date, updated_at
    FROM stg.dim_customer
    ON CONFLICT (customer_id) DO UPDATE SET
        first_name       = EXCLUDED.first_name,
        last_name        = EXCLUDED.last_name,
        email            = EXCLUDED.email,
        phone            = EXCLUDED.phone,
        date_of_birth    = EXCLUDED.date_of_birth,
        city             = EXCLUDED.city,
        state            = EXCLUDED.state,
        country          = EXCLUDED.country,
        customer_segment = EXCLUDED.customer_segment,
        kyc_status       = EXCLUDED.kyc_status,
        signup_date      = EXCLUDED.signup_date,
        updated_at       = NOW();
    """,
    # 3. dim_account (resolves customer_key and branch_key)
    """
    INSERT INTO dw.dim_account (
        account_id, customer_key, branch_key, account_number, account_type,
        currency, status, opened_date, opening_balance, updated_at
    )
    SELECT
        s.account_id,
        c.customer_key,
        b.branch_key,
        s.account_number,
        s.account_type,
        s.currency,
        s.status,
        s.opened_date,
        s.opening_balance,
        s.updated_at
    FROM stg.dim_account s
    JOIN dw.dim_customer c ON c.customer_id = s.customer_id
    JOIN dw.dim_branch b ON b.branch_id = s.branch_id
    ON CONFLICT (account_id) DO UPDATE SET
        customer_key    = EXCLUDED.customer_key,
        branch_key      = EXCLUDED.branch_key,
        account_number  = EXCLUDED.account_number,
        account_type    = EXCLUDED.account_type,
        currency        = EXCLUDED.currency,
        status          = EXCLUDED.status,
        opened_date     = EXCLUDED.opened_date,
        opening_balance = EXCLUDED.opening_balance,
        updated_at      = NOW();
    """,
    # 4. fact_transactions (atomic Star Schema fact table)
    """
    INSERT INTO dw.fact_transactions (
        transaction_id, date_key, account_key, customer_key, branch_key,
        transaction_type_key, transaction_timestamp, currency, amount_original,
        exchange_rate_to_usd, amount_usd, channel, status, merchant_category,
        counterparty_account_id, batch_id, loaded_at
    )
    SELECT
        s.transaction_id,
        s.date_key,
        a.account_key,
        c.customer_key,
        b.branch_key,
        tt.transaction_type_key,
        s.transaction_timestamp,
        s.currency,
        s.amount_original,
        s.exchange_rate_to_usd,
        s.amount_usd,
        s.channel,
        s.status,
        s.merchant_category,
        s.counterparty_account_id,
        s.batch_id,
        NOW()
    FROM stg.fact_transactions s
    JOIN dw.dim_date d ON d.date_key = s.date_key
    JOIN dw.dim_account a ON a.account_id = s.account_id
    JOIN dw.dim_customer c ON c.customer_id = s.customer_id
    JOIN dw.dim_branch b ON b.branch_id = s.branch_id
    JOIN dw.dim_transaction_type tt ON tt.transaction_type_code = s.transaction_type
    ON CONFLICT (transaction_id) DO UPDATE SET
        date_key                = EXCLUDED.date_key,
        account_key             = EXCLUDED.account_key,
        customer_key            = EXCLUDED.customer_key,
        branch_key              = EXCLUDED.branch_key,
        transaction_type_key    = EXCLUDED.transaction_type_key,
        transaction_timestamp   = EXCLUDED.transaction_timestamp,
        currency                = EXCLUDED.currency,
        amount_original         = EXCLUDED.amount_original,
        exchange_rate_to_usd    = EXCLUDED.exchange_rate_to_usd,
        amount_usd              = EXCLUDED.amount_usd,
        channel                 = EXCLUDED.channel,
        status                  = EXCLUDED.status,
        merchant_category       = EXCLUDED.merchant_category,
        counterparty_account_id = EXCLUDED.counterparty_account_id,
        batch_id                = EXCLUDED.batch_id,
        loaded_at               = NOW();
    """,
    # 5. fact_daily_transaction_summary
    """
    INSERT INTO dw.fact_daily_transaction_summary (
        date_key, branch_key, transaction_type_key,
        transaction_count, unique_accounts, unique_customers,
        total_amount_usd, avg_amount_usd, min_amount_usd, max_amount_usd, updated_at
    )
    SELECT
        s.date_key,
        b.branch_key,
        tt.transaction_type_key,
        s.transaction_count,
        s.unique_accounts,
        s.unique_customers,
        s.total_amount_usd,
        s.avg_amount_usd,
        s.min_amount_usd,
        s.max_amount_usd,
        NOW()
    FROM stg.fact_daily_transaction_summary s
    JOIN dw.dim_date d ON d.date_key = s.date_key
    JOIN dw.dim_branch b ON b.branch_id = s.branch_id
    JOIN dw.dim_transaction_type tt ON tt.transaction_type_code = s.transaction_type
    ON CONFLICT (date_key, branch_key, transaction_type_key) DO UPDATE SET
        transaction_count = EXCLUDED.transaction_count,
        unique_accounts   = EXCLUDED.unique_accounts,
        unique_customers  = EXCLUDED.unique_customers,
        total_amount_usd  = EXCLUDED.total_amount_usd,
        avg_amount_usd    = EXCLUDED.avg_amount_usd,
        min_amount_usd    = EXCLUDED.min_amount_usd,
        max_amount_usd    = EXCLUDED.max_amount_usd,
        updated_at        = NOW();
    """,
    # 6. gold_monthly_transaction_summary
    """
    INSERT INTO dw.gold_monthly_transaction_summary (
        year_month, transaction_count, active_accounts, active_customers,
        total_amount_usd, total_deposits_usd, total_withdrawals_usd,
        net_cashflow_usd, avg_transaction_usd, updated_at
    )
    SELECT
        year_month, transaction_count, active_accounts, active_customers,
        total_amount_usd, total_deposits_usd, total_withdrawals_usd,
        net_cashflow_usd, avg_transaction_usd, NOW()
    FROM stg.gold_monthly_transaction_summary
    ON CONFLICT (year_month) DO UPDATE SET
        transaction_count     = EXCLUDED.transaction_count,
        active_accounts       = EXCLUDED.active_accounts,
        active_customers      = EXCLUDED.active_customers,
        total_amount_usd      = EXCLUDED.total_amount_usd,
        total_deposits_usd    = EXCLUDED.total_deposits_usd,
        total_withdrawals_usd = EXCLUDED.total_withdrawals_usd,
        net_cashflow_usd      = EXCLUDED.net_cashflow_usd,
        avg_transaction_usd   = EXCLUDED.avg_transaction_usd,
        updated_at            = NOW();
    """,
    # 7. gold_account_activity
    """
    INSERT INTO dw.gold_account_activity (
        account_key, account_id, customer_key, branch_key,
        transaction_count, total_inflow_usd, total_outflow_usd, net_flow_usd,
        avg_transaction_usd, first_transaction_date, last_transaction_date,
        activity_tier, updated_at
    )
    SELECT
        a.account_key,
        s.account_id,
        c.customer_key,
        b.branch_key,
        s.transaction_count,
        s.total_inflow_usd,
        s.total_outflow_usd,
        s.net_flow_usd,
        s.avg_transaction_usd,
        s.first_transaction_date,
        s.last_transaction_date,
        s.activity_tier,
        NOW()
    FROM stg.gold_account_activity s
    JOIN dw.dim_account a ON a.account_id = s.account_id
    JOIN dw.dim_customer c ON c.customer_id = s.customer_id
    JOIN dw.dim_branch b ON b.branch_id = s.branch_id
    ON CONFLICT (account_key) DO UPDATE SET
        transaction_count      = EXCLUDED.transaction_count,
        total_inflow_usd       = EXCLUDED.total_inflow_usd,
        total_outflow_usd      = EXCLUDED.total_outflow_usd,
        net_flow_usd           = EXCLUDED.net_flow_usd,
        avg_transaction_usd    = EXCLUDED.avg_transaction_usd,
        first_transaction_date = EXCLUDED.first_transaction_date,
        last_transaction_date  = EXCLUDED.last_transaction_date,
        activity_tier          = EXCLUDED.activity_tier,
        updated_at             = NOW();
    """,
    # 8. gold_customer_activity
    """
    INSERT INTO dw.gold_customer_activity (
        customer_key, customer_id, account_count, transaction_count,
        total_volume_usd, total_deposits_usd, total_withdrawals_usd,
        avg_transaction_usd, first_transaction_date, last_transaction_date, updated_at
    )
    SELECT
        c.customer_key,
        s.customer_id,
        s.account_count,
        s.transaction_count,
        s.total_volume_usd,
        s.total_deposits_usd,
        s.total_withdrawals_usd,
        s.avg_transaction_usd,
        s.first_transaction_date,
        s.last_transaction_date,
        NOW()
    FROM stg.gold_customer_activity s
    JOIN dw.dim_customer c ON c.customer_id = s.customer_id
    ON CONFLICT (customer_key) DO UPDATE SET
        account_count          = EXCLUDED.account_count,
        transaction_count      = EXCLUDED.transaction_count,
        total_volume_usd       = EXCLUDED.total_volume_usd,
        total_deposits_usd     = EXCLUDED.total_deposits_usd,
        total_withdrawals_usd  = EXCLUDED.total_withdrawals_usd,
        avg_transaction_usd    = EXCLUDED.avg_transaction_usd,
        first_transaction_date = EXCLUDED.first_transaction_date,
        last_transaction_date  = EXCLUDED.last_transaction_date,
        updated_at             = NOW();
    """,
    # 9. gold_branch_performance
    """
    INSERT INTO dw.gold_branch_performance (
        branch_key, branch_id, total_accounts, active_customers,
        transaction_count, total_volume_usd, total_deposits_usd,
        total_withdrawals_usd, net_deposit_flow_usd, avg_transaction_usd,
        volume_rank, updated_at
    )
    SELECT
        b.branch_key,
        s.branch_id,
        s.total_accounts,
        s.active_customers,
        s.transaction_count,
        s.total_volume_usd,
        s.total_deposits_usd,
        s.total_withdrawals_usd,
        s.net_deposit_flow_usd,
        s.avg_transaction_usd,
        s.volume_rank,
        NOW()
    FROM stg.gold_branch_performance s
    JOIN dw.dim_branch b ON b.branch_id = s.branch_id
    ON CONFLICT (branch_key) DO UPDATE SET
        total_accounts        = EXCLUDED.total_accounts,
        active_customers      = EXCLUDED.active_customers,
        transaction_count     = EXCLUDED.transaction_count,
        total_volume_usd      = EXCLUDED.total_volume_usd,
        total_deposits_usd    = EXCLUDED.total_deposits_usd,
        total_withdrawals_usd = EXCLUDED.total_withdrawals_usd,
        net_deposit_flow_usd  = EXCLUDED.net_deposit_flow_usd,
        avg_transaction_usd   = EXCLUDED.avg_transaction_usd,
        volume_rank           = EXCLUDED.volume_rank,
        updated_at            = NOW();
    """,
]


def run() -> None:
    cfg = get_settings()
    silver_base = cfg.minio.s3a_path("silver")
    gold_base = cfg.minio.s3a_path("gold")
    pg = cfg.warehouse_db

    spark = build_spark_session("BankFlow-Gold-To-Warehouse", settings=cfg)
    try:
        # Stage dimensions from Silver Parquet
        _stage_to_postgres(spark.read.parquet(f"{silver_base}/branches"), "dim_branch", pg)
        _stage_to_postgres(spark.read.parquet(f"{silver_base}/customers"), "dim_customer", pg)
        _stage_to_postgres(spark.read.parquet(f"{silver_base}/accounts"), "dim_account", pg)

        # Stage Gold facts & analytical marts
        _stage_to_postgres(spark.read.parquet(f"{gold_base}/fact_transactions"), "fact_transactions", pg)
        _stage_to_postgres(
            spark.read.parquet(f"{gold_base}/daily_transaction_summary"),
            "fact_daily_transaction_summary",
            pg,
        )
        _stage_to_postgres(
            spark.read.parquet(f"{gold_base}/monthly_transaction_summary"),
            "gold_monthly_transaction_summary",
            pg,
        )
        _stage_to_postgres(spark.read.parquet(f"{gold_base}/account_activity"), "gold_account_activity", pg)
        _stage_to_postgres(spark.read.parquet(f"{gold_base}/customer_activity"), "gold_customer_activity", pg)
        _stage_to_postgres(spark.read.parquet(f"{gold_base}/branch_performance"), "gold_branch_performance", pg)
    finally:
        spark.stop()

    # Execute atomic idempotent upserts inside a single PostgreSQL transaction
    logger.info("Executing atomic UPSERT merges from stg.* -> dw.* ...")
    with psycopg2.connect(pg.dsn) as conn:
        with conn.cursor() as cur:
            for idx, sql in enumerate(MERGE_SQL_STATEMENTS, start=1):
                cur.execute(sql)
                logger.info("Merge step %d/%d affected %d rows.", idx, len(MERGE_SQL_STATEMENTS), cur.rowcount)
        conn.commit()

    logger.info("Gold -> PostgreSQL Data Warehouse load completed successfully.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load BankFlow Gold & Silver datasets into PostgreSQL.")
    parser.parse_args()
    run()
