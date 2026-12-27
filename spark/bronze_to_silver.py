"""
BankFlow PySpark Job: Bronze -> Silver
--------------------------------------
Reads raw untouched files from MinIO Bronze, applies:
  - Schema casting & data type validation
  - Date & timestamp standardization (UTC)
  - Missing value handling & null checks
  - Transaction amount & domain validation
  - Deduplication by primary key
  - Referential integrity checks (accounts -> customers/branches, transactions -> accounts/branches)
  - Quarantine routing (invalid & duplicate records saved to silver/quarantine/<entity>/)

Writes cleaned datasets in Snappy-compressed Parquet to MinIO Silver.
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from config.settings import (
    VALID_ACCOUNT_STATUSES,
    VALID_ACCOUNT_TYPES,
    VALID_CHANNELS,
    VALID_CURRENCIES,
    VALID_TRANSACTION_STATUSES,
    VALID_TRANSACTION_TYPES,
    get_settings,
)
from ingestion.common import get_s3_client
from spark.jobs.spark_session import build_spark_session
from spark.jobs.validators import (
    parse_flexible_date,
    parse_flexible_timestamp,
    split_valid_and_quarantine,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("bankflow.spark.bronze_to_silver")


def _write_parquet(df: DataFrame, path: str) -> int:
    df.write.mode("overwrite").parquet(path)
    return df.count()


def _quarantine_summary(quarantine_df: DataFrame) -> dict[str, int]:
    rows = (
        quarantine_df.groupBy("quarantine_reason")
        .count()
        .collect()
    )
    return {row["quarantine_reason"]: int(row["count"]) for row in rows}


def process_branches(spark: SparkSession, bronze_base: str, silver_base: str) -> tuple[DataFrame, dict[str, Any]]:
    raw = spark.read.option("header", "true").csv(f"{bronze_base}/branches/ingest_date=*")
    bronze_count = raw.count()

    parsed = (
        raw.withColumn("branch_id", F.trim(F.col("branch_id")))
        .withColumn("branch_name", F.trim(F.col("branch_name")))
        .withColumn("city", F.trim(F.col("city")))
        .withColumn("state", F.upper(F.trim(F.col("state"))))
        .withColumn("region", F.trim(F.col("region")))
        .withColumn("country", F.coalesce(F.nullif(F.trim(F.col("country")), F.lit("")), F.lit("United States")))
        .withColumn("opened_date", parse_flexible_date("opened_date"))
        .withColumn("is_active", F.lower(F.trim(F.col("is_active"))) == F.lit("true"))
        .withColumn("updated_at", F.coalesce(parse_flexible_timestamp("updated_at"), F.current_timestamp()))
    )

    rules = [
        ("missing_branch_id", F.col("branch_id").isNotNull() & (F.col("branch_id") != "")),
        ("missing_branch_name", F.col("branch_name").isNotNull() & (F.col("branch_name") != "")),
        ("missing_city_or_state", F.col("city").isNotNull() & (F.col("city") != "") & F.col("state").isNotNull() & (F.col("state") != "")),
        ("missing_region", F.col("region").isNotNull() & (F.col("region") != "")),
    ]

    valid_df, quarantine_df = split_valid_and_quarantine(
        parsed, rules=rules, pk_cols=["branch_id"], order_col="updated_at"
    )

    valid_df = valid_df.select(
        "branch_id", "branch_name", "city", "state", "region", "country",
        "opened_date", "is_active", "updated_at",
    ).cache()

    silver_count = _write_parquet(valid_df, f"{silver_base}/branches")
    quarantine_count = _write_parquet(quarantine_df, f"{silver_base}/quarantine/branches")

    metrics = {
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "quarantine_count": quarantine_count,
        "quarantine_reasons": _quarantine_summary(quarantine_df),
    }
    logger.info("[branches] Bronze=%d | Silver=%d | Quarantine=%d", bronze_count, silver_count, quarantine_count)
    return valid_df, metrics


def process_customers(spark: SparkSession, bronze_base: str, silver_base: str) -> tuple[DataFrame, dict[str, Any]]:
    raw = spark.read.option("header", "true").csv(f"{bronze_base}/customers/ingest_date=*")
    bronze_count = raw.count()

    parsed = (
        raw.withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("first_name", F.trim(F.col("first_name")))
        .withColumn("last_name", F.trim(F.col("last_name")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("phone", F.nullif(F.trim(F.col("phone")), F.lit("")))
        .withColumn("date_of_birth", parse_flexible_date("date_of_birth"))
        .withColumn("city", F.coalesce(F.nullif(F.trim(F.col("city")), F.lit("")), F.lit("Unknown")))
        .withColumn("state", F.upper(F.coalesce(F.nullif(F.trim(F.col("state")), F.lit("")), F.lit("NA"))))
        .withColumn("country", F.coalesce(F.nullif(F.trim(F.col("country")), F.lit("")), F.lit("United States")))
        .withColumn("customer_segment", F.lower(F.coalesce(F.nullif(F.trim(F.col("customer_segment")), F.lit("")), F.lit("retail"))))
        .withColumn("kyc_status", F.lower(F.coalesce(F.nullif(F.trim(F.col("kyc_status")), F.lit("")), F.lit("pending"))))
        .withColumn("signup_date", parse_flexible_date("signup_date"))
        .withColumn("updated_at", F.coalesce(parse_flexible_timestamp("updated_at"), F.current_timestamp()))
    )

    rules = [
        ("missing_customer_id", F.col("customer_id").isNotNull() & (F.col("customer_id") != "")),
        ("missing_name", F.col("first_name").isNotNull() & (F.col("first_name") != "") & F.col("last_name").isNotNull() & (F.col("last_name") != "")),
        ("invalid_email", F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")),
        ("invalid_date_of_birth", F.col("date_of_birth").isNotNull()),
    ]

    valid_df, quarantine_df = split_valid_and_quarantine(
        parsed, rules=rules, pk_cols=["customer_id"], order_col="updated_at"
    )

    valid_df = valid_df.select(
        "customer_id", "first_name", "last_name", "email", "phone",
        "date_of_birth", "city", "state", "country", "customer_segment",
        "kyc_status", "signup_date", "updated_at",
    ).cache()

    silver_count = _write_parquet(valid_df, f"{silver_base}/customers")
    quarantine_count = _write_parquet(quarantine_df, f"{silver_base}/quarantine/customers")

    metrics = {
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "quarantine_count": quarantine_count,
        "quarantine_reasons": _quarantine_summary(quarantine_df),
    }
    logger.info("[customers] Bronze=%d | Silver=%d | Quarantine=%d", bronze_count, silver_count, quarantine_count)
    return valid_df, metrics


def process_accounts(
    spark: SparkSession,
    bronze_base: str,
    silver_base: str,
    valid_customers: DataFrame,
    valid_branches: DataFrame,
) -> tuple[DataFrame, dict[str, Any]]:
    raw = spark.read.option("header", "true").csv(f"{bronze_base}/accounts/ingest_date=*")
    bronze_count = raw.count()

    parsed = (
        raw.withColumn("account_id", F.trim(F.col("account_id")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("branch_id", F.trim(F.col("branch_id")))
        .withColumn("account_number", F.trim(F.col("account_number")))
        .withColumn("account_type", F.lower(F.trim(F.col("account_type"))))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("status", F.lower(F.coalesce(F.nullif(F.trim(F.col("status")), F.lit("")), F.lit("active"))))
        .withColumn("opened_date", parse_flexible_date("opened_date"))
        .withColumn("opening_balance", F.col("opening_balance").cast(DecimalType(18, 2)))
        .withColumn("updated_at", F.coalesce(parse_flexible_timestamp("updated_at"), F.current_timestamp()))
    )

    # Referential integrity flags via broadcast left joins against cleaned dimensions
    cust_ref = valid_customers.select(F.col("customer_id").alias("_ref_cust_id")).distinct()
    br_ref = valid_branches.select(F.col("branch_id").alias("_ref_branch_id")).distinct()

    enriched = (
        parsed.join(F.broadcast(cust_ref), parsed.customer_id == cust_ref._ref_cust_id, "left")
        .join(F.broadcast(br_ref), parsed.branch_id == br_ref._ref_branch_id, "left")
    )

    rules = [
        ("missing_account_id", F.col("account_id").isNotNull() & (F.col("account_id") != "")),
        ("orphan_customer_id", F.col("_ref_cust_id").isNotNull()),
        ("orphan_branch_id", F.col("_ref_branch_id").isNotNull()),
        ("invalid_account_type", F.col("account_type").isin(*VALID_ACCOUNT_TYPES)),
        ("invalid_currency", F.col("currency").isin(*VALID_CURRENCIES)),
        ("invalid_status", F.col("status").isin(*VALID_ACCOUNT_STATUSES)),
        ("invalid_opening_balance", F.col("opening_balance").isNotNull() & (F.col("opening_balance") >= F.lit(0))),
    ]

    valid_df, quarantine_df = split_valid_and_quarantine(
        enriched, rules=rules, pk_cols=["account_id"], order_col="updated_at"
    )

    valid_df = valid_df.select(
        "account_id", "customer_id", "branch_id", "account_number",
        "account_type", "currency", "status", "opened_date",
        "opening_balance", "updated_at",
    ).cache()

    quarantine_df = quarantine_df.drop("_ref_cust_id", "_ref_branch_id")

    silver_count = _write_parquet(valid_df, f"{silver_base}/accounts")
    quarantine_count = _write_parquet(quarantine_df, f"{silver_base}/quarantine/accounts")

    metrics = {
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "quarantine_count": quarantine_count,
        "quarantine_reasons": _quarantine_summary(quarantine_df),
    }
    logger.info("[accounts] Bronze=%d | Silver=%d | Quarantine=%d", bronze_count, silver_count, quarantine_count)
    return valid_df, metrics


def process_exchange_rates(spark: SparkSession, bronze_base: str, silver_base: str) -> tuple[DataFrame, dict[str, Any]]:
    raw_json = spark.read.option("multiLine", "true").json(f"{bronze_base}/exchange_rates/ingest_date=*")
    exploded = raw_json.select(
        F.col("generated_at").alias("_file_generated_at"),
        F.explode("records").alias("rec"),
    ).select(
        F.col("rec.rate_date").alias("rate_date_raw"),
        F.col("rec.from_currency").alias("from_currency"),
        F.col("rec.to_currency").alias("to_currency"),
        F.col("rec.exchange_rate").alias("exchange_rate_raw"),
        F.col("rec.source").alias("source"),
        F.col("_file_generated_at"),
    )
    bronze_count = exploded.count()

    parsed = (
        exploded.withColumn("rate_date", parse_flexible_date("rate_date_raw"))
        .withColumn("from_currency", F.upper(F.trim(F.col("from_currency"))))
        .withColumn("to_currency", F.upper(F.trim(F.col("to_currency"))))
        .withColumn("exchange_rate", F.col("exchange_rate_raw").cast(DecimalType(12, 6)))
        .withColumn("source", F.coalesce(F.trim(F.col("source")), F.lit("unknown")))
        .withColumn("updated_at", F.coalesce(parse_flexible_timestamp("_file_generated_at"), F.current_timestamp()))
    )

    rules = [
        ("invalid_rate_date", F.col("rate_date").isNotNull()),
        ("invalid_from_currency", F.col("from_currency").isin(*VALID_CURRENCIES)),
        ("invalid_to_currency", F.col("to_currency") == F.lit("USD")),
        ("invalid_exchange_rate", F.col("exchange_rate").isNotNull() & (F.col("exchange_rate") > F.lit(0))),
    ]

    valid_df, quarantine_df = split_valid_and_quarantine(
        parsed,
        rules=rules,
        pk_cols=["rate_date", "from_currency", "to_currency"],
        order_col="updated_at",
    )

    valid_df = valid_df.select(
        "rate_date", "from_currency", "to_currency", "exchange_rate", "source", "updated_at"
    ).cache()

    silver_count = _write_parquet(valid_df, f"{silver_base}/exchange_rates")
    quarantine_count = _write_parquet(quarantine_df, f"{silver_base}/quarantine/exchange_rates")

    metrics = {
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "quarantine_count": quarantine_count,
        "quarantine_reasons": _quarantine_summary(quarantine_df),
    }
    logger.info("[exchange_rates] Bronze=%d | Silver=%d | Quarantine=%d", bronze_count, silver_count, quarantine_count)
    return valid_df, metrics


def process_transactions(
    spark: SparkSession,
    bronze_base: str,
    silver_base: str,
    valid_accounts: DataFrame,
    valid_branches: DataFrame,
) -> tuple[DataFrame, dict[str, Any]]:
    raw = spark.read.option("header", "true").csv(f"{bronze_base}/transactions/ingest_date=*")
    bronze_count = raw.count()

    parsed = (
        raw.withColumn("transaction_id", F.trim(F.col("transaction_id")))
        .withColumn("account_id", F.trim(F.col("account_id")))
        .withColumn("branch_id", F.trim(F.col("branch_id")))
        .withColumn("transaction_type", F.lower(F.trim(F.col("transaction_type"))))
        .withColumn("amount", F.col("amount").cast(DecimalType(18, 2)))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("transaction_timestamp", parse_flexible_timestamp("transaction_timestamp"))
        .withColumn("transaction_date", F.to_date(F.col("transaction_timestamp")))
        .withColumn("channel", F.lower(F.coalesce(F.nullif(F.trim(F.col("channel")), F.lit("")), F.lit("web_banking"))))
        .withColumn("status", F.lower(F.coalesce(F.nullif(F.trim(F.col("status")), F.lit("")), F.lit("completed"))))
        .withColumn("merchant_category", F.lower(F.coalesce(F.nullif(F.trim(F.col("merchant_category")), F.lit("")), F.lit("uncategorized"))))
        .withColumn("counterparty_account_id", F.nullif(F.trim(F.col("counterparty_account_id")), F.lit("")))
        .withColumn("batch_id", F.coalesce(F.nullif(F.trim(F.col("batch_id")), F.lit("")), F.lit("unknown_batch")))
    )

    # Track raw bronze parseable amount before quarantine for reconciliation transparency
    bronze_total_amount = float(
        parsed.agg(F.coalesce(F.sum("amount"), F.lit(0.0))).collect()[0][0]
    )

    acct_ref = valid_accounts.select(
        F.col("account_id").alias("_ref_account_id"),
        F.col("customer_id").alias("_acct_customer_id"),
    ).distinct()
    br_ref = valid_branches.select(F.col("branch_id").alias("_ref_branch_id")).distinct()

    enriched = (
        parsed.join(F.broadcast(acct_ref), parsed.account_id == acct_ref._ref_account_id, "left")
        .join(F.broadcast(br_ref), parsed.branch_id == br_ref._ref_branch_id, "left")
    )

    rules = [
        ("missing_transaction_id", F.col("transaction_id").isNotNull() & (F.col("transaction_id") != "")),
        ("orphan_account_id", F.col("_ref_account_id").isNotNull()),
        ("orphan_branch_id", F.col("_ref_branch_id").isNotNull()),
        ("invalid_transaction_type", F.col("transaction_type").isin(*VALID_TRANSACTION_TYPES)),
        ("invalid_amount", F.col("amount").isNotNull() & (F.col("amount") > F.lit(0))),
        ("invalid_currency", F.col("currency").isin(*VALID_CURRENCIES)),
        ("invalid_timestamp", F.col("transaction_timestamp").isNotNull()),
        ("invalid_channel", F.col("channel").isin(*VALID_CHANNELS)),
        ("invalid_status", F.col("status").isin(*VALID_TRANSACTION_STATUSES)),
    ]

    valid_df, quarantine_df = split_valid_and_quarantine(
        enriched,
        rules=rules,
        pk_cols=["transaction_id"],
        order_col="transaction_timestamp",
    )

    valid_df = (
        valid_df.withColumn("customer_id", F.col("_acct_customer_id"))
        .withColumn("processed_at", F.current_timestamp())
        .select(
            "transaction_id",
            "account_id",
            "customer_id",
            "branch_id",
            "transaction_type",
            "amount",
            "currency",
            "transaction_timestamp",
            "transaction_date",
            "channel",
            "status",
            "merchant_category",
            "counterparty_account_id",
            "batch_id",
            "processed_at",
        )
        .cache()
    )

    quarantine_df = quarantine_df.drop("_ref_account_id", "_acct_customer_id", "_ref_branch_id")

    silver_count = _write_parquet(valid_df, f"{silver_base}/transactions")
    quarantine_count = _write_parquet(quarantine_df, f"{silver_base}/quarantine/transactions")

    silver_total_amount = float(
        valid_df.agg(F.coalesce(F.sum("amount"), F.lit(0.0))).collect()[0][0]
    )
    quarantine_total_amount = float(
        quarantine_df.agg(F.coalesce(F.sum("amount"), F.lit(0.0))).collect()[0][0]
    )

    metrics = {
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "quarantine_count": quarantine_count,
        "bronze_total_amount": round(bronze_total_amount, 2),
        "silver_total_amount": round(silver_total_amount, 2),
        "quarantine_total_amount": round(quarantine_total_amount, 2),
        "quarantine_reasons": _quarantine_summary(quarantine_df),
    }
    logger.info(
        "[transactions] Bronze=%d | Silver=%d | Quarantine=%d | BronzeAmt=%.2f | SilverAmt=%.2f",
        bronze_count,
        silver_count,
        quarantine_count,
        bronze_total_amount,
        silver_total_amount,
    )
    return valid_df, metrics


def run(batch_id: str | None = None) -> dict[str, Any]:
    cfg = get_settings()
    resolved_batch = batch_id or datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%M%SZ")
    bronze_base = cfg.minio.s3a_path("bronze")
    silver_base = cfg.minio.s3a_path("silver")

    spark = build_spark_session("BankFlow-Bronze-To-Silver", settings=cfg)
    try:
        valid_branches, m_branches = process_branches(spark, bronze_base, silver_base)
        valid_customers, m_customers = process_customers(spark, bronze_base, silver_base)
        valid_accounts, m_accounts = process_accounts(
            spark, bronze_base, silver_base, valid_customers, valid_branches
        )
        _, m_fx = process_exchange_rates(spark, bronze_base, silver_base)
        _, m_tx = process_transactions(
            spark, bronze_base, silver_base, valid_accounts, valid_branches
        )

        report = {
            "stage": "bronze_to_silver",
            "batch_id": resolved_batch,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "entities": {
                "branches": m_branches,
                "customers": m_customers,
                "accounts": m_accounts,
                "exchange_rates": m_fx,
                "transactions": m_tx,
            },
        }

        s3 = get_s3_client(cfg)
        metrics_body = json.dumps(report, indent=2).encode("utf-8")
        s3.put_object(
            Bucket=cfg.minio.bucket,
            Key="metadata/metrics/latest_bronze_to_silver.json",
            Body=metrics_body,
            ContentType="application/json",
        )
        s3.put_object(
            Bucket=cfg.minio.bucket,
            Key=f"metadata/metrics/bronze_to_silver_{resolved_batch}.json",
            Body=metrics_body,
            ContentType="application/json",
        )
        logger.info("Bronze -> Silver job completed successfully.")
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run BankFlow Bronze -> Silver PySpark transformation.")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()
    run(batch_id=args.batch_id)
