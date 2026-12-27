"""
BankFlow PySpark Job: Silver -> Gold
------------------------------------
Produces curated, business-ready analytical datasets in Parquet format in MinIO Gold:
  0. gold/fact_transactions              (USD-normalized atomic transaction fact)
  1. gold/daily_transaction_summary      (Daily transaction summary)
  2. gold/monthly_transaction_summary    (Monthly transaction summary)
  3. gold/deposits_and_withdrawals       (Total deposits & withdrawals)
  4. gold/branch_transaction_volume      (Transaction volume by branch)
  5. gold/transaction_type_volume        (Transaction volume by transaction type)
  6. gold/account_activity               (Account activity analysis)
  7. gold/customer_activity              (Customer transaction activity)
  8. gold/branch_performance             (Branch performance & rankings)
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from config.settings import get_settings
from ingestion.common import get_s3_client
from spark.jobs.spark_session import build_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("bankflow.spark.silver_to_gold")


def run(batch_id: str | None = None) -> dict[str, Any]:
    cfg = get_settings()
    resolved_batch = batch_id or datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%M%SZ")
    silver_base = cfg.minio.s3a_path("silver")
    gold_base = cfg.minio.s3a_path("gold")

    spark = build_spark_session("BankFlow-Silver-To-Gold", settings=cfg)
    try:
        branches = spark.read.parquet(f"{silver_base}/branches").cache()
        customers = spark.read.parquet(f"{silver_base}/customers").cache()
        accounts = spark.read.parquet(f"{silver_base}/accounts").cache()
        fx_rates = spark.read.parquet(f"{silver_base}/exchange_rates").cache()
        transactions = spark.read.parquet(f"{silver_base}/transactions").cache()

        # Latest FX rate per currency as a safe fallback if a specific transaction_date lacks an FX quote
        latest_fx_win = Window.partitionBy("from_currency").orderBy(F.col("rate_date").desc())
        latest_fx = (
            fx_rates.withColumn("_rn", F.row_number().over(latest_fx_win))
            .filter(F.col("_rn") == 1)
            .select(
                F.col("from_currency").alias("_fx_fallback_currency"),
                F.col("exchange_rate").alias("_fallback_rate"),
            )
        )

        # 0. Enriched Atomic Fact Transactions (USD-normalized)
        fact_transactions = (
            transactions.alias("t")
            .join(
                fx_rates.alias("fx"),
                (F.col("t.currency") == F.col("fx.from_currency"))
                & (F.col("t.transaction_date") == F.col("fx.rate_date")),
                "left",
            )
            .join(
                F.broadcast(latest_fx),
                F.col("t.currency") == F.col("_fx_fallback_currency"),
                "left",
            )
            .withColumn(
                "exchange_rate_to_usd",
                F.coalesce(
                    F.col("fx.exchange_rate"),
                    F.col("_fallback_rate"),
                    F.when(F.col("t.currency") == F.lit("USD"), F.lit(1.0)),
                ).cast(DecimalType(12, 6)),
            )
            .withColumn(
                "amount_usd",
                F.round(F.col("t.amount") * F.col("exchange_rate_to_usd"), 2).cast(DecimalType(18, 2)),
            )
            .withColumn("date_key", F.date_format(F.col("t.transaction_date"), "yyyyMMdd").cast("int"))
            .withColumn("year_month", F.date_format(F.col("t.transaction_date"), "yyyy-MM"))
            .select(
                F.col("t.transaction_id"),
                F.col("date_key"),
                F.col("t.transaction_date"),
                F.col("year_month"),
                F.col("t.transaction_timestamp"),
                F.col("t.account_id"),
                F.col("t.customer_id"),
                F.col("t.branch_id"),
                F.col("t.transaction_type"),
                F.col("t.currency"),
                F.col("t.amount").alias("amount_original"),
                F.col("exchange_rate_to_usd"),
                F.col("amount_usd"),
                F.col("t.channel"),
                F.col("t.status"),
                F.col("t.merchant_category"),
                F.col("t.counterparty_account_id"),
                F.col("t.batch_id"),
            )
            .cache()
        )
        fact_transactions.write.mode("overwrite").parquet(f"{gold_base}/fact_transactions")

        # 1. Daily Transaction Summary
        daily_summary = (
            fact_transactions.groupBy("date_key", "transaction_date", "branch_id", "transaction_type")
            .agg(
                F.count("transaction_id").alias("transaction_count"),
                F.countDistinct("account_id").alias("unique_accounts"),
                F.countDistinct("customer_id").alias("unique_customers"),
                F.round(F.sum("amount_usd"), 2).cast(DecimalType(18, 2)).alias("total_amount_usd"),
                F.round(F.avg("amount_usd"), 2).cast(DecimalType(18, 2)).alias("avg_amount_usd"),
                F.min("amount_usd").cast(DecimalType(18, 2)).alias("min_amount_usd"),
                F.max("amount_usd").cast(DecimalType(18, 2)).alias("max_amount_usd"),
            )
        )
        daily_summary.write.mode("overwrite").parquet(f"{gold_base}/daily_transaction_summary")

        # 2. Monthly Transaction Summary
        monthly_summary = (
            fact_transactions.groupBy("year_month")
            .agg(
                F.count("transaction_id").alias("transaction_count"),
                F.countDistinct("account_id").alias("active_accounts"),
                F.countDistinct("customer_id").alias("active_customers"),
                F.round(F.sum("amount_usd"), 2).cast(DecimalType(18, 2)).alias("total_amount_usd"),
                F.round(
                    F.sum(F.when(F.col("transaction_type") == "deposit", F.col("amount_usd")).otherwise(0)), 2
                ).cast(DecimalType(18, 2)).alias("total_deposits_usd"),
                F.round(
                    F.sum(F.when(F.col("transaction_type") == "withdrawal", F.col("amount_usd")).otherwise(0)), 2
                ).cast(DecimalType(18, 2)).alias("total_withdrawals_usd"),
                F.round(F.avg("amount_usd"), 2).cast(DecimalType(18, 2)).alias("avg_transaction_usd"),
            )
            .withColumn(
                "net_cashflow_usd",
                F.round(F.col("total_deposits_usd") - F.col("total_withdrawals_usd"), 2).cast(DecimalType(18, 2)),
            )
        )
        monthly_summary.write.mode("overwrite").parquet(f"{gold_base}/monthly_transaction_summary")

        # 3. Total Deposits and Withdrawals
        deposits_and_withdrawals = (
            fact_transactions.filter(F.col("transaction_type").isin("deposit", "withdrawal"))
            .groupBy("date_key", "transaction_date", "year_month", "branch_id")
            .agg(
                F.round(
                    F.sum(F.when(F.col("transaction_type") == "deposit", F.col("amount_usd")).otherwise(0)), 2
                ).cast(DecimalType(18, 2)).alias("total_deposits_usd"),
                F.round(
                    F.sum(F.when(F.col("transaction_type") == "withdrawal", F.col("amount_usd")).otherwise(0)), 2
                ).cast(DecimalType(18, 2)).alias("total_withdrawals_usd"),
                F.sum(F.when(F.col("transaction_type") == "deposit", 1).otherwise(0)).alias("deposit_count"),
                F.sum(F.when(F.col("transaction_type") == "withdrawal", 1).otherwise(0)).alias("withdrawal_count"),
            )
            .withColumn(
                "net_deposit_flow_usd",
                F.round(F.col("total_deposits_usd") - F.col("total_withdrawals_usd"), 2).cast(DecimalType(18, 2)),
            )
        )
        deposits_and_withdrawals.write.mode("overwrite").parquet(f"{gold_base}/deposits_and_withdrawals")

        # 4. Transaction Volume by Branch
        branch_volume = (
            branches.select("branch_id", "branch_name", "city", "state", "region")
            .join(fact_transactions, on="branch_id", how="left")
            .groupBy("branch_id", "branch_name", "city", "state", "region")
            .agg(
                F.count("transaction_id").alias("transaction_count"),
                F.countDistinct("account_id").alias("active_accounts"),
                F.countDistinct("customer_id").alias("active_customers"),
                F.round(F.coalesce(F.sum("amount_usd"), F.lit(0)), 2).cast(DecimalType(18, 2)).alias("total_volume_usd"),
                F.round(F.coalesce(F.avg("amount_usd"), F.lit(0)), 2).cast(DecimalType(18, 2)).alias("avg_transaction_usd"),
            )
        )
        branch_volume.write.mode("overwrite").parquet(f"{gold_base}/branch_transaction_volume")

        # 5. Transaction Volume by Transaction Type
        total_tx_count = fact_transactions.count() or 1
        tx_type_volume = (
            fact_transactions.groupBy("transaction_type")
            .agg(
                F.count("transaction_id").alias("transaction_count"),
                F.countDistinct("account_id").alias("unique_accounts"),
                F.round(F.sum("amount_usd"), 2).cast(DecimalType(18, 2)).alias("total_volume_usd"),
                F.round(F.avg("amount_usd"), 2).cast(DecimalType(18, 2)).alias("avg_transaction_usd"),
            )
            .withColumn(
                "pct_of_transactions",
                F.round(F.col("transaction_count") * F.lit(100.0) / F.lit(total_tx_count), 2),
            )
        )
        tx_type_volume.write.mode("overwrite").parquet(f"{gold_base}/transaction_type_volume")

        # 6. Account Activity Analysis
        account_activity = (
            accounts.select("account_id", "customer_id", "branch_id", "account_type", "status")
            .join(fact_transactions.drop("customer_id", "branch_id", "status"), on="account_id", how="left")
            .groupBy("account_id", "customer_id", "branch_id")
            .agg(
                F.count("transaction_id").alias("transaction_count"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(F.col("transaction_type") == "deposit", F.col("amount_usd")).otherwise(0)),
                        F.lit(0),
                    ),
                    2,
                ).cast(DecimalType(18, 2)).alias("total_inflow_usd"),
                F.round(
                    F.coalesce(
                        F.sum(
                            F.when(F.col("transaction_type").isin("withdrawal", "payment"), F.col("amount_usd")).otherwise(0)
                        ),
                        F.lit(0),
                    ),
                    2,
                ).cast(DecimalType(18, 2)).alias("total_outflow_usd"),
                F.round(F.coalesce(F.avg("amount_usd"), F.lit(0)), 2).cast(DecimalType(18, 2)).alias("avg_transaction_usd"),
                F.min("transaction_date").alias("first_transaction_date"),
                F.max("transaction_date").alias("last_transaction_date"),
            )
            .withColumn(
                "net_flow_usd",
                F.round(F.col("total_inflow_usd") - F.col("total_outflow_usd"), 2).cast(DecimalType(18, 2)),
            )
            .withColumn(
                "activity_tier",
                F.when(F.col("transaction_count") >= 10, F.lit("high"))
                .when(F.col("transaction_count") >= 3, F.lit("medium"))
                .when(F.col("transaction_count") >= 1, F.lit("low"))
                .otherwise(F.lit("dormant")),
            )
        )
        account_activity.write.mode("overwrite").parquet(f"{gold_base}/account_activity")

        # 7. Customer Transaction Activity
        cust_acct_counts = accounts.groupBy("customer_id").agg(
            F.countDistinct("account_id").cast("int").alias("account_count")
        )
        customer_activity = (
            customers.select("customer_id")
            .join(cust_acct_counts, on="customer_id", how="left")
            .join(fact_transactions, on="customer_id", how="left")
            .groupBy("customer_id", "account_count")
            .agg(
                F.count("transaction_id").alias("transaction_count"),
                F.round(F.coalesce(F.sum("amount_usd"), F.lit(0)), 2).cast(DecimalType(18, 2)).alias("total_volume_usd"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(F.col("transaction_type") == "deposit", F.col("amount_usd")).otherwise(0)),
                        F.lit(0),
                    ),
                    2,
                ).cast(DecimalType(18, 2)).alias("total_deposits_usd"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(F.col("transaction_type") == "withdrawal", F.col("amount_usd")).otherwise(0)),
                        F.lit(0),
                    ),
                    2,
                ).cast(DecimalType(18, 2)).alias("total_withdrawals_usd"),
                F.round(F.coalesce(F.avg("amount_usd"), F.lit(0)), 2).cast(DecimalType(18, 2)).alias("avg_transaction_usd"),
                F.min("transaction_date").alias("first_transaction_date"),
                F.max("transaction_date").alias("last_transaction_date"),
            )
            .withColumn("account_count", F.coalesce(F.col("account_count"), F.lit(0)))
        )
        customer_activity.write.mode("overwrite").parquet(f"{gold_base}/customer_activity")

        # 8. Branch Performance (with volume ranking)
        branch_acct_counts = accounts.groupBy("branch_id").agg(
            F.countDistinct("account_id").alias("total_accounts")
        )
        branch_perf_base = (
            branches.select("branch_id")
            .join(branch_acct_counts, on="branch_id", how="left")
            .join(fact_transactions, on="branch_id", how="left")
            .groupBy("branch_id", "total_accounts")
            .agg(
                F.countDistinct("customer_id").alias("active_customers"),
                F.count("transaction_id").alias("transaction_count"),
                F.round(F.coalesce(F.sum("amount_usd"), F.lit(0)), 2).cast(DecimalType(18, 2)).alias("total_volume_usd"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(F.col("transaction_type") == "deposit", F.col("amount_usd")).otherwise(0)),
                        F.lit(0),
                    ),
                    2,
                ).cast(DecimalType(18, 2)).alias("total_deposits_usd"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(F.col("transaction_type") == "withdrawal", F.col("amount_usd")).otherwise(0)),
                        F.lit(0),
                    ),
                    2,
                ).cast(DecimalType(18, 2)).alias("total_withdrawals_usd"),
                F.round(F.coalesce(F.avg("amount_usd"), F.lit(0)), 2).cast(DecimalType(18, 2)).alias("avg_transaction_usd"),
            )
            .withColumn("total_accounts", F.coalesce(F.col("total_accounts"), F.lit(0)))
            .withColumn(
                "net_deposit_flow_usd",
                F.round(F.col("total_deposits_usd") - F.col("total_withdrawals_usd"), 2).cast(DecimalType(18, 2)),
            )
        )
        rank_win = Window.orderBy(F.col("total_volume_usd").desc(), F.col("branch_id").asc())
        branch_performance = branch_perf_base.withColumn(
            "volume_rank", F.dense_rank().over(rank_win)
        )
        branch_performance.write.mode("overwrite").parquet(f"{gold_base}/branch_performance")

        gold_total_usd = float(
            fact_transactions.agg(F.coalesce(F.sum("amount_usd"), F.lit(0.0))).collect()[0][0]
        )

        report: dict[str, Any] = {
            "stage": "silver_to_gold",
            "batch_id": resolved_batch,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "datasets": {
                "fact_transactions": fact_transactions.count(),
                "daily_transaction_summary": daily_summary.count(),
                "monthly_transaction_summary": monthly_summary.count(),
                "deposits_and_withdrawals": deposits_and_withdrawals.count(),
                "branch_transaction_volume": branch_volume.count(),
                "transaction_type_volume": tx_type_volume.count(),
                "account_activity": account_activity.count(),
                "customer_activity": customer_activity.count(),
                "branch_performance": branch_performance.count(),
            },
            "fact_transactions_total_usd": round(gold_total_usd, 2),
        }

        s3 = get_s3_client(cfg)
        body = json.dumps(report, indent=2).encode("utf-8")
        s3.put_object(
            Bucket=cfg.minio.bucket,
            Key="metadata/metrics/latest_silver_to_gold.json",
            Body=body,
            ContentType="application/json",
        )
        s3.put_object(
            Bucket=cfg.minio.bucket,
            Key=f"metadata/metrics/silver_to_gold_{resolved_batch}.json",
            Body=body,
            ContentType="application/json",
        )
        logger.info("Silver -> Gold job completed: %s", json.dumps(report["datasets"]))
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run BankFlow Silver -> Gold PySpark analytics job.")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()
    run(batch_id=args.batch_id)
