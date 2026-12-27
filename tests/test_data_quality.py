"""PySpark data quality, validation, and quarantine unit tests."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from spark.jobs.validators import (
    parse_flexible_date,
    parse_flexible_timestamp,
    split_valid_and_quarantine,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("BankFlow-DataQuality-Tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_split_valid_and_quarantine_preserves_exact_row_conservation(spark: SparkSession) -> None:
    rows = [
        ("TXN-001", "ACC-001", "deposit", "250.00", "2026-12-27T10:00:00+00:00"),
        ("TXN-001", "ACC-001", "deposit", "250.00", "2026-12-27T10:00:00+00:00"),  # duplicate
        ("TXN-002", "ACC-001", "withdrawal", "-40.00", "2026/12/27 11:30:00"),     # negative amount
        ("TXN-003", "ACC-002", "crypto", "100.00", "not-a-timestamp"),             # bad type + ts
        ("", "ACC-002", "payment", "50.00", "2026-12-27T12:00:00.123456+00:00"),   # missing PK
        ("TXN-004", "ACC-002", "payment", "75.50", "2026/12/27 14:15:00"),         # valid slash ts
    ]
    df = spark.createDataFrame(
        rows,
        ["transaction_id", "account_id", "transaction_type", "amount_raw", "ts_raw"],
    )

    parsed = (
        df.withColumn("amount", F.col("amount_raw").cast(DecimalType(18, 2)))
        .withColumn("tx_ts", parse_flexible_timestamp("ts_raw"))
    )

    rules = [
        ("missing_transaction_id", F.col("transaction_id").isNotNull() & (F.col("transaction_id") != "")),
        ("invalid_transaction_type", F.col("transaction_type").isin("deposit", "withdrawal", "transfer", "payment")),
        ("invalid_amount", F.col("amount").isNotNull() & (F.col("amount") > F.lit(0))),
        ("invalid_timestamp", F.col("tx_ts").isNotNull()),
    ]

    valid_df, quarantine_df = split_valid_and_quarantine(
        parsed, rules=rules, pk_cols=["transaction_id"], order_col="tx_ts"
    )

    valid_ids = {r["transaction_id"] for r in valid_df.collect()}
    assert valid_ids == {"TXN-001", "TXN-004"}

    quarantine_rows = quarantine_df.collect()
    assert valid_df.count() + len(quarantine_rows) == len(rows)

    reasons = [r["quarantine_reason"] for r in quarantine_rows]
    assert "duplicate_primary_key" in reasons
    assert "invalid_amount" in reasons
    assert any("invalid_transaction_type" in r and "invalid_timestamp" in r for r in reasons)
    assert "missing_transaction_id" in reasons


def test_parse_flexible_date_handles_multiple_formats(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("2026-12-27",), ("2026/12/27",), ("12/27/2026",), ("invalid",)],
        ["raw_date"],
    )
    out = df.withColumn("parsed", parse_flexible_date("raw_date")).collect()
    assert str(out[0]["parsed"]) == "2026-12-27"
    assert str(out[1]["parsed"]) == "2026-12-27"
    assert str(out[2]["parsed"]) == "2026-12-27"
    assert out[3]["parsed"] is None
