"""
Reusable PySpark Data Quality & Quarantine Helpers
--------------------------------------------------
Separates valid records from invalid/duplicate records with explicit quarantine
reasons so no raw record is ever silently dropped.
"""

from __future__ import annotations

from typing import Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F


def parse_flexible_timestamp(col_name: str) -> Column:
    """Parse common ISO-8601 (with or without microseconds/timezone) and slash-delimited timestamps."""
    trimmed = F.trim(F.col(col_name))
    return F.coalesce(
        F.to_timestamp(trimmed, "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
        F.to_timestamp(trimmed, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
        F.to_timestamp(trimmed, "yyyy-MM-dd'T'HH:mm:ssXXX"),
        F.to_timestamp(trimmed, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"),
        F.to_timestamp(trimmed, "yyyy-MM-dd'T'HH:mm:ss.SSS"),
        F.to_timestamp(trimmed, "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(trimmed, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(trimmed, "yyyy/MM/dd HH:mm:ss"),
        F.to_timestamp(trimmed),
    )


def parse_flexible_date(col_name: str) -> Column:
    """Parse standard ISO and slash-delimited date strings into DateType."""
    trimmed = F.trim(F.col(col_name))
    return F.coalesce(
        F.to_date(trimmed, "yyyy-MM-dd"),
        F.to_date(trimmed, "yyyy/MM/dd"),
        F.to_date(trimmed, "MM/dd/yyyy"),
    )


def split_valid_and_quarantine(
    df: DataFrame,
    rules: Sequence[tuple[str, Column]],
    pk_cols: Sequence[str],
    order_col: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """
    Evaluate validation rules and deduplicate primary keys.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame with parsed columns.
    rules : Sequence[tuple[str, Column]]
        List of (reason_label, is_valid_condition). When condition is False or NULL,
        reason_label is appended to `quarantine_reason`.
    pk_cols : Sequence[str]
        Primary key columns for deduplication.
    order_col : str | None
        Optional column ordered descending to keep the newest record when deduplicating.

    Returns
    -------
    (valid_df, quarantine_df)
        Every input row appears in EITHER valid_df OR quarantine_df (exact partition).
    """
    reason_exprs = [
        F.when(~F.coalesce(condition, F.lit(False)), F.lit(reason))
        for reason, condition in rules
    ]

    annotated = df.withColumn(
        "_rule_reasons",
        F.array_compact(F.array(*reason_exprs)),
    ).withColumn(
        "quarantine_reason",
        F.when(F.size("_rule_reasons") > 0, F.concat_ws("; ", "_rule_reasons")),
    )

    rule_invalid = (
        annotated.filter(F.col("quarantine_reason").isNotNull())
        .drop("_rule_reasons")
        .withColumn("quarantined_at", F.current_timestamp())
    )

    rule_valid = annotated.filter(F.col("quarantine_reason").isNull()).drop(
        "_rule_reasons", "quarantine_reason"
    )

    # Deduplicate valid rows by primary key; route extra duplicates to quarantine
    if order_col and order_col in rule_valid.columns:
        win = Window.partitionBy(*pk_cols).orderBy(F.col(order_col).desc_nulls_last())
    else:
        win = Window.partitionBy(*pk_cols).orderBy(F.monotonically_increasing_id())

    ranked = rule_valid.withColumn("_rn", F.row_number().over(win))

    valid_df = ranked.filter(F.col("_rn") == 1).drop("_rn")
    duplicate_df = (
        ranked.filter(F.col("_rn") > 1)
        .drop("_rn")
        .withColumn("quarantine_reason", F.lit("duplicate_primary_key"))
        .withColumn("quarantined_at", F.current_timestamp())
    )

    quarantine_df = rule_invalid.unionByName(duplicate_df, allowMissingColumns=True)
    return valid_df, quarantine_df
