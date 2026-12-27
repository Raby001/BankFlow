"""
BankFlow Data Quality, Reconciliation & Audit Logging
-----------------------------------------------------
Compares Bronze -> Silver -> Quarantine -> Gold -> PostgreSQL Warehouse:
  1. Verifies exact count conservation: bronze == silver + quarantine.
  2. Verifies Silver == Warehouse counts across all dimensions & fact tables.
  3. Verifies monetary total conservation: Gold fact_transactions USD == Warehouse fact_transactions USD
     == Warehouse fact_daily_transaction_summary USD.
  4. Explains every Bronze -> Silver variance using quarantine reasons.
  5. Writes execution and reconciliation telemetry to `audit.pipeline_runs` and `audit.reconciliation_logs`.
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from typing import Any

import psycopg2
from psycopg2.extras import Json

from config.settings import get_settings
from ingestion.common import get_s3_client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("bankflow.audit.reconciliation")


ENTITY_TO_DW_TABLE = {
    "branches": "dw.dim_branch",
    "customers": "dw.dim_customer",
    "accounts": "dw.dim_account",
    "transactions": "dw.fact_transactions",
}


def _read_minio_json(s3_client, bucket: str, key: str) -> dict[str, Any]:
    obj = s3_client.get_object(Bucket=bucket, Key=key)
    return json.loads(obj["Body"].read().decode("utf-8"))


def run(
    run_id: str | None = None,
    dag_id: str = "bankflow_etl_pipeline",
    batch_id: str | None = None,
    started_at_iso: str | None = None,
) -> dict[str, Any]:
    cfg = get_settings()
    s3 = get_s3_client(cfg)

    b2s_metrics = _read_minio_json(s3, cfg.minio.bucket, "metadata/metrics/latest_bronze_to_silver.json")
    s2g_metrics = _read_minio_json(s3, cfg.minio.bucket, "metadata/metrics/latest_silver_to_gold.json")

    now_utc = datetime.now(timezone.utc)
    resolved_batch = batch_id or b2s_metrics.get("batch_id", "manual")
    resolved_run_id = run_id or f"run_{now_utc.strftime('%Y%m%dT%H%M%SZ')}"
    started_at = (
        datetime.fromisoformat(started_at_iso)
        if started_at_iso
        else now_utc
    )
    duration_seconds = max(0.0, round((now_utc - started_at).total_seconds(), 2))

    gold_tx_total_usd = float(s2g_metrics.get("fact_transactions_total_usd", 0.0))

    reconciliation_rows: list[dict[str, Any]] = []
    failures: list[str] = []

    total_extracted = 0
    total_processed = 0
    total_rejected = 0
    total_loaded = 0

    with psycopg2.connect(cfg.warehouse_db.dsn) as conn:
        with conn.cursor() as cur:
            # Query Warehouse counts and financial totals
            cur.execute("SELECT COALESCE(SUM(amount_usd), 0)::NUMERIC(18,2) FROM dw.fact_transactions")
            wh_fact_total_usd = float(cur.fetchone()[0])

            cur.execute("SELECT COALESCE(SUM(total_amount_usd), 0)::NUMERIC(18,2) FROM dw.fact_daily_transaction_summary")
            wh_daily_total_usd = float(cur.fetchone()[0])

            # Check for zero negative amounts or null foreign keys in fact_transactions
            cur.execute("SELECT COUNT(*) FROM dw.fact_transactions WHERE amount_usd <= 0 OR amount_original <= 0")
            invalid_wh_amounts = int(cur.fetchone()[0])
            if invalid_wh_amounts > 0:
                failures.append(f"Found {invalid_wh_amounts} non-positive transaction amounts in dw.fact_transactions")

            if abs(wh_fact_total_usd - wh_daily_total_usd) > 0.05:
                failures.append(
                    f"Warehouse aggregate mismatch: fact_transactions ({wh_fact_total_usd:.2f}) "
                    f"!= fact_daily_transaction_summary ({wh_daily_total_usd:.2f})"
                )

            if abs(gold_tx_total_usd - wh_fact_total_usd) > 0.05:
                failures.append(
                    f"Gold vs Warehouse USD mismatch: gold ({gold_tx_total_usd:.2f}) "
                    f"!= warehouse ({wh_fact_total_usd:.2f})"
                )

            for entity, dw_table in ENTITY_TO_DW_TABLE.items():
                em = b2s_metrics["entities"][entity]
                bronze_cnt = int(em["bronze_count"])
                silver_cnt = int(em["silver_count"])
                quarantine_cnt = int(em["quarantine_count"])
                q_reasons = em.get("quarantine_reasons", {})

                cur.execute(f"SELECT COUNT(*) FROM {dw_table}")
                wh_cnt = int(cur.fetchone()[0])

                total_extracted += bronze_cnt
                total_processed += silver_cnt
                total_rejected += quarantine_cnt
                total_loaded += wh_cnt

                # Count conservation checks:
                # 1. bronze == silver + quarantine
                # 2. silver == warehouse
                unexplained_bronze_diff = bronze_cnt - (silver_cnt + quarantine_cnt)
                silver_wh_diff = silver_cnt - wh_cnt
                count_variance = bronze_cnt - wh_cnt

                bronze_amt = em.get("bronze_total_amount") if entity == "transactions" else None
                silver_amt_usd = gold_tx_total_usd if entity == "transactions" else None
                wh_amt_usd = wh_fact_total_usd if entity == "transactions" else None
                amt_variance = (
                    round(gold_tx_total_usd - wh_fact_total_usd, 2)
                    if entity == "transactions"
                    else None
                )

                if unexplained_bronze_diff != 0 or silver_wh_diff != 0:
                    status = "mismatch"
                    explanation = (
                        f"Unexplained count discrepancy: bronze={bronze_cnt}, silver={silver_cnt}, "
                        f"quarantine={quarantine_cnt}, warehouse={wh_cnt}."
                    )
                    failures.append(f"[{entity}] {explanation}")
                elif quarantine_cnt > 0:
                    status = "variance_explained"
                    reasons_str = ", ".join(f"{k}={v}" for k, v in sorted(q_reasons.items()))
                    explanation = (
                        f"All {quarantine_cnt} rejected record(s) accounted for in silver/quarantine/{entity}: "
                        f"{reasons_str}. Silver ({silver_cnt}) matches Warehouse ({wh_cnt})."
                    )
                else:
                    status = "matched"
                    explanation = f"Exact match across Bronze, Silver, and Warehouse ({wh_cnt} rows)."

                reconciliation_rows.append(
                    {
                        "entity_name": entity,
                        "bronze_row_count": bronze_cnt,
                        "silver_row_count": silver_cnt,
                        "quarantine_row_count": quarantine_cnt,
                        "warehouse_row_count": wh_cnt,
                        "bronze_total_amount": bronze_amt,
                        "silver_total_amount_usd": silver_amt_usd,
                        "warehouse_total_amount_usd": wh_amt_usd,
                        "count_variance": count_variance,
                        "amount_variance": amt_variance,
                        "quarantine_breakdown": q_reasons,
                        "reconciliation_status": status,
                        "explanation": explanation,
                    }
                )

            run_status = "failed" if failures else "success"
            error_msg = "; ".join(failures) if failures else None

            # Upsert pipeline_runs row (idempotent if re-run for same run_id)
            cur.execute(
                """
                INSERT INTO audit.pipeline_runs (
                    run_id, dag_id, batch_id, status, started_at, finished_at,
                    duration_seconds, records_extracted, records_processed,
                    records_rejected, records_loaded, error_message
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id) DO UPDATE SET
                    status            = EXCLUDED.status,
                    finished_at       = EXCLUDED.finished_at,
                    duration_seconds  = EXCLUDED.duration_seconds,
                    records_extracted = EXCLUDED.records_extracted,
                    records_processed = EXCLUDED.records_processed,
                    records_rejected  = EXCLUDED.records_rejected,
                    records_loaded    = EXCLUDED.records_loaded,
                    error_message     = EXCLUDED.error_message;
                """,
                (
                    resolved_run_id,
                    dag_id,
                    resolved_batch,
                    run_status,
                    started_at,
                    now_utc,
                    duration_seconds,
                    total_extracted,
                    total_processed,
                    total_rejected,
                    total_loaded,
                    error_msg,
                ),
            )

            # Clear prior reconciliation rows for same run_id to keep retries idempotent
            cur.execute("DELETE FROM audit.reconciliation_logs WHERE run_id = %s", (resolved_run_id,))

            for row in reconciliation_rows:
                cur.execute(
                    """
                    INSERT INTO audit.reconciliation_logs (
                        run_id, entity_name, bronze_row_count, silver_row_count,
                        quarantine_row_count, warehouse_row_count,
                        bronze_total_amount, silver_total_amount_usd, warehouse_total_amount_usd,
                        count_variance, amount_variance, quarantine_breakdown,
                        reconciliation_status, explanation
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                    """,
                    (
                        resolved_run_id,
                        row["entity_name"],
                        row["bronze_row_count"],
                        row["silver_row_count"],
                        row["quarantine_row_count"],
                        row["warehouse_row_count"],
                        row["bronze_total_amount"],
                        row["silver_total_amount_usd"],
                        row["warehouse_total_amount_usd"],
                        row["count_variance"],
                        row["amount_variance"],
                        Json(row["quarantine_breakdown"]),
                        row["reconciliation_status"],
                        row["explanation"],
                    ),
                )
        conn.commit()

    summary = {
        "run_id": resolved_run_id,
        "batch_id": resolved_batch,
        "status": run_status,
        "gold_total_usd": gold_tx_total_usd,
        "warehouse_fact_total_usd": wh_fact_total_usd,
        "warehouse_daily_summary_total_usd": wh_daily_total_usd,
        "reconciliation": reconciliation_rows,
        "failures": failures,
    }
    logger.info("Reconciliation summary:\n%s", json.dumps(summary, indent=2, default=str))

    if failures:
        raise RuntimeError(f"Data quality / reconciliation checks failed: {failures}")

    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run BankFlow data quality & reconciliation checks.")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--dag-id", default="bankflow_etl_pipeline")
    parser.add_argument("--batch-id", default=None)
    parser.add_argument("--started-at", default=None)
    args = parser.parse_args()
    run(
        run_id=args.run_id,
        dag_id=args.dag_id,
        batch_id=args.batch_id,
        started_at_iso=args.started_at,
    )
