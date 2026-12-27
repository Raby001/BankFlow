"""
BankFlow End-to-End Banking ETL Pipeline DAG
--------------------------------------------
Orchestrates the full Medallion + Data Warehouse pipeline without executing
data processing inside Airflow itself:

  1. generate_source_data         -> Synthetic CSV/JSON batch generation
  2. bronze_ingestion (TaskGroup) -> Parallel entity ingestion into MinIO Bronze
  3. transform_bronze_to_silver   -> PySpark cleaning, validation, quarantine (MinIO Silver)
  4. transform_silver_to_gold     -> PySpark analytical Gold datasets (MinIO Gold)
  5. load_gold_to_warehouse       -> Idempotent PostgreSQL Star Schema upserts
  6. data_quality_and_reconciliation -> Count & monetary reconciliation + audit tables
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import requests
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger("bankflow.airflow.dag")

SPARK_RUNNER_URL = os.getenv("SPARK_RUNNER_URL", "http://spark-runner:8888")


def _trigger_runner_job(
    job: str,
    args: dict[str, Any] | None = None,
    timeout: int = 900,
) -> dict[str, Any]:
    """
    Invoke an allowlisted Python or PySpark job on the `spark-runner` container
    and stream its output into Airflow task logs.
    """
    url = f"{SPARK_RUNNER_URL}/run"
    logger.info("Dispatching job '%s' to %s with args=%s", job, url, args or {})

    response = requests.post(
        url,
        json={"job": job, "args": args or {}},
        timeout=timeout,
    )

    try:
        payload = response.json()
    except ValueError:
        payload = {"error": response.text}

    stdout = payload.get("stdout", "")
    stderr = payload.get("stderr", "")

    if stdout:
        logger.info("[%s STDOUT]\n%s", job, stdout)
    if stderr:
        # Spark logs INFO/WARN lines to stderr by default
        log_fn = logger.error if response.status_code >= 400 else logger.info
        log_fn("[%s STDERR]\n%s", job, stderr)

    if response.status_code != 200 or payload.get("returncode", 1) != 0:
        raise RuntimeError(
            f"Job '{job}' failed with HTTP {response.status_code} "
            f"(returncode={payload.get('returncode')}). Check logs above."
        )

    logger.info("Job '%s' completed in %.2fs.", job, payload.get("duration_seconds", 0.0))
    return payload


def _make_batch_id(context: dict[str, Any]) -> str:
    """Derive a clean, deterministic batch_id from the Airflow logical date / run_id."""
    dag_run = context.get("dag_run")
    raw_id = (dag_run.run_id if dag_run else context["ds_nodash"]).replace(":", "").replace("+", "_")
    return f"batch_{raw_id[:48]}"


def task_generate_source_data(**context: Any) -> dict[str, Any]:
    params = context["params"]
    mode = params.get("generation_mode", "auto")
    if mode == "skip":
        logger.info("generation_mode='skip' -> skipping synthetic data generation (idempotent replay).")
        return {"skipped": True}

    batch_id = _make_batch_id(context)
    return _trigger_runner_job(
        "generate_data",
        args={
            "--mode": mode,
            "--batch-id": batch_id,
            "--seed": params.get("seed", 42),
        },
    )


def task_ingest_entity(entity_job: str, **context: Any) -> dict[str, Any]:
    batch_id = _make_batch_id(context)
    return _trigger_runner_job(entity_job, args={"--batch-id": batch_id})


def task_bronze_to_silver(**context: Any) -> dict[str, Any]:
    batch_id = _make_batch_id(context)
    return _trigger_runner_job("bronze_to_silver", args={"--batch-id": batch_id})


def task_silver_to_gold(**context: Any) -> dict[str, Any]:
    batch_id = _make_batch_id(context)
    return _trigger_runner_job("silver_to_gold", args={"--batch-id": batch_id})


def task_gold_to_warehouse(**context: Any) -> dict[str, Any]:
    return _trigger_runner_job("gold_to_warehouse")


def task_reconcile_and_audit(**context: Any) -> dict[str, Any]:
    dag_run = context["dag_run"]
    batch_id = _make_batch_id(context)
    started_at = (
        dag_run.start_date.astimezone(timezone.utc).isoformat()
        if dag_run and dag_run.start_date
        else datetime.now(timezone.utc).isoformat()
    )
    return _trigger_runner_job(
        "reconcile_and_audit",
        args={
            "--run-id": dag_run.run_id if dag_run else batch_id,
            "--dag-id": context["dag"].dag_id,
            "--batch-id": batch_id,
            "--started-at": started_at,
        },
    )


default_args = {
    "owner": "bankflow-data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=20),
}

with DAG(
    dag_id="bankflow_etl_pipeline",
    description="End-to-end BankFlow Medallion ETL pipeline (MinIO -> PySpark -> PostgreSQL Star Schema)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["bankflow", "banking", "etl", "medallion", "pyspark"],
    params={
        "generation_mode": Param(
            default="auto",
            type="string",
            enum=["auto", "initial", "incremental", "skip"],
            description=(
                "auto: initial load on first run, incremental thereafter; "
                "initial: full baseline; incremental: daily delta; skip: replay existing Bronze data."
            ),
        ),
        "seed": Param(
            default=42,
            type="integer",
            description="Deterministic random seed for synthetic banking data generation.",
        ),
    },
) as dag:
    generate_data = PythonOperator(
        task_id="generate_source_data",
        python_callable=task_generate_source_data,
    )

    with TaskGroup(group_id="bronze_ingestion") as bronze_ingestion_group:
        for entity in ("branches", "customers", "accounts", "exchange_rates", "transactions"):
            PythonOperator(
                task_id=f"ingest_{entity}",
                python_callable=task_ingest_entity,
                op_kwargs={"entity_job": f"extract_{entity}"},
            )

    bronze_to_silver = PythonOperator(
        task_id="transform_bronze_to_silver",
        python_callable=task_bronze_to_silver,
    )

    silver_to_gold = PythonOperator(
        task_id="transform_silver_to_gold",
        python_callable=task_silver_to_gold,
    )

    gold_to_warehouse = PythonOperator(
        task_id="load_gold_to_warehouse",
        python_callable=task_gold_to_warehouse,
    )

    reconcile_and_audit = PythonOperator(
        task_id="data_quality_and_reconciliation",
        python_callable=task_reconcile_and_audit,
    )

    (
        generate_data
        >> bronze_ingestion_group
        >> bronze_to_silver
        >> silver_to_gold
        >> gold_to_warehouse
        >> reconcile_and_audit
    )
