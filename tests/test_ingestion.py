"""Tests for synthetic data generation and Bronze incremental ingestion."""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError

from config.settings import (
    GenerationSettings,
    MinIOSettings,
    PostgresSettings,
    Settings,
    SparkSettings,
)
from ingestion.common import ingest_entity, validate_source_file
from ingestion.generate_data import generate_dataset


class InMemoryS3Client:
    """Minimal fake S3 client to unit-test MinIO Bronze ingestion without network I/O."""

    def __init__(self) -> None:
        self.buckets: set[str] = set()
        self.objects: dict[tuple[str, str], bytes] = {}
        self.metadata: dict[tuple[str, str], dict[str, str]] = {}

    def head_bucket(self, Bucket: str) -> None:
        if Bucket not in self.buckets:
            raise ClientError({"Error": {"Code": "404"}}, "HeadBucket")

    def create_bucket(self, Bucket: str) -> None:
        self.buckets.add(Bucket)

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        if (Bucket, Key) not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def put_object(self, Bucket: str, Key: str, Body: bytes, **_kwargs: Any) -> None:
        self.objects[(Bucket, Key)] = Body

    def upload_file(self, Filename: str, Bucket: str, Key: str, ExtraArgs: dict | None = None) -> None:
        self.objects[(Bucket, Key)] = Path(Filename).read_bytes()
        self.metadata[(Bucket, Key)] = (ExtraArgs or {}).get("Metadata", {})


def _make_test_settings(landing_dir: Path) -> Settings:
    return Settings(
        env="test",
        minio=MinIOSettings("http://minio:9000", "test", "test", "bankflow"),
        warehouse_db=PostgresSettings("postgres", 5432, "bankflow_dw", "u", "p"),
        spark=SparkSettings("local[1]", "512m", "512m", "http://spark-runner:8888"),
        generation=GenerationSettings(landing_dir, 4, 20, 30, 100, 0.05),
    )


def test_generate_initial_and_incremental_datasets(tmp_path: Path) -> None:
    initial = generate_dataset(
        mode="initial",
        batch_id="batch_init",
        landing_dir=tmp_path,
        seed=101,
        num_branches=4,
        num_customers=20,
        num_accounts=30,
        num_transactions=80,
        dirty_rate=0.05,
    )
    assert initial["mode"] == "initial"
    assert (tmp_path / "branches" / "branches_batch_init.csv").exists()
    assert (tmp_path / "customers" / "customers_batch_init.csv").exists()
    assert (tmp_path / "accounts" / "accounts_batch_init.csv").exists()
    assert (tmp_path / "exchange_rates" / "exchange_rates_batch_init.json").exists()
    assert (tmp_path / "transactions" / "transactions_batch_init.csv").exists()

    incremental = generate_dataset(
        mode="incremental",
        batch_id="batch_inc1",
        landing_dir=tmp_path,
        seed=101,
        num_transactions=200,
        dirty_rate=0.05,
    )
    assert incremental["mode"] == "incremental"
    assert (tmp_path / "transactions" / "transactions_batch_inc1.csv").exists()


def test_incremental_ingestion_skips_unchanged_and_preserves_raw_bytes(tmp_path: Path) -> None:
    settings = _make_test_settings(tmp_path)
    fake_s3 = InMemoryS3Client()

    tx_dir = tmp_path / "transactions"
    tx_dir.mkdir(parents=True)
    raw_csv = (
        "transaction_id,account_id,branch_id,transaction_type,amount,currency,transaction_timestamp\n"
        "TXN-1,ACC-1,BR-001,deposit,150.00,USD,2026-12-27T10:00:00+00:00\n"
    )
    source_file = tx_dir / "transactions_batch_1.csv"
    source_file.write_text(raw_csv, encoding="utf-8")

    required = {
        "transaction_id",
        "account_id",
        "branch_id",
        "transaction_type",
        "amount",
        "currency",
        "transaction_timestamp",
    }

    # First run uploads raw file
    first = ingest_entity(
        entity_name="transactions",
        file_format="csv",
        required_columns=required,
        batch_id="batch_1",
        landing_dir=tmp_path,
        s3_client=fake_s3,
        settings=settings,
    )
    assert first["files_uploaded"] == 1
    assert first["records_uploaded"] == 1
    uploaded_key = first["uploaded_keys"][0]
    assert fake_s3.objects[("bankflow", uploaded_key)].decode("utf-8") == raw_csv

    # Second run on unchanged file skips it cleanly (idempotent incremental ingestion)
    second = ingest_entity(
        entity_name="transactions",
        file_format="csv",
        required_columns=required,
        batch_id="batch_2",
        landing_dir=tmp_path,
        s3_client=fake_s3,
        settings=settings,
    )
    assert second["files_uploaded"] == 0
    assert second["files_skipped_already_ingested"] == 1


def test_invalid_source_files_are_detected_and_routed(tmp_path: Path) -> None:
    settings = _make_test_settings(tmp_path)
    fake_s3 = InMemoryS3Client()

    fx_dir = tmp_path / "exchange_rates"
    fx_dir.mkdir(parents=True)
    broken_json = fx_dir / "exchange_rates_corrupt.json"
    broken_json.write_text("{not valid json", encoding="utf-8")

    is_valid, count, msg = validate_source_file(
        broken_json, "json", {"rate_date", "from_currency", "to_currency", "exchange_rate"}
    )
    assert not is_valid
    assert count == 0
    assert "Failed parsing" in msg

    summary = ingest_entity(
        entity_name="exchange_rates",
        file_format="json",
        required_columns={"rate_date", "from_currency", "to_currency", "exchange_rate"},
        batch_id="batch_bad",
        landing_dir=tmp_path,
        s3_client=fake_s3,
        settings=settings,
    )
    assert summary["files_invalid"] == 1
    assert summary["files_uploaded"] == 0
    invalid_keys = [k for (_, k) in fake_s3.objects if k.startswith("bronze/_invalid_files/exchange_rates/")]
    assert len(invalid_keys) == 1
    assert json.loads(fake_s3.objects[("bankflow", "metadata/manifests/batch_bad_exchange_rates.json")])["files_invalid"] == 1
