"""
BankFlow Ingestion Utilities
----------------------------
Shared helpers for S3/MinIO raw uploads, file validation, SHA-256 deduplication,
and incremental ingestion state tracking.
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from config.settings import Settings, get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("bankflow.ingestion")

def get_s3_client(settings: Settings | None = None):
    """Create a boto3 S3 client configured for MinIO."""
    cfg = settings or get_settings()
    return boto3.client(
        "s3",
        endpoint_url=cfg.minio.endpoint,
        aws_access_key_id=cfg.minio.access_key,
        aws_secret_access_key=cfg.minio.secret_key,
        region_name=cfg.minio.region,
        config=Config(signature_version="s3v4"),
    )


def ensure_bucket_exists(s3_client, bucket_name: str) -> None:
    """Create the MinIO bucket if it does not already exist."""
    try:
        s3_client.head_bucket(Bucket=bucket_name)
    except ClientError:
        logger.info("Bucket '%s' not found. Creating it...", bucket_name)
        s3_client.create_bucket(Bucket=bucket_name)


def compute_sha256(file_path: Path) -> str:
    """Compute SHA-256 digest for idempotent, incremental file tracking."""
    hasher = hashlib.sha256()
    with file_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _state_key(entity_name: str) -> str:
    """Use one state file per entity so parallel Airflow ingestion tasks never collide."""
    return f"metadata/ingestion_state/{entity_name}.json"


def load_ingestion_state(s3_client, bucket_name: str, entity_name: str) -> dict[str, Any]:
    """Load incremental ingestion watermark state for one entity from MinIO."""
    try:
        response = s3_client.get_object(Bucket=bucket_name, Key=_state_key(entity_name))
        return json.loads(response["Body"].read().decode("utf-8"))
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code", "")
        if error_code in ("NoSuchKey", "404"):
            return {"entity": entity_name, "files": {}, "updated_at": None}
        raise


def save_ingestion_state(
    s3_client, bucket_name: str, entity_name: str, state: dict[str, Any]
) -> None:
    """Persist incremental ingestion watermark state for one entity to MinIO."""
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    s3_client.put_object(
        Bucket=bucket_name,
        Key=_state_key(entity_name),
        Body=json.dumps(state, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def validate_source_file(
    file_path: Path,
    file_format: str,
    required_columns: set[str],
) -> tuple[bool, int, str]:
    """
    Validate that a raw source file is readable, non-empty, and has expected structure
    WITHOUT modifying the file contents.
    Returns: (is_valid, record_count, message)
    """
    if not file_path.exists():
        return False, 0, f"File does not exist: {file_path}"
    if file_path.stat().st_size == 0:
        return False, 0, f"File is empty (0 bytes): {file_path.name}"

    try:
        if file_format == "csv":
            with file_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                if not reader.fieldnames:
                    return False, 0, f"CSV file missing header row: {file_path.name}"
                missing_cols = required_columns - set(reader.fieldnames)
                if missing_cols:
                    return (
                        False,
                        0,
                        f"CSV missing required columns {sorted(missing_cols)}: {file_path.name}",
                    )
                row_count = sum(1 for _ in reader)
                return True, row_count, "OK"

        if file_format == "json":
            with file_path.open("r", encoding="utf-8") as fh:
                payload = json.load(fh)
            if isinstance(payload, dict) and "records" in payload:
                records = payload["records"]
            elif isinstance(payload, list):
                records = payload
            else:
                return False, 0, f"JSON root must be a list or contain 'records': {file_path.name}"

            if not isinstance(records, list) or len(records) == 0:
                return False, 0, f"JSON contains no records: {file_path.name}"

            sample = records[0]
            if not isinstance(sample, dict):
                return False, 0, f"JSON records must be objects: {file_path.name}"
            missing_cols = required_columns - set(sample.keys())
            if missing_cols:
                return (
                    False,
                    0,
                    f"JSON missing required fields {sorted(missing_cols)}: {file_path.name}",
                )
            return True, len(records), "OK"

        return False, 0, f"Unsupported source format: {file_format}"
    except Exception as exc:
        return False, 0, f"Failed parsing {file_path.name}: {exc}"


def ingest_entity(
    entity_name: str,
    file_format: str,
    required_columns: set[str],
    batch_id: str | None = None,
    landing_dir: Path | None = None,
    s3_client=None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """
    Incrementally ingest raw source files for one entity into MinIO Bronze.
    - Skips files already recorded in `metadata/ingestion_state.json` (by filename + SHA-256).
    - Uploads valid raw files byte-for-byte untouched to `bronze/<entity>/ingest_date=YYYY-MM-DD/<filename>`.
    - Routes corrupted/invalid source files to `bronze/_invalid_files/<entity>/` and logs them.
    """
    cfg = settings or get_settings()
    client = s3_client or get_s3_client(cfg)
    bucket = cfg.minio.bucket
    ensure_bucket_exists(client, bucket)

    now_utc = datetime.now(timezone.utc)
    ingest_date = now_utc.strftime("%Y-%m-%d")
    resolved_batch_id = batch_id or now_utc.strftime("batch_%Y%m%dT%H%M%SZ")

    source_root = (landing_dir or cfg.generation.landing_dir) / entity_name
    summary: dict[str, Any] = {
        "entity": entity_name,
        "batch_id": resolved_batch_id,
        "ingested_at": now_utc.isoformat(),
        "files_discovered": 0,
        "files_uploaded": 0,
        "files_skipped_already_ingested": 0,
        "files_invalid": 0,
        "records_uploaded": 0,
        "uploaded_keys": [],
        "invalid_files": [],
    }

    if not source_root.exists():
        logger.warning(
            "[%s] Landing directory does not exist yet (%s). Nothing to ingest.",
            entity_name,
            source_root,
        )
        return summary

    pattern = f"*.{file_format}"
    source_files = sorted(source_root.glob(pattern))
    summary["files_discovered"] = len(source_files)

    if not source_files:
        logger.warning("[%s] No %s files found in %s.", entity_name, pattern, source_root)
        return summary

    state = load_ingestion_state(client, bucket, entity_name)
    entity_state: dict[str, Any] = state.setdefault("files", {})

    content_type = "text/csv" if file_format == "csv" else "application/json"

    for file_path in source_files:
        file_hash = compute_sha256(file_path)
        prev = entity_state.get(file_path.name)
        if prev and prev.get("sha256") == file_hash:
            logger.info(
                "[%s] Skipping already-ingested file '%s' (sha256=%s...).",
                entity_name,
                file_path.name,
                file_hash[:12],
            )
            summary["files_skipped_already_ingested"] += 1
            continue

        is_valid, row_count, message = validate_source_file(
            file_path, file_format=file_format, required_columns=required_columns
        )
        if not is_valid:
            logger.error("[%s] Invalid source file '%s': %s", entity_name, file_path.name, message)
            invalid_key = f"bronze/_invalid_files/{entity_name}/ingest_date={ingest_date}/{file_path.name}"
            client.upload_file(
                Filename=str(file_path),
                Bucket=bucket,
                Key=invalid_key,
                ExtraArgs={
                    "ContentType": content_type,
                    "Metadata": {
                        "ingested_at": now_utc.isoformat(),
                        "batch_id": resolved_batch_id,
                        "error_reason": message[:250],
                    },
                },
            )
            summary["files_invalid"] += 1
            summary["invalid_files"].append({"file": file_path.name, "reason": message})
            continue

        # Upload raw file byte-for-byte WITHOUT altering original data
        bronze_key = f"bronze/{entity_name}/ingest_date={ingest_date}/{file_path.name}"
        client.upload_file(
            Filename=str(file_path),
            Bucket=bucket,
            Key=bronze_key,
            ExtraArgs={
                "ContentType": content_type,
                "Metadata": {
                    "entity": entity_name,
                    "batch_id": resolved_batch_id,
                    "ingested_at": now_utc.isoformat(),
                    "source_sha256": file_hash,
                    "row_count": str(row_count),
                },
            },
        )

        entity_state[file_path.name] = {
            "sha256": file_hash,
            "bronze_key": bronze_key,
            "batch_id": resolved_batch_id,
            "ingested_at": now_utc.isoformat(),
            "row_count": row_count,
            "size_bytes": file_path.stat().st_size,
        }
        summary["files_uploaded"] += 1
        summary["records_uploaded"] += row_count
        summary["uploaded_keys"].append(bronze_key)

        logger.info(
            "[%s] Uploaded '%s' (%d records) -> s3://%s/%s",
            entity_name,
            file_path.name,
            row_count,
            bucket,
            bronze_key,
        )

    save_ingestion_state(client, bucket, entity_name, state)

    # Store per-batch ingestion manifest for auditability
    manifest_key = f"metadata/manifests/{resolved_batch_id}_{entity_name}.json"
    client.put_object(
        Bucket=bucket,
        Key=manifest_key,
        Body=json.dumps(summary, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    logger.info(
        "[%s] Ingestion complete: discovered=%d uploaded=%d skipped=%d invalid=%d records=%d",
        entity_name,
        summary["files_discovered"],
        summary["files_uploaded"],
        summary["files_skipped_already_ingested"],
        summary["files_invalid"],
        summary["records_uploaded"],
    )
    return summary
