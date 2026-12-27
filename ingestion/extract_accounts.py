"""Extract and ingest raw bank account CSV files into MinIO Bronze."""

from __future__ import annotations

import argparse
from ingestion.common import ingest_entity

REQUIRED_COLUMNS = {"account_id", "customer_id", "branch_id", "account_type", "currency"}


def run(batch_id: str | None = None) -> dict:
    return ingest_entity(
        entity_name="accounts",
        file_format="csv",
        required_columns=REQUIRED_COLUMNS,
        batch_id=batch_id,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest raw accounts into MinIO Bronze.")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()
    run(batch_id=args.batch_id)
