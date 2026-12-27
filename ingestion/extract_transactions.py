"""Extract and ingest raw financial transaction CSV files into MinIO Bronze."""

from __future__ import annotations

import argparse
from ingestion.common import ingest_entity

REQUIRED_COLUMNS = {
    "transaction_id",
    "account_id",
    "branch_id",
    "transaction_type",
    "amount",
    "currency",
    "transaction_timestamp",
}


def run(batch_id: str | None = None) -> dict:
    return ingest_entity(
        entity_name="transactions",
        file_format="csv",
        required_columns=REQUIRED_COLUMNS,
        batch_id=batch_id,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest raw transactions into MinIO Bronze.")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()
    run(batch_id=args.batch_id)
