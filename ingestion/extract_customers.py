"""Extract and ingest raw customer CSV files into MinIO Bronze."""

from __future__ import annotations

import argparse
from ingestion.common import ingest_entity

REQUIRED_COLUMNS = {"customer_id", "first_name", "last_name", "email"}


def run(batch_id: str | None = None) -> dict:
    return ingest_entity(
        entity_name="customers",
        file_format="csv",
        required_columns=REQUIRED_COLUMNS,
        batch_id=batch_id,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest raw customers into MinIO Bronze.")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()
    run(batch_id=args.batch_id)
