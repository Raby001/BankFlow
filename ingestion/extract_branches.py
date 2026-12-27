"""Extract and ingest raw bank branch CSV files into MinIO Bronze."""

from __future__ import annotations

import argparse
from ingestion.common import ingest_entity

REQUIRED_COLUMNS = {"branch_id", "branch_name", "city", "state", "region"}


def run(batch_id: str | None = None) -> dict:
    return ingest_entity(
        entity_name="branches",
        file_format="csv",
        required_columns=REQUIRED_COLUMNS,
        batch_id=batch_id,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest raw branches into MinIO Bronze.")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()
    run(batch_id=args.batch_id)
