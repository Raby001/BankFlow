"""Extract and ingest raw exchange rate JSON files into MinIO Bronze."""

from __future__ import annotations

import argparse
from ingestion.common import ingest_entity

REQUIRED_COLUMNS = {"rate_date", "from_currency", "to_currency", "exchange_rate"}


def run(batch_id: str | None = None) -> dict:
    return ingest_entity(
        entity_name="exchange_rates",
        file_format="json",
        required_columns=REQUIRED_COLUMNS,
        batch_id=batch_id,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest raw exchange rates into MinIO Bronze.")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()
    run(batch_id=args.batch_id)
