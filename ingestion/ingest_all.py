"""Run all entity Bronze extractors in sequence."""

from __future__ import annotations

import argparse
import json
import logging

from ingestion import (
    extract_accounts,
    extract_branches,
    extract_customers,
    extract_exchange_rates,
    extract_transactions,
)

logger = logging.getLogger("bankflow.ingestion.all")


def run_all(batch_id: str | None = None) -> dict:
    results = {
        "branches": extract_branches.run(batch_id=batch_id),
        "customers": extract_customers.run(batch_id=batch_id),
        "accounts": extract_accounts.run(batch_id=batch_id),
        "exchange_rates": extract_exchange_rates.run(batch_id=batch_id),
        "transactions": extract_transactions.run(batch_id=batch_id),
    }
    logger.info("All entities ingested:\n%s", json.dumps(results, indent=2))
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest all BankFlow entities into MinIO Bronze.")
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args()
    run_all(batch_id=args.batch_id)
