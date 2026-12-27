"""
BankFlow Synthetic Banking Data Generator
-----------------------------------------
Generates 100% synthetic banking datasets (branches, customers, accounts,
transactions, exchange_rates) in CSV and JSON formats.

Supports:
  --mode initial      : Full historical baseline load
  --mode incremental  : Daily/batch delta load referencing existing entities

Intentionally injects a configurable percentage of realistic data quality defects
(duplicates, nulls, negative amounts, orphan IDs, invalid dates/currencies) so
learners can observe the Silver validation, Quarantine, and Reconciliation layers.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from faker import Faker

from config.settings import (
    VALID_ACCOUNT_STATUSES,
    VALID_ACCOUNT_TYPES,
    VALID_CHANNELS,
    VALID_CURRENCIES,
    VALID_TRANSACTION_STATUSES,
    VALID_TRANSACTION_TYPES,
    get_settings,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("bankflow.generator")

REGIONS_BY_STATE = {
    "NY": "Northeast",
    "MA": "Northeast",
    "PA": "Northeast",
    "IL": "Midwest",
    "OH": "Midwest",
    "TX": "South",
    "FL": "South",
    "GA": "South",
    "CA": "West",
    "WA": "West",
    "CO": "West",
    "AZ": "West",
}

MERCHANT_CATEGORIES = [
    "groceries",
    "utilities",
    "dining",
    "travel",
    "payroll",
    "retail",
    "healthcare",
    "rent_mortgage",
    "subscriptions",
    "internal_transfer",
]

BASE_FX_TO_USD = {
    "USD": 1.000000,
    "EUR": 1.085000,
    "GBP": 1.268000,
    "CAD": 0.735000,
    "JPY": 0.006650,
    "SGD": 0.746000,
}

STATE_FILE_NAME = "_generator_catalog.json"


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)


def _load_catalog(landing_dir: Path) -> dict[str, Any]:
    catalog_path = landing_dir / STATE_FILE_NAME
    if catalog_path.exists():
        return json.loads(catalog_path.read_text(encoding="utf-8"))
    return {
        "branch_ids": [],
        "customer_ids": [],
        "accounts": [],
        "next_branch_seq": 1,
        "next_customer_seq": 1,
        "next_account_seq": 1,
        "next_tx_seq": 1,
    }


def _save_catalog(landing_dir: Path, catalog: dict[str, Any]) -> None:
    landing_dir.mkdir(parents=True, exist_ok=True)
    (landing_dir / STATE_FILE_NAME).write_text(
        json.dumps(catalog, indent=2), encoding="utf-8"
    )


def generate_branches(
    faker: Faker,
    rng: random.Random,
    count: int,
    start_seq: int,
    dirty_rate: float,
) -> tuple[list[dict[str, Any]], list[str]]:
    rows: list[dict[str, Any]] = []
    valid_ids: list[str] = []
    states = list(REGIONS_BY_STATE.keys())

    for idx in range(count):
        seq = start_seq + idx
        branch_id = f"BR-{seq:03d}"
        state = states[idx % len(states)]
        city = faker.city()
        opened = date(2015, 1, 1) + timedelta(days=rng.randint(0, 3200))
        row = {
            "branch_id": branch_id,
            "branch_name": f"BankFlow {city} Branch #{seq}",
            "city": city,
            "state": state,
            "region": REGIONS_BY_STATE[state],
            "country": "United States",
            "opened_date": opened.isoformat(),
            "is_active": "true" if rng.random() > 0.05 else "false",
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        rows.append(row)
        valid_ids.append(branch_id)

    # Inject a duplicate branch record so Silver deduplication is exercised
    if rows and dirty_rate > 0:
        dup = dict(rows[0])
        rows.append(dup)

    return rows, valid_ids


def generate_customers(
    faker: Faker,
    rng: random.Random,
    count: int,
    start_seq: int,
    dirty_rate: float,
) -> tuple[list[dict[str, Any]], list[str]]:
    rows: list[dict[str, Any]] = []
    valid_ids: list[str] = []
    states = list(REGIONS_BY_STATE.keys())
    segments = ["retail", "retail", "retail", "affluent", "business"]

    for idx in range(count):
        seq = start_seq + idx
        customer_id = f"CUST-{seq:05d}"
        first_name = faker.first_name()
        last_name = faker.last_name()
        dob = date(1955, 1, 1) + timedelta(days=rng.randint(0, 18000))
        signup = date(2020, 1, 1) + timedelta(days=rng.randint(0, 2100))

        # Use strictly synthetic email domain so no real address ever exists
        email = f"{first_name.lower()}.{last_name.lower()}.{seq}@example.bankflow.test"
        row = {
            "customer_id": customer_id,
            "first_name": first_name,
            "last_name": last_name,
            "email": email,
            "phone": f"+1-555-{rng.randint(100,999)}-{rng.randint(1000,9999)}",
            "date_of_birth": dob.isoformat(),
            "city": faker.city(),
            "state": rng.choice(states),
            "country": "United States",
            "customer_segment": rng.choice(segments),
            "kyc_status": rng.choices(["verified", "pending"], weights=[0.95, 0.05])[0],
            "signup_date": signup.isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        rows.append(row)
        valid_ids.append(customer_id)

    # Inject realistic dirty customer records
    dirty_count = max(1, int(count * dirty_rate)) if (count > 0 and dirty_rate > 0) else 0
    for i in range(dirty_count):
        defect_type = i % 3
        if defect_type == 0 and rows:
            # Exact duplicate customer
            rows.append(dict(rows[i % len(rows)]))
        elif defect_type == 1:
            # Missing required first_name & customer_id null check
            rows.append(
                {
                    "customer_id": f"CUST-BAD-{start_seq + i}",
                    "first_name": "",
                    "last_name": "MissingFirst",
                    "email": "invalid-email",
                    "phone": "",
                    "date_of_birth": "not-a-date",
                    "city": "Unknown",
                    "state": "NY",
                    "country": "United States",
                    "customer_segment": "retail",
                    "kyc_status": "pending",
                    "signup_date": "2025-01-01",
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                }
            )
        else:
            # Null customer_id
            rows.append(
                {
                    "customer_id": "",
                    "first_name": "Orphan",
                    "last_name": "NoID",
                    "email": "noid@example.bankflow.test",
                    "phone": "",
                    "date_of_birth": "1990-05-10",
                    "city": "Boston",
                    "state": "MA",
                    "country": "United States",
                    "customer_segment": "retail",
                    "kyc_status": "verified",
                    "signup_date": "2024-06-01",
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                }
            )

    return rows, valid_ids


def generate_accounts(
    rng: random.Random,
    customer_ids: list[str],
    branch_ids: list[str],
    count: int,
    start_seq: int,
    dirty_rate: float,
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    rows: list[dict[str, Any]] = []
    valid_accounts: list[dict[str, str]] = []

    for idx in range(count):
        seq = start_seq + idx
        account_id = f"ACC-{seq:06d}"
        customer_id = customer_ids[idx % len(customer_ids)] if idx < len(customer_ids) else rng.choice(customer_ids)
        branch_id = rng.choice(branch_ids)
        currency = rng.choices(VALID_CURRENCIES, weights=[0.70, 0.10, 0.06, 0.06, 0.04, 0.04])[0]
        opened = date(2021, 1, 1) + timedelta(days=rng.randint(0, 1800))

        row = {
            "account_id": account_id,
            "customer_id": customer_id,
            "branch_id": branch_id,
            "account_number": f"BF{seq:010d}",
            "account_type": rng.choices(VALID_ACCOUNT_TYPES, weights=[0.45, 0.30, 0.15, 0.10])[0],
            "currency": currency,
            "status": rng.choices(VALID_ACCOUNT_STATUSES, weights=[0.86, 0.07, 0.03, 0.04])[0],
            "opened_date": opened.isoformat(),
            "opening_balance": f"{rng.uniform(100.0, 25000.0):.2f}",
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        rows.append(row)
        valid_accounts.append(
            {
                "account_id": account_id,
                "customer_id": customer_id,
                "branch_id": branch_id,
                "currency": currency,
            }
        )

    # Inject dirty account records (orphan customer_id, orphan branch_id, negative opening balance)
    dirty_count = max(1, int(count * dirty_rate)) if (count > 0 and dirty_rate > 0) else 0
    for i in range(dirty_count):
        defect = i % 3
        if defect == 0:
            rows.append(
                {
                    "account_id": f"ACC-ORPHAN-C-{start_seq + i}",
                    "customer_id": "CUST-999999",
                    "branch_id": rng.choice(branch_ids),
                    "account_number": f"BFORPHAN{i:05d}",
                    "account_type": "checking",
                    "currency": "USD",
                    "status": "active",
                    "opened_date": "2025-02-01",
                    "opening_balance": "500.00",
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                }
            )
        elif defect == 1:
            rows.append(
                {
                    "account_id": f"ACC-ORPHAN-B-{start_seq + i}",
                    "customer_id": rng.choice(customer_ids),
                    "branch_id": "BR-999",
                    "account_number": f"BFBADBR{i:05d}",
                    "account_type": "savings",
                    "currency": "USD",
                    "status": "active",
                    "opened_date": "2025-02-01",
                    "opening_balance": "1000.00",
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                }
            )
        else:
            # Duplicate account record
            if rows:
                rows.append(dict(rows[i % len(rows)]))

    return rows, valid_accounts


def generate_exchange_rates(
    rng: random.Random,
    start_date: date,
    num_days: int,
    dirty_rate: float,
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for day_offset in range(num_days):
        rate_date = start_date + timedelta(days=day_offset)
        for currency, base_rate in BASE_FX_TO_USD.items():
            fluctuation = 1.0 if currency == "USD" else rng.uniform(0.97, 1.03)
            rate = round(base_rate * fluctuation, 6)
            records.append(
                {
                    "rate_date": rate_date.isoformat(),
                    "from_currency": currency,
                    "to_currency": "USD",
                    "exchange_rate": rate,
                    "source": "bankflow_synthetic_fx_feed",
                }
            )

    if dirty_rate > 0 and records:
        # Inject one invalid negative FX rate to test Silver quarantine
        records.append(
            {
                "rate_date": start_date.isoformat(),
                "from_currency": "EUR",
                "to_currency": "USD",
                "exchange_rate": -1.15,
                "source": "corrupted_fx_feed",
            }
        )
    return records


def generate_transactions(
    rng: random.Random,
    accounts: list[dict[str, str]],
    branch_ids: list[str],
    count: int,
    start_seq: int,
    start_date: date,
    end_date: date,
    batch_id: str,
    dirty_rate: float,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    span_days = max(1, (end_date - start_date).days + 1)

    for idx in range(count):
        seq = start_seq + idx
        acct = rng.choice(accounts)
        tx_type = rng.choices(
            VALID_TRANSACTION_TYPES, weights=[0.32, 0.24, 0.18, 0.26]
        )[0]

        tx_day = start_date + timedelta(days=rng.randint(0, span_days - 1))
        tx_ts = datetime(
            tx_day.year,
            tx_day.month,
            tx_day.day,
            rng.randint(0, 23),
            rng.randint(0, 59),
            rng.randint(0, 59),
            tzinfo=timezone.utc,
        )

        # Realistic amount distributions by transaction type
        if tx_type == "deposit":
            amount = round(rng.uniform(50.0, 8500.0), 2)
        elif tx_type == "withdrawal":
            amount = round(rng.uniform(20.0, 2000.0), 2)
        elif tx_type == "transfer":
            amount = round(rng.uniform(25.0, 5000.0), 2)
        else:
            amount = round(rng.uniform(5.0, 1500.0), 2)

        counterparty = ""
        if tx_type == "transfer" and len(accounts) > 1:
            other = rng.choice(accounts)
            if other["account_id"] != acct["account_id"]:
                counterparty = other["account_id"]

        # Mix slightly different valid timestamp formats on a few rows to demonstrate Silver standardization
        if idx % 15 == 0:
            ts_str = tx_ts.strftime("%Y/%m/%d %H:%M:%S")
        else:
            ts_str = tx_ts.isoformat()

        rows.append(
            {
                "transaction_id": f"TXN-{seq:08d}",
                "account_id": acct["account_id"],
                "branch_id": acct["branch_id"] if rng.random() < 0.85 else rng.choice(branch_ids),
                "transaction_type": tx_type,
                "amount": f"{amount:.2f}",
                "currency": acct["currency"],
                "transaction_timestamp": ts_str,
                "channel": rng.choice(VALID_CHANNELS),
                "status": rng.choices(VALID_TRANSACTION_STATUSES, weights=[0.93, 0.04, 0.03])[0],
                "merchant_category": (
                    "internal_transfer" if tx_type == "transfer" else rng.choice(MERCHANT_CATEGORIES)
                ),
                "counterparty_account_id": counterparty,
                "batch_id": batch_id,
            }
        )

    # Inject intentional, realistic dirty transactions so Silver quarantine & reconciliation shine
    dirty_count = max(1, int(count * dirty_rate)) if (count > 0 and dirty_rate > 0) else 0
    for i in range(dirty_count):
        defect = i % 6
        base_acct = rng.choice(accounts)
        bad_ts = datetime(end_date.year, end_date.month, end_date.day, 12, 0, 0, tzinfo=timezone.utc).isoformat()
        bad_id = f"TXN-BAD-{start_seq + i:06d}"

        if defect == 0 and rows:
            # Exact duplicate transaction
            rows.append(dict(rows[i % len(rows)]))
        elif defect == 1:
            # Negative transaction amount
            rows.append(
                {
                    "transaction_id": bad_id,
                    "account_id": base_acct["account_id"],
                    "branch_id": base_acct["branch_id"],
                    "transaction_type": "withdrawal",
                    "amount": "-245.50",
                    "currency": "USD",
                    "transaction_timestamp": bad_ts,
                    "channel": "atm",
                    "status": "completed",
                    "merchant_category": "retail",
                    "counterparty_account_id": "",
                    "batch_id": batch_id,
                }
            )
        elif defect == 2:
            # Orphan account_id (referential integrity failure)
            rows.append(
                {
                    "transaction_id": bad_id,
                    "account_id": "ACC-999999",
                    "branch_id": base_acct["branch_id"],
                    "transaction_type": "payment",
                    "amount": "120.00",
                    "currency": "USD",
                    "transaction_timestamp": bad_ts,
                    "channel": "web_banking",
                    "status": "completed",
                    "merchant_category": "utilities",
                    "counterparty_account_id": "",
                    "batch_id": batch_id,
                }
            )
        elif defect == 3:
            # Null / missing amount
            rows.append(
                {
                    "transaction_id": bad_id,
                    "account_id": base_acct["account_id"],
                    "branch_id": base_acct["branch_id"],
                    "transaction_type": "deposit",
                    "amount": "",
                    "currency": "USD",
                    "transaction_timestamp": bad_ts,
                    "channel": "branch_teller",
                    "status": "completed",
                    "merchant_category": "payroll",
                    "counterparty_account_id": "",
                    "batch_id": batch_id,
                }
            )
        elif defect == 4:
            # Invalid timestamp + invalid transaction type
            rows.append(
                {
                    "transaction_id": bad_id,
                    "account_id": base_acct["account_id"],
                    "branch_id": base_acct["branch_id"],
                    "transaction_type": "crypto_swap",
                    "amount": "500.00",
                    "currency": "USD",
                    "transaction_timestamp": "not-a-valid-timestamp",
                    "channel": "mobile_app",
                    "status": "completed",
                    "merchant_category": "retail",
                    "counterparty_account_id": "",
                    "batch_id": batch_id,
                }
            )
        else:
            # Unsupported currency code
            rows.append(
                {
                    "transaction_id": bad_id,
                    "account_id": base_acct["account_id"],
                    "branch_id": base_acct["branch_id"],
                    "transaction_type": "payment",
                    "amount": "85.00",
                    "currency": "XXX",
                    "transaction_timestamp": bad_ts,
                    "channel": "mobile_app",
                    "status": "completed",
                    "merchant_category": "dining",
                    "counterparty_account_id": "",
                    "batch_id": batch_id,
                }
            )

    return rows


def generate_dataset(
    mode: str = "auto",
    batch_id: str | None = None,
    landing_dir: Path | None = None,
    seed: int = 42,
    num_branches: int | None = None,
    num_customers: int | None = None,
    num_accounts: int | None = None,
    num_transactions: int | None = None,
    dirty_rate: float | None = None,
    reference_date: date | None = None,
) -> dict[str, Any]:
    """Generate synthetic banking source files into the landing directory."""
    cfg = get_settings()
    out_dir = landing_dir or cfg.generation.landing_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    catalog = _load_catalog(out_dir)

    # Auto mode: run initial baseline if catalog is empty, else incremental batch
    resolved_mode = mode
    if mode == "auto":
        resolved_mode = "initial" if not catalog["branch_ids"] else "incremental"

    resolved_batch = batch_id or datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%M%SZ")
    today = reference_date or datetime.now(timezone.utc).date()

    # Deterministic seed varies per batch so incremental batches generate fresh rows
    batch_seed = seed if resolved_mode == "initial" else seed + catalog["next_tx_seq"]
    rng = random.Random(batch_seed)
    faker = Faker()
    Faker.seed(batch_seed)

    d_rate = cfg.generation.dirty_record_rate if dirty_rate is None else dirty_rate

    if resolved_mode == "initial":
        n_branches = num_branches or cfg.generation.num_branches
        n_customers = num_customers or cfg.generation.num_customers
        n_accounts = num_accounts or cfg.generation.num_accounts
        n_transactions = num_transactions or cfg.generation.num_transactions
        tx_start_date = today - timedelta(days=89)
        fx_days = 95
        fx_start_date = today - timedelta(days=92)
    else:
        # Realistic daily incremental volume
        n_branches = 0
        n_customers = max(5, (num_customers or cfg.generation.num_customers) // 25)
        n_accounts = max(8, (num_accounts or cfg.generation.num_accounts) // 25)
        n_transactions = max(100, (num_transactions or cfg.generation.num_transactions) // 10)
        tx_start_date = today
        fx_days = 2
        fx_start_date = today - timedelta(days=1)

    counts: dict[str, int] = {}

    # 1. Branches (CSV)
    if n_branches > 0:
        branches, new_branch_ids = generate_branches(
            faker, rng, n_branches, catalog["next_branch_seq"], d_rate
        )
        _write_csv(
            out_dir / "branches" / f"branches_{resolved_batch}.csv",
            list(branches[0].keys()),
            branches,
        )
        catalog["branch_ids"].extend(new_branch_ids)
        catalog["next_branch_seq"] += n_branches
        counts["branches"] = len(branches)

    # 2. Customers (CSV)
    if n_customers > 0:
        customers, new_customer_ids = generate_customers(
            faker, rng, n_customers, catalog["next_customer_seq"], d_rate
        )
        _write_csv(
            out_dir / "customers" / f"customers_{resolved_batch}.csv",
            list(customers[0].keys()),
            customers,
        )
        catalog["customer_ids"].extend(new_customer_ids)
        catalog["next_customer_seq"] += n_customers
        counts["customers"] = len(customers)

    # 3. Accounts (CSV)
    if n_accounts > 0:
        accounts, new_valid_accounts = generate_accounts(
            rng,
            catalog["customer_ids"],
            catalog["branch_ids"],
            n_accounts,
            catalog["next_account_seq"],
            d_rate,
        )
        _write_csv(
            out_dir / "accounts" / f"accounts_{resolved_batch}.csv",
            list(accounts[0].keys()),
            accounts,
        )
        catalog["accounts"].extend(new_valid_accounts)
        catalog["next_account_seq"] += n_accounts
        counts["accounts"] = len(accounts)

    # 4. Exchange Rates (JSON - demonstrates multi-format source handling!)
    fx_records = generate_exchange_rates(rng, fx_start_date, fx_days, d_rate)
    _write_json(
        out_dir / "exchange_rates" / f"exchange_rates_{resolved_batch}.json",
        {
            "batch_id": resolved_batch,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "base_target_currency": "USD",
            "records": fx_records,
        },
    )
    counts["exchange_rates"] = len(fx_records)

    # 5. Transactions (CSV)
    transactions = generate_transactions(
        rng=rng,
        accounts=catalog["accounts"],
        branch_ids=catalog["branch_ids"],
        count=n_transactions,
        start_seq=catalog["next_tx_seq"],
        start_date=tx_start_date,
        end_date=today,
        batch_id=resolved_batch,
        dirty_rate=d_rate,
    )
    _write_csv(
        out_dir / "transactions" / f"transactions_{resolved_batch}.csv",
        list(transactions[0].keys()),
        transactions,
    )
    catalog["next_tx_seq"] += n_transactions
    counts["transactions"] = len(transactions)

    _save_catalog(out_dir, catalog)

    result = {
        "mode": resolved_mode,
        "batch_id": resolved_batch,
        "landing_dir": str(out_dir),
        "generated_counts": counts,
    }
    logger.info("Synthetic data generation completed: %s", json.dumps(result))
    return result


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synthetic BankFlow datasets.")
    parser.add_argument(
        "--mode",
        choices=["auto", "initial", "incremental"],
        default="auto",
        help="Generation mode: 'initial', 'incremental', or 'auto' (initial if empty, else incremental).",
    )
    parser.add_argument("--batch-id", default=None, help="Batch identifier for generated files.")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic random seed.")
    parser.add_argument("--transactions", type=int, default=None, help="Override transaction count.")
    parser.add_argument("--dirty-rate", type=float, default=None, help="Fraction of dirty records (0.0-0.2).")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    generate_dataset(
        mode=args.mode,
        batch_id=args.batch_id,
        seed=args.seed,
        num_transactions=args.transactions,
        dirty_rate=args.dirty_rate,
    )


if __name__ == "__main__":
    main()
