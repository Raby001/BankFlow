# BankFlow:  Banking Data Engineering & Analytics Platform

**BankFlow** is an end-to-end, fully Dockerized Data Engineering and Analytics platform simulating how a modern financial institution ingests, validates, reconciles, stores, and analyzes banking transaction simulated data.

---

## Dashboard Results (Vue 3 + NestJS)

### 1. Executive Overview
Core transaction volume (`$5,990,248.35`), total deposits (`$3,613,680.17`), net deposit cashflow (`$2,997,289.71`), active footprint (`260` customers · `416` accounts · `12` branches), monthly cashflow trends, and transaction type composition.

![BankFlow Executive Overview Dashboard](uploads/Overview.png)

### 2. Branch Performance & Account Activity
Top-performing branch rankings (`BR-006` leading at `$643,114.70`), account activity tier distribution (`High`, `Medium`, `Low`, `Dormant`), and a filterable branch performance leaderboard.

![BankFlow Branches and Activity Tiers Dashboard](uploads/branch.png)

### 3. Top Customers by Transaction Activity
Highest-volume customers across Retail, Affluent, and Business segments aggregated from `dw.gold_customer_activity` and `dw.dim_customer`.

![BankFlow Top 10 Customers Dashboard](uploads/customer.png)

### 4. Pipeline Health & Data Quality Reconciliation
Live record conservation across **Bronze (`3,577`) → Silver (`3,438`, `96.1%` pass rate) + Quarantine (`139`, `3.9%`) → PostgreSQL Warehouse (`3,438`, verified)**, with exact quarantine reason breakdowns and Airflow execution history (`initial`, `incremental`, and `idempotency` runs).

![BankFlow Pipeline and Data Quality Reconciliation Dashboard](uploads/pipeline.png)

---

## Verified Warehouse Metrics Summary

The results below come directly from live end-to-end runs of the `bankflow_etl_pipeline` DAG across an **initial baseline load**, an **incremental delta batch**, and an **idempotency replay**.

### 1. Executive Warehouse Metrics (`bankflow_dw`)

| Metric | Verified Result | Source Table / View |
| ------ | --------------: | ------------------- |
| **Total Transaction Volume (USD)** | **$5,990,248.35** | `dw.fact_transactions` |
| **Verified Transactions Loaded** | **2,750** | `dw.fact_transactions` |
| **Total Deposits (USD)** | **$3,613,680.17** | `dw.gold_monthly_transaction_summary` |
| **Total Withdrawals (USD)** | **$616,390.46** | `dw.gold_monthly_transaction_summary` |
| **Net Deposit Cashflow (USD)** | **+$2,997,289.71** | `dw.gold_monthly_transaction_summary` |
| **Active Banking Footprint** | **260 customers · 416 accounts · 12 branches** | `dw.dim_*` |
| **Data Quality Pass Rate** | **96.1% clean · 100% reconciled** | `audit.reconciliation_logs` |
| **Idempotency Replay Variance** | **0 duplicate rows · $0.00 variance** | `bankflow_idempotency_check` |

### 2. Monthly Cashflow Summary (`dw.gold_monthly_transaction_summary`)

| Month | Transactions | Active Accounts | Deposits (USD) | Withdrawals (USD) | Net Cashflow (USD) |
| ----- | -----------: | --------------: | -------------: | ----------------: | -----------------: |
| `2026-09` | 62 | 60 | $91,408.09 | $8,545.66 | $82,862.43 |
| `2026-10` | 859 | 353 | $1,145,795.52 | $196,256.38 | $949,539.14 |
| `2026-11` | 825 | 354 | $1,052,743.53 | $185,260.45 | $867,483.08 |
| `2026-12` | 1,004 | 373 | $1,323,733.03 | $226,327.97 | $1,097,405.06 |

### 3. Transaction Volume by Type (`dw.vw_transaction_volume_by_type`)

| Transaction Type | Cashflow | Transactions | Share | Avg Amount (USD) | Total Volume (USD) |
| ---------------- | -------- | -----------: | ----: | ---------------: | -----------------: |
| **Deposit** | Inflow | 906 | 32.95% | $3,988.61 | $3,613,680.17 |
| **Transfer** | Internal | 511 | 18.58% | $2,409.37 | $1,231,186.00 |
| **Withdrawal** | Outflow | 635 | 23.09% | $970.69 | $616,390.46 |
| **Payment** | Outflow | 698 | 25.38% | $757.87 | $528,991.72 |

### 4. Top 5 Branches by Volume (`dw.gold_branch_performance`)

| Rank | Branch ID | Branch Name | Region | Transactions | Total Volume (USD) |
| ---: | --------- | ----------- | ------ | -----------: | -----------------: |
| #1 | `BR-006` | BankFlow Robinsonshire Branch #6 | South | 275 | $643,114.70 |
| #2 | `BR-002` | BankFlow East Jill Branch #2 | Northeast | 259 | $557,861.51 |
| #3 | `BR-012` | BankFlow Herrerafurt Branch #12 | West | 242 | $555,814.25 |
| #4 | `BR-004` | BankFlow East Jessetown Branch #4 | Midwest | 237 | $550,504.62 |
| #5 | `BR-008` | BankFlow Lake Roberto Branch #8 | South | 246 | $541,769.93 |

### 5. Data Quality & Reconciliation Proof (`audit.reconciliation_logs`)

Every record ingested into Bronze is mathematically accounted for (`Bronze = Silver + Quarantine`, and `Silver = Warehouse`). Invalid or duplicate records are never silently dropped — they are isolated in `silver/quarantine/<entity>/` with explicit reasons:

| Entity | Bronze (Raw) | Silver (Clean) | Quarantine | Warehouse (`dw.*`) | Status | Quarantine Breakdown |
| ------ | -----------: | -------------: | ---------: | -----------------: | ------ | -------------------- |
| `branches` | 13 | 12 | 1 | 12 | `variance_explained` | `duplicate_primary_key` (1) |
| `customers` | 271 | 260 | 11 | 260 | `variance_explained` | `duplicate_primary_key` (5), `missing_customer_id` (3), `missing_name; invalid_email; invalid_date_of_birth` (3) |
| `accounts` | 433 | 416 | 17 | 416 | `variance_explained` | `orphan_customer_id` (7), `orphan_branch_id` (5), `duplicate_primary_key` (5) |
| `transactions` | 2,860 | 2,750 | 110 | 2,750 | `variance_explained` | `invalid_amount` (38), `duplicate_primary_key` (19), `orphan_account_id` (19), `invalid_currency` (17), `invalid_transaction_type; invalid_timestamp` (17) |
| **Total** | **3,577** | **3,438** | **139** | **3,438** | **100% Reconciled** | **0 unexplained rows** |

### 6. End-to-End Airflow DAG Execution (`bankflow_etl_pipeline`)

All 10 tasks run via Apache Airflow (`max_active_runs=1`, retries enabled) and delegate compute to the Spark container:

| Task | Stage | Status | Typical Runtime |
| ---- | ----- | ------ | --------------: |
| `generate_source_data` | Synthetic CSV/JSON batch generation | `success` | ~0.4s |
| `bronze_ingestion.ingest_*` (5 parallel tasks) | SHA-256 incremental upload to MinIO Bronze | `success` | ~0.6s |
| `transform_bronze_to_silver` | PySpark validation, deduplication & quarantine | `success` | ~30.7s |
| `transform_silver_to_gold` | PySpark FX normalization + 8 Gold Parquet marts | `success` | ~20.7s |
| `load_gold_to_warehouse` | JDBC staging + atomic PostgreSQL `ON CONFLICT` upserts | `success` | ~13.3s |
| `data_quality_and_reconciliation` | Row/USD conservation checks + `audit.*` logging | `success` | ~0.4s |

---

## System Architecture

```mermaid
flowchart LR
    SRC["Synthetic Sources\n(CSV & JSON)"] --> ING["Python Ingestion\n(SHA-256 Watermarks)"]
    ING --> BRZ["MinIO Bronze\n(Immutable Raw)"]
    BRZ --> B2S["PySpark Silver Job\n(Clean · Dedup · FK Check)"]
    B2S --> SLV["MinIO Silver\n(Parquet)"]
    B2S --> QRN["MinIO Quarantine\n(Invalid & Duplicates)"]
    SLV --> S2G["PySpark Gold Job\n(FX USD + 8 Marts)"]
    S2G --> GLD["MinIO Gold\n(Parquet)"]
    GLD --> DW["PostgreSQL Warehouse\n(dw.* Star Schema)"]
    DW --> AUD["Reconciliation & Audit\n(audit.* Tables)"]
    DW --> API["NestJS API\n(localhost:3000)"]
    API --> UI["Vue 3 Dashboard\n(localhost:5173)"]
    DW --> PBI["Power BI\n(localhost:5433)"]
    AF["Apache Airflow\n(Orchestration Only)"] -.-> ING
    AF -.-> B2S
    AF -.-> S2G
    AF -.-> DW
    AF -.-> AUD
```

See [docs/architecture.md](docs/architecture.md) for the Star Schema ERD and architectural trade-offs.

### MinIO Data Lake Layout (`s3://bankflow/`)

- `bronze/{branches,customers,accounts,exchange_rates,transactions}/ingest_date=YYYY-MM-DD/`
- `silver/{branches,customers,accounts,exchange_rates,transactions}/` (Snappy Parquet)
- `silver/quarantine/{branches,customers,accounts,exchange_rates,transactions}/`
- `gold/{fact_transactions,daily_transaction_summary,monthly_transaction_summary,deposits_and_withdrawals,branch_transaction_volume,transaction_type_volume,account_activity,customer_activity,branch_performance}/`
- `metadata/{ingestion_state,manifests,metrics}/`

---

## Services & Exposed Ports

| Service | Container | Host URL / Port | Purpose |
| ------- | --------- | --------------- | ------- |
| **Vue 3 Dashboard** | `bankflow-frontend` | http://localhost:5173 | Executive, Branch/Customer, and Data Quality dashboards |
| **NestJS API** | `bankflow-backend` | http://localhost:3000/api | Read-only analytics REST API over `bankflow_dw` |
| **Airflow Webserver** | `bankflow-airflow-webserver` | http://localhost:8085 | Pipeline orchestration UI (`admin` / see `.env`) |
| **Spark Master UI** | `bankflow-spark-master` | http://localhost:8082 | Monitor PySpark jobs & worker resources |
| **Spark Master RPC** | `bankflow-spark-master` | `localhost:7077` | Spark cluster submission endpoint |
| **MinIO Console** | `bankflow-minio` | http://localhost:9101 | Browse `bankflow` bucket (Bronze/Silver/Gold/Quarantine) |
| **MinIO S3 API** | `bankflow-minio` | http://localhost:9100 | S3-compatible Data Lake API (internal `minio:9000`) |
| **PostgreSQL** | `bankflow-postgres` | `localhost:5433` | Hosts `bankflow_dw` warehouse & `airflow` metadata DB |
| **Spark Runner** | `bankflow-spark-runner` | *(internal `8888`)* | Allowlisted Python & `spark-submit` execution service |

---

## Quick Start (Start to End)

### 1. Configure Environment
```bash
cp .env.example .env
```

### 2. Build & Launch All Services
```bash
docker compose up -d --build
docker compose ps
```

## Connecting Power BI

Connect Power BI Desktop via **Get Data → PostgreSQL database**:
- **Server:** `localhost:5433`
- **Database:** `bankflow_dw`
- **Credentials:** `WAREHOUSE_DB_USER` / `WAREHOUSE_DB_PASSWORD` from `.env`
- **Star Schema (`dw` schema):**
  - **Facts:** `dw.fact_transactions`, `dw.fact_daily_transaction_summary`
  - **Dimensions:** `dw.dim_date`, `dw.dim_branch`, `dw.dim_customer`, `dw.dim_account`, `dw.dim_transaction_type`
  - **Gold Marts & Views:** `dw.gold_monthly_transaction_summary`, `dw.gold_account_activity`, `dw.gold_customer_activity`, `dw.gold_branch_performance`, `dw.vw_deposits_and_withdrawals`, `dw.vw_transaction_volume_by_branch`, `dw.vw_transaction_volume_by_type`

---

## Stopping & Cleaning Up

```bash
# Stop services while preserving PostgreSQL, MinIO, and Airflow volumes
docker compose down

# Full reset (deletes persistent volumes)
docker compose down -v
```
