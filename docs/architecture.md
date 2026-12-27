# BankFlow System Architecture

## 1. End-to-End Data Flow

BankFlow follows the **Medallion Architecture (Bronze → Silver → Gold)** paired with a **Star Schema Data Warehouse** in PostgreSQL and orchestrated by **Apache Airflow**:

```mermaid
flowchart LR
    A["Synthetic Banking Data\n(CSV & JSON Landing Zone)"] --> B["Python Incremental Ingestion\n(SHA-256 Watermarks)"]
    B --> C["MinIO Bronze\n(Immutable Raw Data)"]
    C --> D["PySpark Bronze -> Silver\n(Clean, Validate, Dedup, FK Check)"]
    D --> E["MinIO Silver\n(Parquet)"]
    D --> Q["MinIO Silver Quarantine\n(Invalid & Duplicate Records)"]
    E --> F["PySpark Silver -> Gold\n(FX Normalization + 8 Analytics Marts)"]
    F --> G["MinIO Gold\n(Parquet)"]
    G --> H["PostgreSQL Star Schema\n(dw.* via Staging UPSERT)"]
    H --> I["Data Quality & Reconciliation\n(audit.pipeline_runs & reconciliation_logs)"]
    H --> J["Power BI\n(Connected to localhost:5433)"]
    AF["Apache Airflow\n(Orchestration Only)"] -.-> B
    AF -.-> D
    AF -.-> F
    AF -.-> H
    AF -.-> I
```

---

## 2. Key Senior Data Engineering Design Decisions

### Why Airflow Never Runs Data Processing Directly
A common beginner mistake is installing Spark, Pandas, and Java inside the Airflow Scheduler container. In BankFlow:
- **Airflow** (`airflow-webserver`, `airflow-scheduler`) stays lightweight and strictly handles scheduling, task dependencies, retries, and logging.
- **`spark-runner`** runs inside the exact same `bankflow-spark:3.5.3` image as `spark-master` and `spark-worker`, submitting PySpark jobs to `spark://spark-master:7077`.
- **Benefit**: Driver and Workers are 100% guaranteed to share identical Python, Java, PySpark, S3A, and PostgreSQL JDBC JAR versions — eliminating the classic `Python in worker has different version than in driver` failure. In cloud production, this exact pattern maps to Airflow calling AWS EMR, Databricks Jobs API, or Spark-on-Kubernetes.

### Why Pre-Bake Spark Connector JARs?
Downloading `hadoop-aws`, `aws-java-sdk-bundle`, and `postgresql` via `--packages` at runtime slows every Spark job and fails whenever Maven Central is unreachable. BankFlow pre-bakes pinned JAR versions directly into `/opt/spark/jars/` during image build.

### Why Per-Entity Ingestion Watermarks?
Airflow ingests all five entities (`branches`, `customers`, `accounts`, `exchange_rates`, `transactions`) in parallel using a `TaskGroup`. Storing each entity's SHA-256 file state in its own object (`metadata/ingestion_state/<entity>.json`) eliminates write contention and guarantees incremental idempotency.

### Why Quarantine Instead of Silent Drops?
In financial systems, silently dropping bad rows breaks auditability. Every record that fails schema typing, positive-amount validation, domain rules, referential integrity, or primary-key deduplication is routed to `silver/quarantine/<entity>/` with an explicit `quarantine_reason`. This enforces the mathematical invariant:

$$\text{Bronze Row Count} = \text{Silver Row Count} + \text{Quarantine Row Count}$$

### Why Staging Tables + PostgreSQL `ON CONFLICT` Upserts?
Writing directly to PostgreSQL fact/dimension tables with Spark's `mode("overwrite")` drops tables or breaks Foreign Keys and Power BI views, while `mode("append")` creates duplicates on re-runs. BankFlow stages each batch to `stg.*` via JDBC and performs a single atomic transaction merging `stg.*` into `dw.*` using `INSERT ... ON CONFLICT DO UPDATE`, preserving surrogate keys (`branch_key`, `customer_key`, `account_key`) and guaranteeing full idempotency.

---

## 3. Data Warehouse Star Schema (`bankflow_dw`)

```mermaid
erDiagram
    dim_date ||--o{ fact_transactions : date_key
    dim_branch ||--o{ fact_transactions : branch_key
    dim_customer ||--o{ fact_transactions : customer_key
    dim_account ||--o{ fact_transactions : account_key
    dim_transaction_type ||--o{ fact_transactions : transaction_type_key

    dim_customer ||--o{ dim_account : customer_key
    dim_branch ||--o{ dim_account : branch_key

    dim_date ||--o{ fact_daily_transaction_summary : date_key
    dim_branch ||--o{ fact_daily_transaction_summary : branch_key
    dim_transaction_type ||--o{ fact_daily_transaction_summary : transaction_type_key
```

### Schemas Inside `bankflow_dw`
| Schema | Purpose |
| ------ | ------- |
| `dw` | Power BI-ready dimensions (`dim_*`), facts (`fact_*`), Gold analytical tables (`gold_*`), and views (`vw_*`) |
| `stg` | Transient JDBC staging tables overwritten during each batch merge |
| `audit` | Pipeline observability (`audit.pipeline_runs`) and entity-level reconciliation (`audit.reconciliation_logs`) |
