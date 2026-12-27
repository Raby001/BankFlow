"""
BankFlow Central Settings
-------------------------
Reads all runtime configuration from environment variables (injected via Docker Compose / .env).
Never hardcode credentials or environment-specific URLs in source files.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class MinIOSettings:
    endpoint: str
    access_key: str
    secret_key: str
    bucket: str
    region: str = "us-east-1"

    def s3a_path(self, key: str) -> str:
        clean_key = key.lstrip("/")
        return f"s3a://{self.bucket}/{clean_key}"


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    database: str
    user: str
    password: str

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"

    @property
    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.database} "
            f"user={self.user} password={self.password}"
        )


@dataclass(frozen=True)
class SparkSettings:
    master_url: str
    driver_memory: str
    executor_memory: str
    runner_url: str


@dataclass(frozen=True)
class GenerationSettings:
    landing_dir: Path
    num_branches: int
    num_customers: int
    num_accounts: int
    num_transactions: int
    dirty_record_rate: float


@dataclass(frozen=True)
class Settings:
    env: str
    minio: MinIOSettings
    warehouse_db: PostgresSettings
    spark: SparkSettings
    generation: GenerationSettings


def _require_env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None or value == "":
        raise RuntimeError(
            f"Required environment variable '{name}' is not set. "
            "Check your .env file and docker-compose.yml."
        )
    return value


def get_settings() -> Settings:
    """Load validated settings from environment variables."""
    return Settings(
        env=os.getenv("BANKFLOW_ENV", "development"),
        minio=MinIOSettings(
            endpoint=_require_env("MINIO_ENDPOINT", "http://minio:9000"),
            access_key=_require_env("MINIO_ROOT_USER"),
            secret_key=_require_env("MINIO_ROOT_PASSWORD"),
            bucket=_require_env("MINIO_BUCKET", "bankflow"),
        ),
        warehouse_db=PostgresSettings(
            host=_require_env("POSTGRES_HOST", "postgres"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            database=_require_env("WAREHOUSE_DB_NAME", "bankflow_dw"),
            user=_require_env("WAREHOUSE_DB_USER"),
            password=_require_env("WAREHOUSE_DB_PASSWORD"),
        ),
        spark=SparkSettings(
            master_url=os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
            driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "768m"),
            executor_memory=os.getenv("SPARK_EXECUTOR_MEMORY", "1024m"),
            runner_url=os.getenv("SPARK_RUNNER_URL", "http://spark-runner:8888"),
        ),
        generation=GenerationSettings(
            landing_dir=Path(os.getenv("LANDING_ZONE_DIR", "/opt/bankflow/data/landing")),
            num_branches=int(os.getenv("BANKFLOW_NUM_BRANCHES", "12")),
            num_customers=int(os.getenv("BANKFLOW_NUM_CUSTOMERS", "250")),
            num_accounts=int(os.getenv("BANKFLOW_NUM_ACCOUNTS", "400")),
            num_transactions=int(os.getenv("BANKFLOW_NUM_TRANSACTIONS", "2500")),
            dirty_record_rate=float(os.getenv("BANKFLOW_DIRTY_RECORD_RATE", "0.04")),
        ),
    )


# Supported domain constants shared across ingestion and PySpark validation
VALID_TRANSACTION_TYPES = ("deposit", "withdrawal", "transfer", "payment")
VALID_ACCOUNT_TYPES = ("checking", "savings", "business", "credit")
VALID_ACCOUNT_STATUSES = ("active", "inactive", "frozen", "closed")
VALID_CURRENCIES = ("USD", "EUR", "GBP", "CAD", "JPY", "SGD")
VALID_CHANNELS = ("mobile_app", "web_banking", "atm", "branch_teller", "wire")
VALID_TRANSACTION_STATUSES = ("completed", "pending", "reversed")
