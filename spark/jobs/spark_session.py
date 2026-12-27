"""
Shared PySpark Session Builder
------------------------------
Configures Spark for MinIO (S3A) and PostgreSQL JDBC access using settings
loaded from environment variables.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from config.settings import Settings, get_settings


def build_spark_session(
    app_name: str,
    settings: Settings | None = None,
    master: str | None = None,
) -> SparkSession:
    """Create a SparkSession configured for BankFlow's MinIO S3A Data Lake."""
    cfg = settings or get_settings()

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", cfg.minio.endpoint)
        .config("spark.hadoop.fs.s3a.access.key", cfg.minio.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", cfg.minio.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )

    if master:
        builder = builder.master(master)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
