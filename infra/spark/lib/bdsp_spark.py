"""Shared SparkSession factory for every project job.

Usage in a job:
    from bdsp_spark import get_spark
    spark = get_spark("parse-events")
    df = spark.read.json("s3a://raw/gharchive/2024/01/01/")
    df.writeTo("lake.curated.events").append()

Two ways to reach object storage are configured:
  * s3a://bucket/path       -> Hadoop S3A, for reading/writing plain files (raw .json.gz, Parquet experiments)
  * Iceberg catalog `lake`  -> tables stored under s3://warehouse/, metadata pointers in Postgres (JDBC catalog)

All endpoints/credentials come from environment variables so the same job runs on the cluster
(values injected from K8s Secrets) and on a laptop (export them, port-forward MinIO/Postgres).
"""
import os

from pyspark.sql import SparkSession


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"Missing required environment variable {name}")
    return value


def get_spark(app_name: str, catalog: str = "lake") -> SparkSession:
    s3_endpoint = _env("S3_ENDPOINT", "http://minio.bdsp.svc.cluster.local:9000")
    access_key = _env("AWS_ACCESS_KEY_ID")
    secret_key = _env("AWS_SECRET_ACCESS_KEY")
    region = _env("AWS_REGION", "us-east-1")
    os.environ.setdefault("AWS_REGION", region)

    pg_url = _env("ICEBERG_JDBC_URL", "jdbc:postgresql://postgres.bdsp.svc.cluster.local:5432/iceberg")
    pg_user = _env("ICEBERG_JDBC_USER")
    pg_password = _env("ICEBERG_JDBC_PASSWORD")
    warehouse = _env("ICEBERG_WAREHOUSE", "s3://warehouse/")

    cat = f"spark.sql.catalog.{catalog}"
    builder = (
        SparkSession.builder.appName(app_name)
        # --- Iceberg ---
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{cat}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config(f"{cat}.uri", pg_url)
        .config(f"{cat}.jdbc.user", pg_user)
        .config(f"{cat}.jdbc.password", pg_password)
        .config(f"{cat}.warehouse", warehouse)
        # V1 adds view support to the catalog tables (auto-migrates a V0 database); Trino needs it to list tables
        .config(f"{cat}.jdbc.schema-version", "V1")
        .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{cat}.s3.endpoint", s3_endpoint)
        .config(f"{cat}.s3.path-style-access", "true")
        .config(f"{cat}.s3.access-key-id", access_key)
        .config(f"{cat}.s3.secret-access-key", secret_key)
        .config(f"{cat}.client.region", region)
        # --- S3A for plain files ---
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(s3_endpoint.startswith("https")).lower())
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # --- sensible defaults ---
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
    )
    return builder.getOrCreate()
