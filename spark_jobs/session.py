"""SparkSession factory configured with Delta Lake 3.2.1 and Windows/MinIO compatibility."""

from __future__ import annotations

from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from config.settings import Settings, get_settings

LOCAL_DELTA_JARS = (
    "io.delta_delta-spark_2.12-3.2.1.jar",
    "io.delta_delta-storage-3.2.1.jar",
    "org.antlr_antlr4-runtime-4.9.3.jar",
)


def _find_cached_delta_jars() -> list[Path]:
    ivy_jars_dir = Path.home() / ".ivy2" / "jars"
    if not ivy_jars_dir.exists():
        return []
    found = [ivy_jars_dir / name for name in LOCAL_DELTA_JARS if (ivy_jars_dir / name).exists()]
    return found if len(found) == len(LOCAL_DELTA_JARS) else []


def build_spark_session(
    app_name: str | None = None,
    settings: Settings | None = None,
    enable_kafka: bool = False,
    enable_s3: bool = False,
) -> SparkSession:
    """Create and return a configured PySpark + Delta Lake SparkSession."""
    cfg = settings or get_settings()
    cfg.configure_spark_env()

    builder = (
        SparkSession.builder.appName(app_name or cfg.spark_app_name)
        .master(cfg.spark_master)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.memory", cfg.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", str(cfg.spark_sql_shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.ui.enabled", "false")
    )

    extra_packages: list[str] = []
    if enable_kafka:
        extra_packages.append("org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
        extra_packages.append("org.apache.spark:spark-avro_2.12:3.5.3")
    if enable_s3:
        extra_packages.append("org.apache.hadoop:hadoop-aws:3.3.4")
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", cfg.minio_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", cfg.minio_access_key)
            .config("spark.hadoop.fs.s3a.secret.key", cfg.minio_secret_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )

    cached_jars = _find_cached_delta_jars() if not extra_packages else []
    if cached_jars:
        builder = builder.config("spark.jars", ",".join(str(p) for p in cached_jars))
        spark = builder.getOrCreate()
    else:
        spark = configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark
