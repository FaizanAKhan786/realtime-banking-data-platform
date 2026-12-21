"""Configuration module for the Real-Time Banking Transaction Processing & CDC Platform."""

from __future__ import annotations

import os
import sys
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

ExecutionMode = Literal["lightweight", "docker"]

SUPPORTED_CURRENCIES: tuple[str, ...] = ("QAR", "AED", "SAR", "INR", "USD", "EUR", "GBP")

TRANSACTION_TYPES: tuple[str, ...] = (
    "deposit",
    "withdrawal",
    "internal_transfer",
    "merchant_payment",
    "card_payment",
    "international_transfer",
    "refund",
    "loan_repayment",
)

TRANSACTION_STATUSES: tuple[str, ...] = (
    "pending",
    "authorized",
    "settled",
    "failed",
    "reversed",
    "refunded",
)

PAYMENT_CHANNELS: tuple[str, ...] = (
    "mobile_app",
    "web_portal",
    "pos_terminal",
    "atm",
    "wire_swift",
    "api_gateway",
    "branch_teller",
)


class Settings(BaseSettings):
    """Typed runtime settings loaded from environment variables and .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    project_name: str = Field(default="realtime-banking-data-platform", alias="PROJECT_NAME")
    environment: str = Field(default="development", alias="ENVIRONMENT")
    execution_mode: ExecutionMode = Field(default="lightweight", alias="EXECUTION_MODE")
    timezone: str = Field(default="UTC", alias="TZ")

    # API & Security
    api_host: str = Field(default="0.0.0.0", alias="API_HOST")
    api_port: int = Field(default=8000, alias="API_PORT")
    frontend_port: int = Field(default=5173, alias="FRONTEND_PORT")
    api_key: str = Field(default="dev-banking-platform-key-change-me", alias="API_KEY")
    rate_limit_per_minute: int = Field(default=120, alias="RATE_LIMIT_PER_MINUTE")
    cors_origins: str = Field(
        default="http://localhost:5173,http://127.0.0.1:5173,http://localhost:3000",
        alias="CORS_ORIGINS",
    )

    # PostgreSQL 16 Operational Database
    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5432, alias="POSTGRES_PORT")
    postgres_db: str = Field(default="banking_oltp", alias="POSTGRES_DB")
    postgres_user: str = Field(default="banking_app", alias="POSTGRES_USER")
    postgres_password: str = Field(default="dev_banking_password", alias="POSTGRES_PASSWORD")
    postgres_replication_user: str = Field(
        default="debezium_rep", alias="POSTGRES_REPLICATION_USER"
    )
    postgres_replication_password: str = Field(
        default="dev_replication_password", alias="POSTGRES_REPLICATION_PASSWORD"
    )

    # Local Lightweight Storage Paths
    local_sqlite_path: Path = Field(
        default=Path("./data/local_db/banking_oltp.sqlite"), alias="LOCAL_SQLITE_PATH"
    )
    local_duckdb_path: Path = Field(
        default=Path("./data/local_db/banking_analytics.duckdb"), alias="LOCAL_DUCKDB_PATH"
    )
    delta_base_path: Path = Field(default=Path("./data/delta"), alias="DELTA_BASE_PATH")
    checkpoint_base_path: Path = Field(
        default=Path("./data/checkpoints"), alias="CHECKPOINT_BASE_PATH"
    )
    quarantine_base_path: Path = Field(
        default=Path("./data/quarantine"), alias="QUARANTINE_BASE_PATH"
    )
    sample_data_path: Path = Field(default=Path("./data/samples"), alias="SAMPLE_DATA_PATH")
    fixtures_path: Path = Field(default=Path("./data/fixtures"), alias="FIXTURES_PATH")

    # Kafka KRaft & Debezium
    kafka_bootstrap_servers: str = Field(default="localhost:9092", alias="KAFKA_BOOTSTRAP_SERVERS")
    schema_registry_url: str = Field(default="http://localhost:8081", alias="SCHEMA_REGISTRY_URL")
    kafka_connect_url: str = Field(default="http://localhost:8083", alias="KAFKA_CONNECT_URL")
    kafka_topic_prefix: str = Field(default="banking.public", alias="KAFKA_TOPIC_PREFIX")
    kafka_serialization_format: Literal["json", "avro"] = Field(
        default="json", alias="KAFKA_SERIALIZATION_FORMAT"
    )
    kafka_fail_on_data_loss: bool = Field(default=True, alias="KAFKA_FAIL_ON_DATA_LOSS")
    kafka_starting_offsets: str = Field(default="earliest", alias="KAFKA_STARTING_OFFSETS")

    # Spark & Java
    spark_app_name: str = Field(default="RealtimeBankingStreamingPlatform", alias="SPARK_APP_NAME")
    spark_master: str = Field(default="local[*]", alias="SPARK_MASTER")
    spark_driver_memory: str = Field(default="2g", alias="SPARK_DRIVER_MEMORY")
    spark_sql_shuffle_partitions: int = Field(default=8, alias="SPARK_SQL_SHUFFLE_PARTITIONS")
    java_home: str = Field(default="", alias="JAVA_HOME")
    hadoop_home: str = Field(default="", alias="HADOOP_HOME")

    # MinIO
    minio_endpoint: str = Field(default="http://localhost:9000", alias="MINIO_ENDPOINT")
    minio_access_key: str = Field(default="minioadmin", alias="MINIO_ACCESS_KEY")
    minio_secret_key: str = Field(default="minioadmin123", alias="MINIO_SECRET_KEY")
    minio_bucket: str = Field(default="banking-lakehouse", alias="MINIO_BUCKET")

    # ClickHouse
    clickhouse_host: str = Field(default="localhost", alias="CLICKHOUSE_HOST")
    clickhouse_port: int = Field(default=8123, alias="CLICKHOUSE_PORT")
    clickhouse_native_port: int = Field(default=9001, alias="CLICKHOUSE_NATIVE_PORT")
    clickhouse_db: str = Field(default="banking_analytics", alias="CLICKHOUSE_DB")
    clickhouse_user: str = Field(default="default", alias="CLICKHOUSE_USER")
    clickhouse_password: str = Field(default="", alias="CLICKHOUSE_PASSWORD")

    # Redis
    redis_host: str = Field(default="localhost", alias="REDIS_HOST")
    redis_port: int = Field(default=6379, alias="REDIS_PORT")
    redis_db: int = Field(default=0, alias="REDIS_DB")
    redis_ttl_seconds: int = Field(default=60, alias="REDIS_TTL_SECONDS")

    # Logging
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")

    @property
    def postgres_dsn(self) -> str:
        """Return SQLAlchemy psycopg3 connection string for PostgreSQL 16."""
        return (
            f"postgresql+psycopg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def sqlite_dsn(self) -> str:
        """Return SQLAlchemy SQLite connection string for lightweight local mode."""
        self.local_sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        return f"sqlite:///{self.local_sqlite_path.resolve().as_posix()}"

    @property
    def active_oltp_dsn(self) -> str:
        """Return PostgreSQL DSN in docker mode or SQLite DSN in lightweight mode."""
        if self.execution_mode == "docker":
            return self.postgres_dsn
        return self.sqlite_dsn

    @property
    def cors_origin_list(self) -> list[str]:
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

    def configure_spark_env(self) -> None:
        """Export JAVA_HOME, HADOOP_HOME, PYSPARK_PYTHON, and SPARK_LOCAL_IP on Windows/Linux."""
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        local_programs = Path.home() / "AppData" / "Local" / "Programs"
        java_dir = Path(self.java_home) if self.java_home else local_programs / "jdk-17"
        hadoop_dir = Path(self.hadoop_home) if self.hadoop_home else local_programs / "hadoop-3.3.6"
        if java_dir.exists():
            os.environ.setdefault("JAVA_HOME", str(java_dir))
        if hadoop_dir.exists():
            os.environ.setdefault("HADOOP_HOME", str(hadoop_dir))
            hadoop_bin = str(hadoop_dir / "bin")
            if hadoop_bin not in os.environ.get("PATH", ""):
                os.environ["PATH"] = f"{hadoop_bin}{os.pathsep}{os.environ.get('PATH', '')}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached validated Settings instance."""
    return Settings()
