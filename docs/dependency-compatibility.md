# Dependency Compatibility Matrix

This document records the exact, mutually compatible versions selected and pinned for the **Real-Time Banking Transaction Processing & CDC Platform**.

| Component | Pinned Version | Compatibility Notes |
| --- | --- | --- |
| **Python** | `3.11+` (tested on `3.12.0` locally, `3.11` & `3.12` in CI) | Supported by PySpark 3.5.3, Pydantic 2.10.3, FastAPI 0.115.6, SQLAlchemy 2.0.36 |
| **Java (JDK)** | `OpenJDK 17` (`17.0.21.1` Temurin locally) | Required by Spark 3.5.x (`--add-opens` handled automatically by PySpark 3.5.3 on Java 17) |
| **Scala** | `2.12.18` (Spark 3.5.3 default) | Must match `delta-spark_2.12` and `spark-sql-kafka-0-10_2.12` |
| **Apache Spark** | `pyspark==3.5.3` | Paired with Hadoop 3.3.6 (`winutils.exe` on Windows) |
| **Delta Lake** | `delta-spark==3.2.1` | Official Delta 3.2.x release targeting Spark `3.5.x` on Scala `2.12` |
| **Apache Kafka** | `3.8.0` (KRaft mode) / `cp-kafka:7.7.1` | Native KRaft metadata quorum without ZooKeeper; matches `spark-sql-kafka-0-10_2.12:3.5.3` |
| **Confluent Schema Registry** | `7.7.1` | Avro `1.11.x` wire format compatible with `fastavro==1.9.7` & `confluent-kafka==2.6.1` |
| **Debezium PostgreSQL Connector** | `2.7.3.Final` | Tested against PostgreSQL 16 `pgoutput` logical decoding plugin and Kafka Connect 3.7/3.8 |
| **PostgreSQL** | `16` (`postgres:16-alpine`) | `wal_level=logical`, native range partitioning, `pg_stat_statements` |
| **SQLAlchemy / Alembic** | `2.0.36` / `1.14.0` | Paired with `psycopg[binary]==3.2.3` (`psycopg3`) |
| **ClickHouse** | `24.8-alpine` / `clickhouse-connect==0.8.6` | `ReplacingMergeTree`, `SummingMergeTree`, Materialized Views |
| **Redis** | `7.4-alpine` / `redis==5.2.0` | Cache-aside TTL + pattern invalidation + hit/miss metrics |
| **MinIO** | `RELEASE.2024-10-13T13-34-11Z` | S3A endpoint compatible with `hadoop-aws:3.3.4` and `boto3==1.35.71` |
| **Apache Airflow** | `2.10.3-python3.11` | Batch reconciliation, DQ sweeps, Delta compaction, DLQ replay |
| **FastAPI / Uvicorn / Pydantic** | `0.115.6` / `0.32.1` / `2.10.3` | Async REST + WebSocket/SSE + Prometheus `/metrics` |
| **React / TypeScript / Vite** | `18.3.1` / `5.6.3` / `6.0.3` | Paired with Tailwind CSS `3.4.15`, Recharts `2.14.1`, Lucide React `0.468.0` |
| **DuckDB (Lightweight Mode)** | `1.1.3` | Local OLAP SQL execution & benchmark parity when ClickHouse container is absent |

## Spark-Delta-Kafka Maven Coordinates
When running Spark with Delta Lake and Kafka packages:
- `io.delta:delta-spark_2.12:3.2.1`
- `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`
- `org.apache.spark:spark-avro_2.12:3.5.3`
- `org.apache.hadoop:hadoop-aws:3.3.4` (for MinIO S3A in Full Docker Mode)
