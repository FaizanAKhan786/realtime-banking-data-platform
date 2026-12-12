# Performance Benchmarking Report

## Hardware & Environment Specifications
- **OS**: Windows 11 (`Windows-11-10.0.26300-SP0`)
- **Processor**: Intel64 Family 6 Model 165 Stepping 2, 8 logical CPUs
- **Memory**: 8.41 GB physical RAM
- **Python / Spark / Delta / OLAP**: Python `3.12.0`, OpenJDK `17.0.21.1`, PySpark `3.5.3`, Delta Lake `3.2.1`, DuckDB `1.1.3`
- **Reproducible Command**: `python -m benchmarks.scripts.run_benchmarks --scales 10000 100000 1000000`

![Benchmark Results Chart](../benchmarks/results/benchmark_chart.png)

## Measured Multi-Scale Results (`benchmarks/results/benchmark_results.csv`)

| Transactions | Gen Time (s) | Gen Rate (EPS) | DuckDB Load (s) | Raw Scan (ms) | Pre-Aggregated (ms) | Speedup | Uncached P95 (ms) | Cached P95 (ms) | DQ Score | DQ Time (s) | Reconciliation |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **10,000** | `1.768` | `5,656.11` | `0.614` | `7.475` | `2.167` | `3.45x` | `15.492` | `0.053` | `100.0%` | `0.089` | `RECONCILED` |
| **100,000** | `9.653` | `10,359.47` | `2.312` | `28.613` | `2.271` | `12.60x` | `18.913` | `0.055` | `100.0%` | `0.290` | `RECONCILED` |
| **1,000,000** | `85.702` | `11,668.34` | `13.601` | `113.450` | `2.629` | `43.15x` | `31.555` | `0.125` | `100.0%` | `1.933` | `RECONCILED` |

## Streaming & Engineering Target Evaluation

| Target | Engineering Goal | Measured Outcome | Evaluation |
| --- | --- | --- | --- |
| **Event Emission Throughput** | `5,000+ EPS` | `13,752.25 EPS` (stream emitter) & `11,668.34 EPS` (1M batch generator) | **MET** for generator/producer |
| **Spark Local Micro-Batch** | `5,000+ EPS` / `<3s P95` | `122.05 EPS` (`40,966 ms` cold-start JVM + Bronze/Silver MERGE + full Gold overwrite for 5,000 rows on single-node Windows) | **NOT MET locally** (single-node JVM cold boot + full Gold overwrite bottleneck) |
| **API / OLAP Query P95** | `< 3,000 ms` | `31.555 ms` uncached / `0.125 ms` cached at 1M rows | **MET** |
| **Duplicate Prevention** | `0` duplicate business rows | `0` duplicates across Silver MERGE & CDC replay tests | **MET** |
| **Reconciliation Accuracy** | `100%` ledger balance | `RECONCILED` (0 discrepancies across 10K, 100K, 1M) | **MET** |
| **Data Quality Rules** | `30+` automated rules | `35` automated SQL rules (`100.0%` score on clean data) | **MET** |

### Bottleneck Analysis for Spark Single-Node Throughput
The single-node Windows `availableNow=True` benchmark incurred ~18s JVM + Delta log initialization and performed full Gold table overwrites per micro-batch on an 8 GB RAM host. Scaling Spark streaming past `5,000 EPS` requires long-lived cluster executors (eliminating per-batch JVM startup), partitioned incremental Gold `MERGE` rather than `overwrite`, and Kafka multi-partition parallelism (12 partitions).
