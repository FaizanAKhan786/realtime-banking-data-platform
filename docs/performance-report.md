# Performance Benchmarking Report

## Hardware, Dependency Versions & Measurement Boundaries
- **OS**: `Windows-11-10.0.26300-SP0` (single-node local verification)
- **Processor**: `Intel64 Family 6 Model 165 Stepping 2, GenuineIntel` (8 logical cores)
- **Memory**: `7.84 GB` physical RAM (`8.41 GB` nominal)
- **Dependency Versions**: Python `3.12.0`, OpenJDK `17`, PySpark `3.5.3`, Delta Lake `3.2.1`, DuckDB `1.1.3`, `dbt-core` `1.8.9`, FastAPI `0.115.6`, `psutil` `6.1.0`
- **Deterministic Seed**: `seed=42` (`100` query timing repetitions per scale)
- **Measurement Boundary**: Local single-node execution; Spark **cold start** includes JVM boot + Delta 3.2.1 JAR classloading (`79.61s` / `62.81 EPS` on 5,000 events), whereas Spark **warm micro-batch** reuses an initialized `SparkSession` (`30.98s` / `161.4 EPS`). Reproducible command: `python -m benchmarks.scripts.run_benchmarks --scales 10000 100000 1000000`.

![Benchmark Results Chart](../benchmarks/results/benchmark_chart.png)

## Measured Multi-Scale Results (`benchmarks/results/benchmark_results.csv`)

| Transactions | Gen Time (s) | Gen EPS | DuckDB Load (s) | Raw Scan (ms) | Pre-Aggregated (ms) | Speedup | Uncached P50 / P95 / P99 (ms) | Cached P50 / P95 / P99 (ms) | DQ Score (52 Rules) | CPU % / Peak RSS MB / Disk MB | Reconciliation |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **10,000** | `2.568` | `3,894.08` | `0.826` | `18.605` | `4.058` | `4.58x` | `15.481` / `18.911` / `21.745` | `0.053` / `0.091` / `0.119` | `100.0%` (`0.17s`) | `52.0%` / `228.4` / `16.5` | `RECONCILED` (`$0.0000`) |
| **100,000** | `12.164` | `8,220.98` | `2.806` | `30.973` | `2.679` | `11.56x` | `20.596` / `35.518` / `41.193` | `0.047` / `0.094` / `0.135` | `100.0%` (`0.893s`) | `56.0%` / `277.8` / `101.4` | `RECONCILED` (`$0.0000`) |
| **1,000,000** | `93.240` | `10,725.01` | `506.932` | `351.899` | `8.572` | `41.05x` | `72.148` / `224.272` / `433.035` | `0.099` / `0.331` / `0.957` | `100.0%` (`4.327s`) | `62.9%` / `208.4` / `993.1` | `RECONCILED` (`$0.0000`) |

## Engineering Targets vs Measured Evidence

| Target | Goal | Measured Evidence | Evaluation |
| --- | --- | --- | --- |
| **Event Generation Rate** | `5,000+ EPS` | `5,724.94 EPS` (stream emitter) & `10,725.01 EPS` (1M batch Parquet writer) | **MET** (generator) |
| **Spark Local Micro-Batch** | `5,000+ EPS` / `<3s P95` | `62.81 EPS` cold / `161.4 EPS` warm (5,000 rows on single-node Windows 7.84 GB RAM) | **NOT MET locally** (JVM startup + local Delta `MERGE` + full Gold overwrite overhead) |
| **API / OLAP Query P95** | `< 3,000 ms` | `224.272 ms` uncached (`P99 433.035 ms`) / `0.331 ms` cached at 1M rows | **MET** |
| **Duplicate Prevention** | `0` duplicate business keys | `0` duplicates after crash-between-Bronze-and-Silver & Bronze replay | **MET** |
| **Reconciliation Accuracy** | `100%` ledger parity | `RECONCILED` (`$0.0000` discrepancy across 10K, 100K, 1M) | **MET** |
| **Automated Quality Checks** | `50+` checks | `52` SQL rules (`100.0%` clean pass) + `37` dbt data tests | **MET** |

### Modeled AWS Cost Estimate (Separated from Measured Results)
- **Estimated AWS Unit Cost (NOT measured on live AWS)**: Modeled baseline on `me-central-1` EMR Serverless + S3 Standard + MSK Serverless estimates `~$0.42 per 1M events` (see [cost-and-cleanup.md](cost-and-cleanup.md)). Live Redshift/EMR billing tests require authorized cloud credentials.
