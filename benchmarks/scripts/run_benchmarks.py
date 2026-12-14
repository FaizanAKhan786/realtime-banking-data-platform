"""Reproducible multi-scale benchmarking suite (10K, 100K, 1M) with genuine psutil/percentile metrics."""

from __future__ import annotations

import argparse
import csv
import importlib.metadata
import json
import os
import platform
import shutil
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import matplotlib
import psutil

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from analytics.query_runner import benchmark_query_optimization
from config.settings import get_settings
from generators.engine import BankingDataGenerator
from generators.profiles import resolve_profile
from generators.stream import run_stream
from quality.framework import DataQualityEngine
from quality.reconciliation import reconcile_oltp_vs_analytical
from spark_jobs.session import build_spark_session
from spark_jobs.streaming.pipeline import process_cdc_microbatch, run_streaming_pipeline
from spark_jobs.transformations.cdc_processor import parse_cdc_envelopes
from storage.local_analytics import LocalAnalyticalStore
from storage.redis.cache import AnalyticsCache


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    k = int(round((pct / 100.0) * (len(sorted_vals) - 1)))
    return round(sorted_vals[k], 3)


def _dir_size_mb(path: Path) -> float:
    if not path.exists():
        return 0.0
    total = sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
    return round(total / (1024 * 1024), 2)


def run_benchmark_suite(
    scales: list[int],
    run_spark: bool = True,
    seed: int = 42,
    query_repetitions: int = 100,
) -> dict[str, Any]:
    """Execute reproducible benchmarks across requested transaction volumes."""
    settings = get_settings()
    proc = psutil.Process()
    results_dir = Path("benchmarks/results").resolve()
    results_dir.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, Any]] = []

    for count in scales:
        psutil.cpu_percent(interval=None)
        profile = resolve_profile(transactions=count)
        gen_dir = Path(f"data/generated/bench_{count}").resolve()
        gen = BankingDataGenerator(profile=profile, seed=seed)
        gen_manifest = gen.generate_to_files(
            output_dir=gen_dir, chunk_size=50_000, inject_anomalies=True
        )

        # DuckDB Warehouse Load + OLAP Benchmark
        bench_duck = Path(f"data/local_db/bench_{count}.duckdb").resolve()
        if bench_duck.exists():
            bench_duck.unlink()
        store = LocalAnalyticalStore(db_path=bench_duck)
        t_load0 = time.perf_counter()
        store.load_from_dataset_dir(gen_dir)
        load_sec = round(time.perf_counter() - t_load0, 3)

        # Query optimization benchmark (raw scan vs pre-aggregated summary)
        q_opt = benchmark_query_optimization(db_path=bench_duck)[0]

        # Cached vs Uncached Analytics Latency (measured P50 / P95 / P99 over N repetitions)
        cache = AnalyticsCache(settings=settings)
        cache.invalidate_prefix("bench:")
        uncached_ms: list[float] = []
        cached_ms: list[float] = []
        for i in range(query_repetitions):
            t0 = time.perf_counter()
            val = store.query_dicts(
                "SELECT currency, COUNT(*) AS cnt, SUM(CAST(usd_equivalent_amount AS DOUBLE)) AS usd "
                "FROM transactions GROUP BY currency"
            )
            uncached_ms.append((time.perf_counter() - t0) * 1000.0)
            if i == 0:
                cache.set_json(f"bench:{count}", val, ttl=120)
            t1 = time.perf_counter()
            _ = cache.get_json(f"bench:{count}")
            cached_ms.append((time.perf_counter() - t1) * 1000.0)

        uncached_ms.sort()
        cached_ms.sort()

        # Data Quality (52 rules) & Reconciliation Timing
        dq_engine = DataQualityEngine(
            db_path=bench_duck, quarantine_dir=Path(f"data/quarantine/bench_{count}")
        )
        t_dq0 = time.perf_counter()
        dq_rep = dq_engine.run_all_rules()
        dq_sec = round(time.perf_counter() - t_dq0, 3)
        recon = reconcile_oltp_vs_analytical(duckdb_path=bench_duck)

        cpu_pct = round(psutil.cpu_percent(interval=None), 2)
        rss_mb = round(proc.memory_info().rss / (1024 * 1024), 2)
        disk_mb = round(_dir_size_mb(gen_dir) + (bench_duck.stat().st_size / (1024 * 1024)), 2)

        rows.append(
            {
                "transactions": count,
                "seed": seed,
                "generation_seconds": gen_manifest["elapsed_seconds"],
                "generation_eps": gen_manifest["records_per_second"],
                "olap_load_seconds": load_sec,
                "raw_query_ms": q_opt["raw_elapsed_ms"],
                "optimized_query_ms": q_opt["optimized_elapsed_ms"],
                "query_speedup_x": q_opt["speedup_factor"],
                "query_sample_count": query_repetitions,
                "uncached_p50_ms": _percentile(uncached_ms, 50),
                "uncached_p95_ms": _percentile(uncached_ms, 95),
                "uncached_p99_ms": _percentile(uncached_ms, 99),
                "cached_p50_ms": _percentile(cached_ms, 50),
                "cached_p95_ms": _percentile(cached_ms, 95),
                "cached_p99_ms": _percentile(cached_ms, 99),
                "dq_rules_evaluated": dq_rep["rules_evaluated"],
                "dq_violations_detected": dq_rep["total_violations"],
                "dq_score_pct": dq_rep["overall_score_pct"],
                "dq_seconds": dq_sec,
                "reconciliation_status": recon["status"],
                "reconciliation_usd_discrepancy": recon["usd_discrepancy"],
                "cpu_percent": cpu_pct,
                "process_rss_mb": rss_mb,
                "storage_disk_mb": disk_mb,
            }
        )

    # Stream + Spark Structured Streaming Micro-batch Benchmark (cold vs warm separated)
    stream_dir = Path("data/fixtures/bench_stream").resolve()
    stream_dir.mkdir(parents=True, exist_ok=True)
    stream_file = stream_dir / "events.jsonl"
    stream_res = run_stream(rate=5000, duration=1, mode="local", seed=seed, output_file=stream_file)

    spark_cold_eps = 0.0
    spark_warm_eps = 0.0
    spark_cold_ms = 0.0
    spark_warm_ms = 0.0
    dlq_events = 0
    if run_spark:
        # Cold run: includes JVM + Delta extension startup + fresh checkpoint streaming pass
        cold_tmp = Path("data/fixtures/bench_spark_cold").resolve()
        if cold_tmp.exists():
            shutil.rmtree(cold_tmp, ignore_errors=True)
        cold_settings = settings.model_copy(
            update={
                "delta_base_path": cold_tmp / "delta",
                "checkpoint_base_path": cold_tmp / "checkpoints",
                "quarantine_base_path": cold_tmp / "quarantine",
            }
        )
        t_sp0 = time.perf_counter()
        sp_stats = run_streaming_pipeline(
            source_mode="file", input_dir=stream_dir, once=True, settings=cold_settings
        )
        sp_cold_elapsed = max(time.perf_counter() - t_sp0, 0.001)
        merged = sp_stats.get("silver_records_merged", 0)
        spark_cold_eps = round(merged / sp_cold_elapsed, 2)
        spark_cold_ms = round(sp_cold_elapsed * 1000.0, 2)
        dlq_events = sp_stats.get("dlq_records", 0)
        shutil.rmtree(cold_tmp, ignore_errors=True)

        # Warm micro-batch pass (reusing initialized SparkSession over isolated temp Delta dir)
        warm_tmp = Path("data/fixtures/bench_spark_warm").resolve()
        if warm_tmp.exists():
            shutil.rmtree(warm_tmp, ignore_errors=True)
        warm_tmp.mkdir(parents=True, exist_ok=True)
        spark = build_spark_session(app_name="WarmMicroBatchBench", settings=settings)
        try:
            raw_df = spark.read.text(str(stream_file)).withColumnRenamed("value", "raw_json")
            parsed_df = parse_cdc_envelopes(raw_df, json_col="raw_json")
            # Warmup schema registration + count
            parsed_df.cache()
            _ = parsed_df.count()
            t_warm0 = time.perf_counter()
            warm_stats = process_cdc_microbatch(
                spark=spark,
                batch_df=parsed_df,
                batch_id=1,
                bronze_path=warm_tmp / "bronze",
                silver_path=warm_tmp / "silver",
                dlq_path=warm_tmp / "dlq",
                gold_hourly_path=warm_tmp / "gold_h",
                gold_channel_path=warm_tmp / "gold_c",
            )
            sp_warm_elapsed = max(time.perf_counter() - t_warm0, 0.001)
            spark_warm_eps = round(warm_stats["silver_records_merged"] / sp_warm_elapsed, 2)
            spark_warm_ms = round(sp_warm_elapsed * 1000.0, 2)
        finally:
            spark.stop()
            shutil.rmtree(warm_tmp, ignore_errors=True)

    # Write CSV & JSON artifacts
    csv_path = results_dir / "benchmark_results.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    versions = {}
    for pkg in ("pyspark", "delta-spark", "duckdb", "dbt-core", "psutil", "fastapi"):
        try:
            versions[pkg] = importlib.metadata.version(pkg)
        except Exception:
            versions[pkg] = "unavailable"

    summary = {
        "executed_at": datetime.now(UTC).isoformat(),
        "seed": seed,
        "measurement_boundary": (
            "Local Windows single-node execution; Spark cold run includes JVM startup + "
            "Delta 3.2.1 classloading, while Spark warm run measures pure micro-batch execution."
        ),
        "hardware": {
            "platform": platform.platform(),
            "processor": platform.processor(),
            "cpu_logical_cores": os.cpu_count(),
            "ram_total_gb": round(psutil.virtual_memory().total / (1024**3), 2),
            "python": platform.python_version(),
        },
        "dependency_versions": versions,
        "stream_eps": stream_res["achieved_eps"],
        "spark_throughput_eps": spark_cold_eps,
        "spark_warm_throughput_eps": spark_warm_eps,
        "micro_batch_duration_ms": spark_cold_ms,
        "warm_micro_batch_duration_ms": spark_warm_ms,
        "p50_latency_ms": rows[-1]["uncached_p50_ms"],
        "p95_latency_ms": rows[-1]["uncached_p95_ms"],
        "p99_latency_ms": rows[-1]["uncached_p99_ms"],
        "dlq_events": dlq_events,
        "scales": rows,
        "estimated_cloud_cost_assumptions_not_measured": {
            "disclaimer": "Modeled AWS unit estimates ONLY; not measured against live billed AWS accounts.",
            "assumptions": "me-central-1 EMR Serverless 4 vCPU + S3 Standard + MSK Serverless baseline",
            "estimated_usd_per_1m_events": 0.42,
        },
    }
    (results_dir / "latest_benchmark.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )

    # Generate performance chart
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    labels = [f"{r['transactions']:,}" for r in rows]
    axes[0].bar(labels, [r["generation_eps"] for r in rows], color="#4f46e5")
    axes[0].set_title("Synthetic Generation Throughput (Events/sec)")
    axes[0].set_ylabel("Events / sec")

    x = range(len(rows))
    axes[1].bar(
        [i - 0.18 for i in x],
        [r["raw_query_ms"] for r in rows],
        width=0.36,
        label="Raw Scan (ms)",
        color="#dc2626",
    )
    axes[1].bar(
        [i + 0.18 for i in x],
        [r["optimized_query_ms"] for r in rows],
        width=0.36,
        label="Pre-Aggregated (ms)",
        color="#059669",
    )
    axes[1].set_xticks(list(x))
    axes[1].set_xticklabels(labels)
    axes[1].set_title("OLAP Query Latency: Raw vs Pre-Aggregated")
    axes[1].set_ylabel("Milliseconds")
    axes[1].legend()

    plt.tight_layout()
    chart_path = results_dir / "benchmark_chart.png"
    plt.savefig(chart_path, dpi=150)
    plt.close(fig)

    return summary


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.scripts.run_benchmarks")
    parser.add_argument("--scales", nargs="+", type=int, default=[10_000, 100_000, 1_000_000])
    parser.add_argument("--skip-spark", action="store_true")
    args = parser.parse_args()
    out = run_benchmark_suite(scales=args.scales, run_spark=not args.skip_spark)
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
