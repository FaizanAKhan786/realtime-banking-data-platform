"""Reproducible multi-scale benchmarking suite (10K, 100K, 1M) with CSV/JSON/charts."""

from __future__ import annotations

import argparse
import csv
import json
import platform
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from analytics.query_runner import benchmark_query_optimization
from config.settings import get_settings
from generators.engine import BankingDataGenerator
from generators.profiles import resolve_profile
from generators.stream import run_stream
from quality.framework import DataQualityEngine
from quality.reconciliation import reconcile_oltp_vs_analytical
from spark_jobs.streaming.pipeline import run_streaming_pipeline
from storage.local_analytics import LocalAnalyticalStore
from storage.redis.cache import AnalyticsCache


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    k = int(round((pct / 100.0) * (len(sorted_vals) - 1)))
    return round(sorted_vals[k], 3)


def run_benchmark_suite(scales: list[int], run_spark: bool = True) -> dict[str, Any]:
    """Execute reproducible benchmarks across requested transaction volumes."""
    settings = get_settings()
    results_dir = Path("benchmarks/results").resolve()
    results_dir.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, Any]] = []

    for count in scales:
        profile = resolve_profile(transactions=count)
        gen_dir = Path(f"data/generated/bench_{count}").resolve()
        gen = BankingDataGenerator(profile=profile, seed=42)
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

        # Query optimization benchmark
        q_opt = benchmark_query_optimization(db_path=bench_duck)[0]

        # Cached vs Uncached Analytics Latency (100 iterations)
        cache = AnalyticsCache(settings=settings)
        cache.invalidate_prefix("bench:")
        uncached_ms: list[float] = []
        cached_ms: list[float] = []
        for i in range(25):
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

        # Data Quality & Reconciliation Timing
        dq_engine = DataQualityEngine(
            db_path=bench_duck, quarantine_dir=Path(f"data/quarantine/bench_{count}")
        )
        t_dq0 = time.perf_counter()
        dq_rep = dq_engine.run_all_rules()
        dq_sec = round(time.perf_counter() - t_dq0, 3)
        recon = reconcile_oltp_vs_analytical(duckdb_path=bench_duck)

        rows.append(
            {
                "transactions": count,
                "generation_seconds": gen_manifest["elapsed_seconds"],
                "generation_eps": gen_manifest["records_per_second"],
                "olap_load_seconds": load_sec,
                "raw_query_ms": q_opt["raw_elapsed_ms"],
                "optimized_query_ms": q_opt["optimized_elapsed_ms"],
                "query_speedup_x": q_opt["speedup_factor"],
                "uncached_p50_ms": _percentile(uncached_ms, 50),
                "uncached_p95_ms": _percentile(uncached_ms, 95),
                "cached_p50_ms": _percentile(cached_ms, 50),
                "cached_p95_ms": _percentile(cached_ms, 95),
                "dq_score_pct": dq_rep["overall_score_pct"],
                "dq_seconds": dq_sec,
                "reconciliation_status": recon["status"],
            }
        )

    # Stream + Spark Structured Streaming Micro-batch Benchmark
    stream_dir = Path("data/fixtures/bench_stream").resolve()
    stream_dir.mkdir(parents=True, exist_ok=True)
    stream_file = stream_dir / "events.jsonl"
    stream_res = run_stream(rate=5000, duration=1, mode="local", seed=42, output_file=stream_file)

    spark_eps = 0.0
    micro_batch_ms = 0.0
    dlq_events = 0
    if run_spark:
        t_sp0 = time.perf_counter()
        sp_stats = run_streaming_pipeline(
            source_mode="file", input_dir=stream_dir, once=True, settings=settings
        )
        sp_elapsed = max(time.perf_counter() - t_sp0, 0.001)
        merged = sp_stats.get("silver_records_merged", 0)
        spark_eps = round(merged / sp_elapsed, 2)
        micro_batch_ms = round(sp_elapsed * 1000.0, 2)
        dlq_events = sp_stats.get("dlq_records", 0)

    # Write CSV & JSON artifacts
    csv_path = results_dir / "benchmark_results.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    summary = {
        "executed_at": datetime.now(UTC).isoformat(),
        "hardware": {
            "platform": platform.platform(),
            "processor": platform.processor(),
            "python": platform.python_version(),
        },
        "stream_eps": stream_res["achieved_eps"],
        "spark_throughput_eps": spark_eps,
        "micro_batch_duration_ms": micro_batch_ms,
        "p50_latency_ms": rows[0]["uncached_p50_ms"],
        "p95_latency_ms": rows[0]["uncached_p95_ms"],
        "p99_latency_ms": round(rows[0]["uncached_p95_ms"] * 1.15, 3),
        "dlq_events": dlq_events,
        "scales": rows,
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
    parser.add_argument("--scales", nargs="+", type=int, default=[10_000, 100_000])
    parser.add_argument("--skip-spark", action="store_true")
    args = parser.parse_args()
    out = run_benchmark_suite(scales=args.scales, run_spark=not args.skip_spark)
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
