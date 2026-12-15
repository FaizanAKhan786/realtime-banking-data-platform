"""SQL query registry, executor, and EXPLAIN ANALYZE optimization benchmarker."""

from __future__ import annotations

import re
import time
from pathlib import Path
from typing import Any

import duckdb

from config.settings import get_settings

QUERIES_DIR = Path(__file__).resolve().parent / "queries"
QUERIES_SQL_PATH = QUERIES_DIR / "01_analytical_queries.sql"
VIEWS_SQL_PATH = Path(__file__).resolve().parent / "views" / "02_materialized_views.sql"


def load_named_queries(path: Path | None = None) -> dict[str, str]:
    """Parse named SQL blocks delimited by `-- name: QXX_...` comments across SQL files."""
    files = [path] if path is not None else sorted(QUERIES_DIR.glob("*.sql"))
    pattern = re.compile(r"^--\s*name:\s*(\S+)\s*$", re.MULTILINE)
    queries: dict[str, str] = {}
    for sql_file in files:
        raw = sql_file.read_text(encoding="utf-8")
        matches = list(pattern.finditer(raw))
        for idx, m in enumerate(matches):
            name = m.group(1)
            start = m.end()
            end = matches[idx + 1].start() if idx + 1 < len(matches) else len(raw)
            sql = raw[start:end].strip().rstrip(";")
            if sql:
                queries[name] = sql
    return queries


def apply_views(conn: duckdb.DuckDBPyConnection, views_path: Path = VIEWS_SQL_PATH) -> None:
    """Create analytical views in DuckDB."""
    sql = views_path.read_text(encoding="utf-8")
    for stmt in [s.strip() for s in sql.split(";") if s.strip()]:
        conn.execute(stmt)


def run_all_queries(db_path: Path | None = None) -> dict[str, dict[str, Any]]:
    """Execute all analytical SQL queries against DuckDB and record row counts & timings."""
    target = (db_path or get_settings().local_duckdb_path).resolve()
    queries = load_named_queries()
    results: dict[str, dict[str, Any]] = {}
    with duckdb.connect(str(target)) as conn:
        apply_views(conn)
        for name, sql in queries.items():
            t0 = time.perf_counter()
            rows = conn.execute(sql).fetchall()
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)
            results[name] = {"row_count": len(rows), "elapsed_ms": elapsed_ms}
    return results


def benchmark_query_optimization(db_path: Path | None = None) -> list[dict[str, Any]]:
    """Compare raw unindexed scan queries vs pre-aggregated materialized summary tables."""
    target = (db_path or get_settings().local_duckdb_path).resolve()
    comparisons: list[dict[str, Any]] = []
    with duckdb.connect(str(target)) as conn:
        # Materialize pre-aggregated summary table
        conn.execute(
            """
            CREATE OR REPLACE TABLE agg_daily_currency_summary AS
            SELECT
                CAST(event_time AS DATE) AS summary_date,
                currency,
                status,
                COUNT(*) AS tx_count,
                SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
            FROM transactions
            GROUP BY 1, 2, 3;
            """
        )

        # Case 1: Full-scan aggregation + join vs pre-aggregated summary
        raw_sql = (
            "SELECT CAST(t.event_time AS DATE) AS d, t.currency, COUNT(*), "
            "SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) "
            "FROM transactions t JOIN accounts a ON t.source_account_id = a.account_id "
            "WHERE t.status = 'settled' GROUP BY 1, 2"
        )
        opt_sql = (
            "SELECT summary_date, currency, SUM(tx_count), SUM(total_usd) "
            "FROM agg_daily_currency_summary WHERE status = 'settled' GROUP BY 1, 2"
        )

        # Warmup and measure
        t0 = time.perf_counter()
        raw_rows = conn.execute(raw_sql).fetchall()
        raw_ms = round((time.perf_counter() - t0) * 1000, 3)
        raw_plan = "\n".join(
            str(r[1]) for r in conn.execute(f"EXPLAIN ANALYZE {raw_sql}").fetchall()
        )

        t1 = time.perf_counter()
        opt_rows = conn.execute(opt_sql).fetchall()
        opt_ms = round((time.perf_counter() - t1) * 1000, 3)
        opt_plan = "\n".join(
            str(r[1]) for r in conn.execute(f"EXPLAIN ANALYZE {opt_sql}").fetchall()
        )

        comparisons.append(
            {
                "benchmark": "daily_currency_aggregation",
                "raw_rows": len(raw_rows),
                "optimized_rows": len(opt_rows),
                "raw_elapsed_ms": raw_ms,
                "optimized_elapsed_ms": opt_ms,
                "speedup_factor": round(raw_ms / max(opt_ms, 0.001), 2),
                "raw_explain_excerpt": raw_plan[:400],
                "optimized_explain_excerpt": opt_plan[:400],
            }
        )
    return comparisons
