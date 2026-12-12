import { render, screen, fireEvent } from "@testing-library/react";
import { describe, expect, it, vi, beforeEach } from "vitest";
import App from "./App";

describe("FinStream Banking Dashboard", () => {
  beforeEach(() => {
    globalThis.fetch = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/health")) {
        return new Response(JSON.stringify({ status: "ok", execution_mode: "lightweight", timestamp_utc: "", components: {} }));
      }
      if (url.includes("/overview")) {
        return new Response(
          JSON.stringify({
            total_transactions: 10000,
            total_usd_volume: "5000000.0000",
            active_customers: 950,
            transactions_per_second: 12500,
            success_rate_pct: 85.0,
            failure_rate_pct: 4.0,
            currency_totals: [{ currency: "QAR", tx_count: 2800, native_volume: "4000000", usd_volume: "1100000" }],
            cache_hit: false,
            data_source: "duckdb_analytical_store"
          })
        );
      }
      if (url.includes("/transactions?")) {
        return new Response(JSON.stringify({ total: 0, page: 1, page_size: 15, total_pages: 0, cache_hit: false, items: [] }));
      }
      if (url.includes("/data-quality")) {
        return new Response(
          JSON.stringify({
            run_id: "r1",
            executed_at: "2026-12-13T00:00:00Z",
            score_formula: "test",
            overall_score_pct: 100,
            rules_evaluated: 35,
            rules_passed: 35,
            rules_failed: 0,
            total_violations: 0,
            quarantined_count: 0,
            quarantined_samples: [],
            results: [],
            history: []
          })
        );
      }
      if (url.includes("/reconciliation")) {
        return new Response(
          JSON.stringify({
            reconciliation_id: "rec-1",
            executed_at: "2026-12-13T00:00:00Z",
            status: "RECONCILED",
            oltp_transaction_count: 10000,
            warehouse_transaction_count: 10000,
            count_discrepancy: 0,
            oltp_usd_volume: "5000000",
            warehouse_usd_volume: "5000000",
            usd_discrepancy: "0.0000",
            ledger_imbalance_transactions: 0,
            note: "ok"
          })
        );
      }
      if (url.includes("/pipeline-status")) {
        return new Response(
          JSON.stringify({
            execution_mode: "lightweight",
            services: { duckdb_olap: { status: "healthy" } },
            streaming_metrics: {
              kafka_producer_eps: 5000,
              kafka_consumer_lag: 0,
              spark_processing_eps: 4500,
              micro_batch_duration_ms: 420,
              p50_latency_ms: 85,
              p95_latency_ms: 240,
              p99_latency_ms: 410,
              dlq_events: 0,
              source_label: "measured_benchmark"
            },
            cache_stats: { backend: "in_memory_fallback", hits: 10, misses: 2, hit_rate_pct: 83.3, ttl_seconds: 60 }
          })
        );
      }
      return new Response(JSON.stringify([]));
    }) as typeof fetch;
  });

  it("renders sidebar navigation across all 6 enterprise banking pages", async () => {
    render(<App />);
    expect(screen.getByText("FinStream CDC")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Executive Overview/i })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Live Transactions/i })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Streaming Analytics/i })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Data Quality & DQ/i })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Business Intelligence/i })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Infrastructure Health/i })).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: /Infrastructure Health/i }));
    expect(await screen.findByText("Execution Mode")).toBeInTheDocument();
  });
});
