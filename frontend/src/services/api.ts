export interface CurrencyTotal {
  currency: string;
  tx_count: number;
  native_volume: string;
  usd_volume: string;
}

export interface OverviewData {
  total_transactions: number;
  total_usd_volume: string;
  active_customers: number;
  transactions_per_second: number;
  success_rate_pct: number;
  failure_rate_pct: number;
  currency_totals: CurrencyTotal[];
  cache_hit: boolean;
  data_source: string;
}

export interface TransactionItem {
  transaction_id: string;
  reference_number: string;
  customer_id: string;
  masked_source_account: string;
  masked_destination_account: string;
  transaction_type: string;
  channel: string;
  currency: string;
  amount: string;
  fee_amount: string;
  usd_equivalent_amount: string;
  status: string;
  event_time: string;
}

export interface PaginatedTransactions {
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
  cache_hit: boolean;
  items: TransactionItem[];
}

export interface TransactionDetail {
  transaction: TransactionItem;
  branch_id: string;
  merchant_id: string | null;
  failure_reason: string | null;
  settled_at: string | null;
  ledger_entries: Array<{
    entry_id: string;
    account_masked: string;
    entry_direction: string;
    amount: string;
    currency: string;
    entry_sequence: number;
  }>;
  status_history: Array<{
    history_id: string;
    previous_status: string | null;
    new_status: string;
    reason: string | null;
    changed_by: string;
    changed_at: string;
  }>;
  validation_checks?: Array<{
    check: string;
    passed: boolean;
    detail: string;
  }>;
  lineage_path?: Array<{
    stage: string;
    asset: string;
    status: string;
  }>;
}

export interface DailyVolumeItem {
  date: string;
  tx_count: number;
  usd_volume: string;
  settled_count: number;
  failed_count: number;
}

export interface HourlyVolumeItem {
  hour_utc: number;
  tx_count: number;
  usd_volume: string;
}

export interface MerchantMetric {
  merchant_id: string;
  merchant_name: string;
  category: string;
  country: string;
  tx_count: number;
  usd_volume: string;
}

export interface BranchMetric {
  branch_id: string;
  branch_code: string;
  branch_name: string;
  country: string;
  city: string;
  tx_count: number;
  usd_volume: string;
}

export interface ChannelMetric {
  channel: string;
  tx_count: number;
  settled_count: number;
  failed_count: number;
  success_rate_pct: number;
  usd_volume: string;
}

export interface SegmentMetric {
  segment: string;
  customer_count: number;
  tx_count: number;
  usd_volume: string;
  avg_ticket_usd: string;
}

export interface GeographyMetric {
  country: string;
  city: string;
  tx_count: number;
  usd_volume: string;
}

export interface DataQualityData {
  run_id: string | null;
  executed_at: string | null;
  score_formula: string;
  overall_score_pct: number;
  rules_evaluated: number;
  rules_passed: number;
  rules_failed: number;
  total_violations: number;
  quarantined_count: number;
  quarantined_samples: Array<Record<string, unknown>>;
  results: Array<{
    rule_id: string;
    name: string;
    category: string;
    severity: string;
    violation_count: number;
    total_evaluated: number;
    passed: boolean;
    pass_rate_pct: number;
  }>;
  history: Array<{
    run_id: string;
    executed_at: string;
    rules_evaluated: number;
    rules_passed: number;
    overall_score_pct: number;
    total_violations: number;
  }>;
}

export interface PipelineStatusData {
  execution_mode: string;
  services: Record<string, Record<string, unknown>>;
  streaming_metrics: {
    kafka_producer_eps: number;
    kafka_consumer_lag: number;
    spark_processing_eps: number;
    micro_batch_duration_ms: number;
    p50_latency_ms: number;
    p95_latency_ms: number;
    p99_latency_ms: number;
    dlq_events: number;
    source_label: string;
  };
  cache_stats: {
    backend: string;
    hits: number;
    misses: number;
    hit_rate_pct: number;
    ttl_seconds: number;
  };
}

export interface ReconciliationData {
  reconciliation_id: string;
  executed_at: string;
  status: string;
  oltp_transaction_count: number;
  warehouse_transaction_count: number;
  count_discrepancy: number;
  oltp_usd_volume: string;
  warehouse_usd_volume: string;
  usd_discrepancy: string;
  ledger_imbalance_transactions: number;
  note: string;
}

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? "";

async function fetchJson<T>(path: string): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`);
  if (!res.ok) {
    throw new Error(`HTTP ${res.status} while fetching ${path}`);
  }
  return res.json() as Promise<T>;
}

export const bankingApi = {
  getHealth: () => fetchJson<{ status: string; execution_mode: string; timestamp_utc: string; components: Record<string, unknown> }>("/health"),
  getOverview: () => fetchJson<OverviewData>("/api/v1/analytics/overview"),
  getDailyVolume: () => fetchJson<DailyVolumeItem[]>("/api/v1/analytics/daily-volume"),
  getHourlyVolume: () => fetchJson<HourlyVolumeItem[]>("/api/v1/analytics/hourly-volume"),
  getTopMerchants: (limit = 10) => fetchJson<MerchantMetric[]>(`/api/v1/analytics/top-merchants?limit=${limit}`),
  getBranchPerformance: () => fetchJson<BranchMetric[]>("/api/v1/analytics/branch-performance"),
  getPaymentChannels: () => fetchJson<ChannelMetric[]>("/api/v1/analytics/payment-channels"),
  getCustomerSegments: () => fetchJson<SegmentMetric[]>("/api/v1/analytics/customer-segments"),
  getGeography: () => fetchJson<GeographyMetric[]>("/api/v1/analytics/geography"),
  getTransactions: (params: Record<string, string | number | undefined>) => {
    const qs = new URLSearchParams();
    Object.entries(params).forEach(([k, v]) => {
      if (v !== undefined && v !== "") qs.set(k, String(v));
    });
    return fetchJson<PaginatedTransactions>(`/api/v1/transactions?${qs.toString()}`);
  },
  getTransactionDetail: (id: string) => fetchJson<TransactionDetail>(`/api/v1/transactions/${id}`),
  getCsvExportUrl: (params: Record<string, string | undefined>) => {
    const qs = new URLSearchParams();
    Object.entries(params).forEach(([k, v]) => {
      if (v) qs.set(k, v);
    });
    return `${API_BASE}/api/v1/transactions/export/csv?${qs.toString()}`;
  },
  getDataQuality: () => fetchJson<DataQualityData>("/api/v1/data-quality"),
  getPipelineStatus: () => fetchJson<PipelineStatusData>("/api/v1/pipeline-status"),
  getReconciliation: () => fetchJson<ReconciliationData>("/api/v1/reconciliation"),
  getLineage: () =>
    fetchJson<{
      pipelines: Array<Record<string, unknown>>;
      aws_lakehouse_path: string[];
      data_contract: string;
    }>("/api/v1/lineage"),
  getFailureRecovery: () =>
    fetchJson<{
      checkpoint_present: boolean;
      quarantined_records: number;
      spark_dlq_present: boolean;
      replay_policy: string;
      idempotency_guarantees: string[];
    }>("/api/v1/failure-recovery"),
  getAccountReconciliation: () =>
    fetchJson<
      Array<{
        masked_account: string;
        currency: string;
        account_type: string;
        current_balance: string;
        net_ledger_delta: string;
        ledger_tx_count: number;
      }>
    >("/api/v1/analytics/account-reconciliation")
};
