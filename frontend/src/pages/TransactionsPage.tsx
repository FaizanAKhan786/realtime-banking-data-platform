import React, { useEffect, useState } from "react";
import { Download, RefreshCw, Search, X } from "lucide-react";
import { EmptyPanel, ErrorPanel, LoadingPanel } from "../components/StateNotice";
import { StatusBadge } from "../components/StatusBadge";
import {
  bankingApi,
  PaginatedTransactions,
  TransactionDetail
} from "../services/api";

const CURRENCIES = ["", "QAR", "AED", "SAR", "INR", "USD", "EUR", "GBP"];
const TX_TYPES = [
  "",
  "card_payment",
  "merchant_payment",
  "internal_transfer",
  "deposit",
  "withdrawal",
  "international_transfer",
  "loan_repayment",
  "refund"
];
const STATUSES = ["", "settled", "authorized", "pending", "failed", "reversed", "refunded"];

const fmtUsd = (val: string | number) =>
  Number(val).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });

export interface TransactionsPageProps {
  initialCurrency?: string;
  initialStatus?: string;
  initialTxId?: string;
}

export const TransactionsPage: React.FC<TransactionsPageProps> = ({
  initialCurrency = "",
  initialStatus = "",
  initialTxId
}) => {
  const [data, setData] = useState<PaginatedTransactions | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [page, setPage] = useState(1);
  const [search, setSearch] = useState("");
  const [currency, setCurrency] = useState(initialCurrency);
  const [txType, setTxType] = useState("");
  const [status, setStatus] = useState(initialStatus);
  const [startDate, setStartDate] = useState("");
  const [endDate, setEndDate] = useState("");
  const [detail, setDetail] = useState<TransactionDetail | null>(null);

  useEffect(() => {
    if (initialTxId) {
      void bankingApi.getTransactionDetail(initialTxId).then(setDetail).catch(() => {});
    }
  }, [initialTxId]);

  const load = async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await bankingApi.getTransactions({
        page,
        page_size: 15,
        search,
        currency,
        transaction_type: txType,
        status,
        start_date: startDate,
        end_date: endDate
      });
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load transactions");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, [page, currency, txType, status, startDate, endDate]);

  const openDetail = async (id: string) => {
    try {
      const res = await bankingApi.getTransactionDetail(id);
      setDetail(res);
    } catch {
      setDetail(null);
    }
  };

  return (
    <div className="space-y-5">
      {/* Filter Toolbar */}
      <div className="flex flex-wrap items-center gap-3 rounded-xl border border-slate-200 bg-white p-4 shadow-sm dark:border-slate-800 dark:bg-slate-900">
        <div className="relative min-w-[220px] flex-1">
          <Search className="pointer-events-none absolute left-3 top-2.5 h-4 w-4 text-slate-400" />
          <input
            type="text"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") {
                setPage(1);
                void load();
              }
            }}
            placeholder="Search tx ID, reference, or customer ID..."
            className="w-full rounded-lg border border-slate-200 bg-slate-50 py-2 pl-9 pr-3 text-xs text-slate-900 focus:border-indigo-500 focus:outline-none dark:border-slate-700 dark:bg-slate-800 dark:text-slate-100"
          />
        </div>
        <select
          aria-label="Currency filter"
          value={currency}
          onChange={(e) => {
            setCurrency(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 bg-slate-50 px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-800"
        >
          {CURRENCIES.map((c) => (
            <option key={c} value={c}>
              {c || "All Currencies"}
            </option>
          ))}
        </select>
        <select
          aria-label="Transaction type filter"
          value={txType}
          onChange={(e) => {
            setTxType(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 bg-slate-50 px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-800"
        >
          {TX_TYPES.map((t) => (
            <option key={t} value={t}>
              {t || "All Types"}
            </option>
          ))}
        </select>
        <select
          aria-label="Status filter"
          value={status}
          onChange={(e) => {
            setStatus(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 bg-slate-50 px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-800"
        >
          {STATUSES.map((s) => (
            <option key={s} value={s}>
              {s || "All Statuses"}
            </option>
          ))}
        </select>
        <input
          type="date"
          aria-label="Start date"
          value={startDate}
          onChange={(e) => {
            setStartDate(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-2 text-xs dark:border-slate-700 dark:bg-slate-800"
        />
        <input
          type="date"
          aria-label="End date"
          value={endDate}
          onChange={(e) => {
            setEndDate(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-2 text-xs dark:border-slate-700 dark:bg-slate-800"
        />
        <button
          onClick={() => void load()}
          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 py-2 text-xs font-medium hover:bg-slate-50 dark:border-slate-700 dark:bg-slate-800"
        >
          <RefreshCw className="h-3.5 w-3.5" />
          Refresh
        </button>
        <a
          href={bankingApi.getCsvExportUrl({ currency, status, transaction_type: txType })}
          className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-600 px-3 py-2 text-xs font-medium text-white hover:bg-indigo-700"
        >
          <Download className="h-3.5 w-3.5" />
          Export CSV
        </a>
      </div>

      {loading && <LoadingPanel message="Querying transaction ledger..." />}
      {error && <ErrorPanel error={error} onRetry={() => void load()} />}
      {!loading && !error && data && data.items.length === 0 && (
        <EmptyPanel
          title="No matching transactions"
          subtitle="Adjust filters or run the synthetic data generator to populate transactions."
        />
      )}

      {!loading && !error && data && data.items.length > 0 && (
        <div className="rounded-xl border border-slate-200 bg-white shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 bg-slate-50 text-slate-500 dark:border-slate-800 dark:bg-slate-800/50">
                <tr>
                  <th className="whitespace-nowrap px-3 py-3 font-medium">Reference</th>
                  <th className="whitespace-nowrap px-3 py-3 font-medium">Account</th>
                  <th className="whitespace-nowrap px-3 py-3 font-medium">Type</th>
                  <th className="whitespace-nowrap px-3 py-3 font-medium">Channel</th>
                  <th className="whitespace-nowrap px-3 py-3 text-right font-medium">Amount</th>
                  <th className="whitespace-nowrap px-3 py-3 text-right font-medium">USD Equiv</th>
                  <th className="whitespace-nowrap px-3 py-3 font-medium">Status</th>
                  <th className="whitespace-nowrap px-3 py-3 font-medium">Event Time (UTC)</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {data.items.map((tx) => (
                  <tr
                    key={tx.transaction_id}
                    onClick={() => void openDetail(tx.transaction_id)}
                    className="cursor-pointer transition-colors hover:bg-indigo-50/40 dark:hover:bg-slate-800/60"
                  >
                    <td className="whitespace-nowrap px-3 py-2.5 font-mono text-[11px] font-medium text-indigo-700 dark:text-indigo-300">
                      {tx.reference_number}
                    </td>
                    <td className="whitespace-nowrap px-3 py-2.5 font-mono text-[11px] text-slate-500">
                      {tx.masked_source_account}
                    </td>
                    <td className="whitespace-nowrap px-3 py-2.5 text-slate-700 dark:text-slate-300">
                      {tx.transaction_type}
                    </td>
                    <td className="whitespace-nowrap px-3 py-2.5 text-slate-500">{tx.channel}</td>
                    <td className="whitespace-nowrap px-3 py-2.5 text-right font-medium tabular-nums">
                      {fmtUsd(tx.amount)} {tx.currency}
                    </td>
                    <td className="whitespace-nowrap px-3 py-2.5 text-right tabular-nums text-slate-500">
                      ${fmtUsd(tx.usd_equivalent_amount)}
                    </td>
                    <td className="whitespace-nowrap px-3 py-2.5">
                      <StatusBadge status={tx.status} />
                    </td>
                    <td className="whitespace-nowrap px-3 py-2.5 font-mono text-[11px] text-slate-500">
                      {tx.event_time.slice(0, 19)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="flex items-center justify-between border-t border-slate-200 px-4 py-3 text-xs text-slate-500 dark:border-slate-800">
            <span>
              Page {data.page} of {data.total_pages} ({data.total.toLocaleString()} records)
            </span>
            <div className="flex gap-2">
              <button
                disabled={page <= 1}
                onClick={() => setPage((p) => Math.max(1, p - 1))}
                className="rounded border border-slate-200 px-3 py-1 disabled:opacity-40 dark:border-slate-700"
              >
                Previous
              </button>
              <button
                disabled={page >= data.total_pages}
                onClick={() => setPage((p) => p + 1)}
                className="rounded border border-slate-200 px-3 py-1 disabled:opacity-40 dark:border-slate-700"
              >
                Next
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Transaction Details Drawer */}
      {detail && (
        <div className="!mt-0 fixed inset-0 z-50 flex justify-end bg-slate-950/40 backdrop-blur-[1px]">
          <div className="h-full w-full max-w-lg overflow-y-auto bg-white p-6 shadow-2xl dark:bg-slate-900">
            <div className="flex items-center justify-between border-b border-slate-200 pb-4 dark:border-slate-800">
              <div>
                <p className="text-xs text-slate-500">Double-Entry Ledger Inspection</p>
                <h3 className="font-mono text-sm font-semibold">{detail.transaction.reference_number}</h3>
              </div>
              <button
                onClick={() => setDetail(null)}
                aria-label="Close drawer"
                className="rounded-lg p-1.5 hover:bg-slate-100 dark:hover:bg-slate-800"
              >
                <X className="h-5 w-5" />
              </button>
            </div>

            <div className="mt-5 space-y-5 text-xs">
              <div className="grid grid-cols-2 gap-4 rounded-lg bg-slate-50 p-4 dark:bg-slate-800/60">
                <div className="min-w-0">
                  <span className="text-slate-500">Status</span>
                  <div className="mt-1">
                    <StatusBadge status={detail.transaction.status} />
                  </div>
                </div>
                <div className="min-w-0">
                  <span className="text-slate-500">Amount</span>
                  <p className="mt-1 font-semibold tabular-nums">
                    {fmtUsd(detail.transaction.amount)} {detail.transaction.currency}
                  </p>
                </div>
                <div className="min-w-0">
                  <span className="text-slate-500">Source Account</span>
                  <p className="mt-1 truncate font-mono">{detail.transaction.masked_source_account}</p>
                </div>
                <div className="min-w-0">
                  <span className="text-slate-500">Destination Account</span>
                  <p className="mt-1 truncate font-mono">{detail.transaction.masked_destination_account}</p>
                </div>
              </div>

              <div>
                <h4 className="font-semibold text-slate-900 dark:text-white">
                  Balanced Ledger Entries (DEBIT = CREDIT)
                </h4>
                <div className="mt-2 space-y-2">
                  {detail.ledger_entries.map((e) => (
                    <div
                      key={e.entry_id}
                      className="flex items-center justify-between rounded-lg border border-slate-200 px-3 py-2 dark:border-slate-700"
                    >
                      <div>
                        <span
                          className={`font-mono font-semibold ${
                            e.entry_direction === "DEBIT" ? "text-rose-600" : "text-emerald-600"
                          }`}
                        >
                          {e.entry_direction}
                        </span>
                        <span className="ml-2 font-mono text-slate-500">{e.account_masked}</span>
                      </div>
                      <span className="font-semibold tabular-nums">
                        {fmtUsd(e.amount)} {e.currency}
                      </span>
                    </div>
                  ))}
                </div>
              </div>

              <div>
                <h4 className="font-semibold text-slate-900 dark:text-white">Status Transition History</h4>
                <div className="mt-2 space-y-2">
                  {detail.status_history.map((h) => (
                    <div
                      key={h.history_id}
                      className="rounded-lg border border-slate-200 px-3 py-2 dark:border-slate-700"
                    >
                      <div className="flex justify-between">
                        <span className="font-medium">
                          {h.previous_status ?? "INIT"} → {h.new_status}
                        </span>
                        <span className="font-mono text-[11px] text-slate-500">
                          {h.changed_at.slice(0, 19)}
                        </span>
                      </div>
                      <p className="mt-1 text-slate-500">
                        {h.reason} (by {h.changed_by})
                      </p>
                    </div>
                  ))}
                </div>
              </div>

              {detail.validation_checks && detail.validation_checks.length > 0 && (
                <div>
                  <h4 className="font-semibold text-slate-900 dark:text-white">Data Quality Validation History</h4>
                  <div className="mt-2 space-y-2">
                    {detail.validation_checks.map((vc) => (
                      <div
                        key={vc.check}
                        className="flex items-center justify-between rounded-lg border border-slate-200 px-3 py-2 dark:border-slate-700"
                      >
                        <div>
                          <p className="font-medium">{vc.check}</p>
                          <p className="text-[11px] text-slate-500">{vc.detail}</p>
                        </div>
                        <StatusBadge status={vc.passed ? "PASS" : "FAIL"} />
                      </div>
                    ))}
                  </div>
                </div>
              )}

              {detail.lineage_path && detail.lineage_path.length > 0 && (
                <div>
                  <h4 className="font-semibold text-slate-900 dark:text-white">End-to-End Pipeline Lineage</h4>
                  <div className="mt-2 space-y-1.5">
                    {detail.lineage_path.map((hop) => (
                      <div
                        key={hop.stage}
                        className="flex items-center justify-between rounded bg-slate-50 px-3 py-1.5 font-mono text-[11px] dark:bg-slate-800/60"
                      >
                        <span className="font-semibold text-slate-700 dark:text-slate-200">{hop.stage}</span>
                        <span className="truncate text-slate-500">{hop.asset}</span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
