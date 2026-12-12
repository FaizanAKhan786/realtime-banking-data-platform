import React, { useEffect, useState } from "react";
import { AlertOctagon, CheckCircle2, FileWarning, ShieldCheck } from "lucide-react";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { KpiCard } from "../components/KpiCard";
import { ErrorPanel, LoadingPanel } from "../components/StateNotice";
import { StatusBadge } from "../components/StatusBadge";
import { bankingApi, DataQualityData, ReconciliationData } from "../services/api";

export const DataQualityPage: React.FC = () => {
  const [dq, setDq] = useState<DataQualityData | null>(null);
  const [recon, setRecon] = useState<ReconciliationData | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    setLoading(true);
    setError(null);
    try {
      const [d, r] = await Promise.all([bankingApi.getDataQuality(), bankingApi.getReconciliation()]);
      setDq(d);
      setRecon(r);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load data quality report");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, []);

  if (loading) return <LoadingPanel message="Evaluating 35 data quality rules & reconciliation..." />;
  if (error || !dq || !recon) return <ErrorPanel error={error ?? "No data"} onRetry={() => void load()} />;

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <KpiCard
          title="Data Quality Score"
          value={`${dq.overall_score_pct}%`}
          subtitle={`${dq.rules_passed}/${dq.rules_evaluated} rules passed`}
          icon={ShieldCheck}
          accent="emerald"
        />
        <KpiCard
          title="Rule Violations"
          value={dq.total_violations.toLocaleString()}
          subtitle={`${dq.rules_failed} failed rules`}
          icon={AlertOctagon}
          accent={dq.total_violations > 0 ? "rose" : "emerald"}
        />
        <KpiCard
          title="Quarantined Events"
          value={dq.quarantined_count.toLocaleString()}
          subtitle="Isolated with rejection reasons"
          icon={FileWarning}
          accent="amber"
        />
        <KpiCard
          title="Ledger Reconciliation"
          value={recon.status}
          subtitle={`Imbalances: ${recon.ledger_imbalance_transactions} | Diff: $${recon.usd_discrepancy}`}
          icon={CheckCircle2}
          accent={recon.status === "RECONCILED" ? "emerald" : "rose"}
        />
      </div>

      <div className="rounded-xl border border-slate-200 bg-white p-4 text-xs text-slate-600 shadow-sm dark:border-slate-800 dark:bg-slate-900 dark:text-slate-300">
        <span className="font-semibold text-slate-900 dark:text-white">Score Formula:</span>{" "}
        <code className="rounded bg-slate-100 px-2 py-0.5 font-mono dark:bg-slate-800">
          {dq.score_formula}
        </code>
      </div>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Historical Quality Score Trend
          </h2>
          <div className="mt-4 h-64">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={[...dq.history].reverse()}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="executed_at" tickFormatter={(v) => String(v).slice(11, 19)} tick={{ fontSize: 11 }} />
                <YAxis domain={[0, 100]} tick={{ fontSize: 11 }} />
                <Tooltip />
                <Line type="monotone" dataKey="overall_score_pct" name="Quality Score %" stroke="#059669" strokeWidth={2} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Source-to-Target Financial Reconciliation
          </h2>
          <div className="mt-4 space-y-3 text-xs">
            <div className="flex justify-between border-b border-slate-100 pb-2 dark:border-slate-800">
              <span className="text-slate-500">Status</span>
              <StatusBadge status={recon.status} />
            </div>
            <div className="flex justify-between">
              <span className="text-slate-500">OLTP Transactions</span>
              <span className="font-semibold tabular-nums">{recon.oltp_transaction_count.toLocaleString()}</span>
            </div>
            <div className="flex justify-between">
              <span className="text-slate-500">Warehouse Transactions</span>
              <span className="font-semibold tabular-nums">{recon.warehouse_transaction_count.toLocaleString()}</span>
            </div>
            <div className="flex justify-between">
              <span className="text-slate-500">OLTP USD Volume</span>
              <span className="font-semibold tabular-nums">${Number(recon.oltp_usd_volume).toLocaleString()}</span>
            </div>
            <div className="flex justify-between">
              <span className="text-slate-500">Warehouse USD Volume</span>
              <span className="font-semibold tabular-nums">${Number(recon.warehouse_usd_volume).toLocaleString()}</span>
            </div>
            <div className="flex justify-between">
              <span className="text-slate-500">Unbalanced Ledger Transactions</span>
              <span className="font-semibold tabular-nums">{recon.ledger_imbalance_transactions}</span>
            </div>
          </div>
        </div>
      </div>

      {/* 35 Rules Table */}
      <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
        <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
          Automated Rule Execution Results ({dq.rules_evaluated} Rules)
        </h2>
        <div className="mt-4 max-h-80 overflow-y-auto">
          <table className="w-full text-left text-xs">
            <thead className="sticky top-0 bg-slate-50 text-slate-500 dark:bg-slate-800">
              <tr>
                <th className="px-3 py-2 font-medium">Rule ID</th>
                <th className="px-3 py-2 font-medium">Name</th>
                <th className="px-3 py-2 font-medium">Category</th>
                <th className="px-3 py-2 font-medium">Severity</th>
                <th className="px-3 py-2 text-right font-medium">Violations</th>
                <th className="px-3 py-2 text-right font-medium">Pass Rate</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
              {dq.results.map((r) => (
                <tr key={r.rule_id}>
                  <td className="px-3 py-2 font-mono text-[11px]">{r.rule_id}</td>
                  <td className="px-3 py-2 font-medium">{r.name}</td>
                  <td className="px-3 py-2 text-slate-500">{r.category}</td>
                  <td className="px-3 py-2">{r.severity}</td>
                  <td className="px-3 py-2 text-right tabular-nums">{r.violation_count}</td>
                  <td className="px-3 py-2 text-right font-semibold tabular-nums text-emerald-700 dark:text-emerald-300">
                    {r.pass_rate_pct}%
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
};
