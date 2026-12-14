import React, { useEffect, useState } from "react";
import { Cpu, Database, HardDrive, Server } from "lucide-react";
import { KpiCard } from "../components/KpiCard";
import { ErrorPanel, LoadingPanel } from "../components/StateNotice";
import { StatusBadge } from "../components/StatusBadge";
import { bankingApi, PipelineStatusData } from "../services/api";

export const InfrastructurePage: React.FC = () => {
  const [status, setStatus] = useState<PipelineStatusData | null>(null);
  const [recovery, setRecovery] = useState<{
    checkpoint_present: boolean;
    quarantined_records: number;
    spark_dlq_present: boolean;
    replay_policy: string;
    idempotency_guarantees: string[];
  } | null>(null);
  const [accountRecon, setAccountRecon] = useState<
    Array<{
      masked_account: string;
      currency: string;
      account_type: string;
      current_balance: string;
      net_ledger_delta: string;
      ledger_tx_count: number;
    }>
  >([]);
  const [lineage, setLineage] = useState<{ aws_lakehouse_path: string[]; data_contract: string } | null>(
    null
  );
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    setLoading(true);
    setError(null);
    try {
      const [st, rec, acc, lin] = await Promise.all([
        bankingApi.getPipelineStatus(),
        bankingApi.getFailureRecovery().catch(() => null),
        bankingApi.getAccountReconciliation().catch(() => []),
        bankingApi.getLineage().catch(() => null)
      ]);
      setStatus(st);
      setRecovery(rec && "replay_policy" in rec ? rec : null);
      setAccountRecon(Array.isArray(acc) ? acc : []);
      setLineage(lin && Array.isArray(lin.aws_lakehouse_path) ? lin : null);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to fetch infrastructure status");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, []);

  if (loading) return <LoadingPanel message="Checking infrastructure services..." />;
  if (error || !status) return <ErrorPanel error={error ?? "No data"} onRetry={() => void load()} />;

  const cacheLabel =
    status.cache_stats.backend === "in_memory_fallback" ? "In-Memory TTL" : status.cache_stats.backend;

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <KpiCard
          title="Execution Mode"
          value={status.execution_mode}
          subtitle="Dual-mode local / Docker"
          icon={Server}
          accent="indigo"
        />
        <KpiCard
          title="Cache Backend"
          value={cacheLabel}
          subtitle={`TTL: ${status.cache_stats.ttl_seconds}s`}
          icon={Database}
          accent="emerald"
        />
        <KpiCard
          title="Cache Hit Rate"
          value={`${status.cache_stats.hit_rate_pct.toFixed(1)}%`}
          subtitle={`${status.cache_stats.hits} hits / ${status.cache_stats.misses} misses`}
          icon={Cpu}
          accent="indigo"
        />
        <KpiCard
          title="Services Tracked"
          value={Object.keys(status.services).length}
          subtitle="Kafka, Spark, PG, Redis, CH, Airflow"
          icon={HardDrive}
          accent="slate"
        />
      </div>

      <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-4">
        {Object.entries(status.services).map(([svcName, details]) => (
          <div
            key={svcName}
            className="min-w-0 overflow-hidden rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h3 className="truncate font-mono text-sm font-semibold text-slate-900 dark:text-white">
                {svcName}
              </h3>
              <StatusBadge status={String(details.status ?? "unknown")} />
            </div>
            <pre className="mt-3 whitespace-pre-wrap break-words rounded bg-slate-50 p-2.5 font-mono text-[11px] text-slate-600 dark:bg-slate-800 dark:text-slate-300">
              {JSON.stringify(details, null, 2)}
            </pre>
          </div>
        ))}
      </div>

      {/* Lineage & Failure Recovery */}
      {(lineage || recovery) && (
        <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
          {lineage && (
            <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
              <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
                End-to-End Data Lineage & Contract
              </h2>
              <p className="mt-1 font-mono text-xs text-slate-500">Contract: {lineage.data_contract}</p>
              <ol className="mt-3 space-y-2 text-xs">
                {(lineage.aws_lakehouse_path ?? []).map((hop, idx) => (
                  <li key={hop} className="rounded-lg bg-slate-50 px-3 py-2 dark:bg-slate-800/60">
                    <span className="font-mono font-semibold text-indigo-600 dark:text-indigo-300">
                      {idx + 1}.{" "}
                    </span>
                    {hop}
                  </li>
                ))}
              </ol>
            </div>
          )}

          {recovery && (
            <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
              <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
                Failure Recovery & Replay Guarantees
              </h2>
              <p className="mt-2 text-xs text-slate-600 dark:text-slate-300">{recovery.replay_policy}</p>
              <div className="mt-3 flex flex-wrap gap-2 text-xs">
                <StatusBadge status={recovery.checkpoint_present ? "healthy" : "standby"} />
                <span className="rounded bg-slate-100 px-2 py-1 font-mono dark:bg-slate-800">
                  Quarantined: {recovery.quarantined_records}
                </span>
              </div>
              <ul className="mt-3 list-disc space-y-1 pl-4 text-xs text-slate-500">
                {(recovery.idempotency_guarantees ?? []).map((g) => (
                  <li key={g}>{g}</li>
                ))}
              </ul>
            </div>
          )}
        </div>
      )}

      {/* Account Reconciliation Sample */}
      {accountRecon.length > 0 && (
        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Account-Level Ledger Reconciliation Sample
          </h2>
          <div className="mt-3 overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-slate-500 dark:border-slate-800">
                <tr>
                  <th className="pb-2 pr-3 font-medium">Masked Account</th>
                  <th className="pb-2 pr-3 font-medium">Type</th>
                  <th className="pb-2 pr-3 font-medium">Currency</th>
                  <th className="pb-2 pr-3 text-right font-medium">Current Balance</th>
                  <th className="pb-2 pr-3 text-right font-medium">Net Ledger Delta</th>
                  <th className="pb-2 text-right font-medium">Ledger Tx</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {accountRecon.map((a) => (
                  <tr key={a.masked_account}>
                    <td className="py-2 pr-3 font-mono">{a.masked_account}</td>
                    <td className="py-2 pr-3">{a.account_type}</td>
                    <td className="py-2 pr-3 font-mono">{a.currency}</td>
                    <td className="py-2 pr-3 text-right tabular-nums">{a.current_balance}</td>
                    <td className="py-2 pr-3 text-right tabular-nums">{a.net_ledger_delta}</td>
                    <td className="py-2 text-right tabular-nums">{a.ledger_tx_count}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
};
