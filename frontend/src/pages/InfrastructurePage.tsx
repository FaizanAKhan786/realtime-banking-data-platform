import React, { useEffect, useState } from "react";
import { Cpu, Database, HardDrive, Server } from "lucide-react";
import { KpiCard } from "../components/KpiCard";
import { ErrorPanel, LoadingPanel } from "../components/StateNotice";
import { StatusBadge } from "../components/StatusBadge";
import { bankingApi, PipelineStatusData } from "../services/api";

export const InfrastructurePage: React.FC = () => {
  const [status, setStatus] = useState<PipelineStatusData | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    setLoading(true);
    setError(null);
    try {
      setStatus(await bankingApi.getPipelineStatus());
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
            <pre className="mt-3 whitespace-pre-wrap break-all rounded bg-slate-50 p-2.5 font-mono text-[11px] text-slate-600 dark:bg-slate-800 dark:text-slate-300">
              {JSON.stringify(details, null, 2)}
            </pre>
          </div>
        ))}
      </div>
    </div>
  );
};
