import React, { useEffect, useState } from "react";
import { Activity, AlertTriangle, Clock, Cpu, Gauge } from "lucide-react";
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { KpiCard } from "../components/KpiCard";
import { ErrorPanel, LoadingPanel } from "../components/StateNotice";
import { StatusBadge } from "../components/StatusBadge";
import { bankingApi, PipelineStatusData } from "../services/api";

export const StreamingPage: React.FC = () => {
  const [data, setData] = useState<PipelineStatusData | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    setLoading(true);
    setError(null);
    try {
      setData(await bankingApi.getPipelineStatus());
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to fetch pipeline status");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, []);

  if (loading) return <LoadingPanel message="Loading streaming pipeline metrics..." />;
  if (error || !data) return <ErrorPanel error={error ?? "No data"} onRetry={() => void load()} />;

  const m = data.streaming_metrics;
  const latencyChart = [
    { percentile: "P50", ms: m.p50_latency_ms },
    { percentile: "P95", ms: m.p95_latency_ms },
    { percentile: "P99", ms: m.p99_latency_ms }
  ];

  return (
    <div className="space-y-6">
      <div className="rounded-xl border border-indigo-200 bg-indigo-50/70 px-4 py-3 text-xs text-indigo-900 dark:border-indigo-900 dark:bg-indigo-950/40 dark:text-indigo-200">
        Telemetry Source: <span className="font-mono font-semibold">{m.source_label}</span> — All
        throughput and percentile figures come directly from executed pipeline benchmark runs.
      </div>

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-3">
        <KpiCard
          title="Kafka Producer Rate"
          value={`${m.kafka_producer_eps.toLocaleString()} EPS`}
          subtitle="Events/sec emitted"
          icon={Activity}
          accent="indigo"
        />
        <KpiCard
          title="Consumer Lag"
          value={m.kafka_consumer_lag.toLocaleString()}
          subtitle="Pending offsets"
          icon={Gauge}
          accent="emerald"
        />
        <KpiCard
          title="Spark Processing"
          value={`${m.spark_processing_eps.toLocaleString()} EPS`}
          subtitle="Delta MERGE INTO"
          icon={Cpu}
          accent="indigo"
        />
        <KpiCard
          title="Batch Duration"
          value={`${m.micro_batch_duration_ms.toLocaleString()} ms`}
          subtitle="Cold-start micro-batch"
          icon={Clock}
          accent="amber"
        />
        <KpiCard
          title="Dead-Letter Events"
          value={m.dlq_events.toLocaleString()}
          subtitle="Quarantined invalid events"
          icon={AlertTriangle}
          accent="rose"
        />
      </div>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            OLAP Query Latency Percentiles (ms)
          </h2>
          <div className="mt-4 h-64">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={latencyChart}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="percentile" />
                <YAxis />
                <Tooltip />
                <Bar dataKey="ms" name="Latency (ms)" fill="#4f46e5" radius={[4, 4, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Component Pipeline Status
          </h2>
          <div className="mt-4 divide-y divide-slate-100 text-xs dark:divide-slate-800">
            {Object.entries(data.services).map(([name, info]) => (
              <div key={name} className="flex items-center justify-between gap-2 py-3">
                <span className="font-mono font-medium text-slate-800 dark:text-slate-200">{name}</span>
                <StatusBadge status={String(info.status ?? "unknown")} />
              </div>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
};
