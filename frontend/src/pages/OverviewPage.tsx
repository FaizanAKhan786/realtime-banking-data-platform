import React, { useEffect, useState } from "react";
import {
  Activity,
  CheckCircle2,
  Coins,
  TrendingDown,
  Users,
  Zap
} from "lucide-react";
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis
} from "recharts";
import { KpiCard } from "../components/KpiCard";
import { ErrorPanel, LoadingPanel } from "../components/StateNotice";
import { StatusBadge } from "../components/StatusBadge";
import {
  bankingApi,
  ChannelMetric,
  DailyVolumeItem,
  MerchantMetric,
  OverviewData,
  TransactionItem
} from "../services/api";

const fmtUsd = (val: string | number) =>
  Number(val).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });

export interface OverviewPageProps {
  onDrillDown?: (target: { currency?: string; status?: string; transactionId?: string }) => void;
}

export const OverviewPage: React.FC<OverviewPageProps> = ({ onDrillDown }) => {
  const [overview, setOverview] = useState<OverviewData | null>(null);
  const [daily, setDaily] = useState<DailyVolumeItem[]>([]);
  const [channels, setChannels] = useState<ChannelMetric[]>([]);
  const [merchants, setMerchants] = useState<MerchantMetric[]>([]);
  const [recent, setRecent] = useState<TransactionItem[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    setLoading(true);
    setError(null);
    try {
      const [ov, dy, ch, mr, tx] = await Promise.all([
        bankingApi.getOverview(),
        bankingApi.getDailyVolume(),
        bankingApi.getPaymentChannels(),
        bankingApi.getTopMerchants(8),
        bankingApi.getTransactions({ page: 1, page_size: 8 })
      ]);
      setOverview(ov);
      setDaily(dy);
      setChannels(ch);
      setMerchants(mr);
      setRecent(tx.items);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load overview");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, []);

  if (loading) return <LoadingPanel message="Loading executive banking overview..." />;
  if (error || !overview) return <ErrorPanel error={error ?? "No data"} onRetry={() => void load()} />;

  const usdVolumeNum = Number(overview.total_usd_volume);

  return (
    <div className="space-y-6">
      {/* KPI Row - Spacious 3x2 grid */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-3">
        <KpiCard
          title="Total USD Volume"
          value={`$${usdVolumeNum.toLocaleString(undefined, { maximumFractionDigits: 0 })}`}
          subtitle={`${overview.currency_totals.length} active currencies`}
          icon={Coins}
          accent="indigo"
        />
        <KpiCard
          title="Total Transactions"
          value={overview.total_transactions.toLocaleString()}
          subtitle={`Source: ${overview.data_source}`}
          icon={Activity}
          accent="slate"
        />
        <KpiCard
          title="Throughput (TPS)"
          value={`${overview.transactions_per_second.toLocaleString()} /s`}
          subtitle="Measured generator/ingest rate"
          icon={Zap}
          accent="indigo"
        />
        <KpiCard
          title="Success Rate"
          value={`${overview.success_rate_pct.toFixed(2)}%`}
          subtitle="Settled transactions"
          icon={CheckCircle2}
          accent="emerald"
        />
        <KpiCard
          title="Failure Rate"
          value={`${overview.failure_rate_pct.toFixed(2)}%`}
          subtitle="Failed / declined"
          icon={TrendingDown}
          accent="rose"
        />
        <KpiCard
          title="Active Customers"
          value={overview.active_customers.toLocaleString()}
          subtitle={overview.cache_hit ? "Served from cache" : "Live OLAP query"}
          icon={Users}
          accent="amber"
        />
      </div>

      {/* Multi-Currency Breakdown */}
      <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
        <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
          Total Transaction Value by Currency (QAR, AED, SAR, INR, USD, EUR, GBP)
        </h2>
        <div className="mt-4 grid grid-cols-2 gap-3 sm:grid-cols-4 lg:grid-cols-7">
          {overview.currency_totals.map((c) => (
            <button
              type="button"
              key={c.currency}
              onClick={() => onDrillDown?.({ currency: c.currency })}
              title={`Drill down into ${c.currency} transactions`}
              className="rounded-lg border border-slate-100 bg-slate-50 p-3 text-left transition hover:border-indigo-300 hover:bg-indigo-50/40 dark:border-slate-800 dark:bg-slate-800/60 dark:hover:border-indigo-700"
            >
              <div className="flex items-center justify-between">
                <span className="font-mono text-xs font-bold text-indigo-700 dark:text-indigo-300">
                  {c.currency}
                </span>
                <span className="text-[11px] text-slate-500 tabular-nums">{c.tx_count.toLocaleString()} tx</span>
              </div>
              <p className="mt-1.5 text-sm font-semibold text-slate-900 tabular-nums dark:text-white">
                {Number(c.native_volume).toLocaleString(undefined, { maximumFractionDigits: 0 })}
              </p>
              <p className="text-[11px] text-slate-500 tabular-nums">
                ≈ ${Number(c.usd_volume).toLocaleString(undefined, { maximumFractionDigits: 0 })} USD
              </p>
            </button>
          ))}
        </div>
      </div>

      {/* Charts Row */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Daily Transaction Volume (USD Equivalent)
          </h2>
          <div className="mt-4 h-72">
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={daily.map((d) => ({ ...d, usd_num: Number(d.usd_volume) }))}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="date" tick={{ fontSize: 10 }} />
                <YAxis tick={{ fontSize: 10 }} />
                <Tooltip />
                <Area
                  type="monotone"
                  dataKey="usd_num"
                  name="USD Volume"
                  stroke="#4f46e5"
                  fill="#4f46e5"
                  fillOpacity={0.14}
                />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Payment Channel Breakdown
          </h2>
          <div className="mt-4 h-72">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={channels} margin={{ bottom: 24 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis
                  dataKey="channel"
                  interval={0}
                  angle={-18}
                  textAnchor="end"
                  height={56}
                  tick={{ fontSize: 10 }}
                />
                <YAxis tick={{ fontSize: 10 }} />
                <Tooltip />
                <Bar dataKey="tx_count" name="Transactions" fill="#0f766e" radius={[4, 4, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      {/* Top Merchants & Recent Transactions */}
      <div className="grid grid-cols-1 gap-6 xl:grid-cols-2">
        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">Top Merchants</h2>
          <div className="mt-4 overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-slate-500 dark:border-slate-800">
                <tr>
                  <th className="pb-2 pr-3 font-medium">Merchant</th>
                  <th className="pb-2 pr-3 font-medium">Category</th>
                  <th className="pb-2 pr-3 font-medium">Country</th>
                  <th className="pb-2 pr-3 text-right font-medium">Tx</th>
                  <th className="pb-2 text-right font-medium">USD Volume</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {merchants.map((m) => (
                  <tr key={m.merchant_id}>
                    <td className="py-2.5 pr-3 font-medium text-slate-900 dark:text-slate-100">{m.merchant_name}</td>
                    <td className="py-2.5 pr-3 text-slate-500">{m.category}</td>
                    <td className="py-2.5 pr-3 text-slate-500">{m.country}</td>
                    <td className="py-2.5 pr-3 text-right tabular-nums">{m.tx_count.toLocaleString()}</td>
                    <td className="whitespace-nowrap py-2.5 text-right font-medium tabular-nums">
                      ${fmtUsd(m.usd_volume)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">Recent Transactions</h2>
          <div className="mt-4 overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-slate-500 dark:border-slate-800">
                <tr>
                  <th className="pb-2 pr-3 font-medium">Reference</th>
                  <th className="pb-2 pr-3 font-medium">Account</th>
                  <th className="pb-2 pr-3 font-medium">Channel</th>
                  <th className="pb-2 pr-3 text-right font-medium">Amount</th>
                  <th className="pb-2 text-right font-medium">Status</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {recent.map((tx) => (
                  <tr
                    key={tx.transaction_id}
                    onClick={() => onDrillDown?.({ transactionId: tx.transaction_id })}
                    className="cursor-pointer transition hover:bg-slate-50 dark:hover:bg-slate-800/40"
                    title="Inspect double-entry ledger and validation lineage"
                  >
                    <td className="whitespace-nowrap py-2.5 pr-3 font-mono text-[11px] text-indigo-600 dark:text-indigo-300">
                      {tx.reference_number}
                    </td>
                    <td className="whitespace-nowrap py-2.5 pr-3 font-mono text-[11px] text-slate-500">
                      {tx.masked_source_account}
                    </td>
                    <td className="whitespace-nowrap py-2.5 pr-3 text-slate-600 dark:text-slate-300">
                      {tx.channel}
                    </td>
                    <td className="whitespace-nowrap py-2.5 pr-3 text-right font-medium tabular-nums">
                      {fmtUsd(tx.amount)} {tx.currency}
                    </td>
                    <td className="whitespace-nowrap py-2.5 text-right">
                      <StatusBadge status={tx.status} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>
  );
};
