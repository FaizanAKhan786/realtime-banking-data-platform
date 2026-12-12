import React, { useEffect, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis
} from "recharts";
import { ErrorPanel, LoadingPanel } from "../components/StateNotice";
import {
  bankingApi,
  BranchMetric,
  ChannelMetric,
  GeographyMetric,
  MerchantMetric,
  SegmentMetric
} from "../services/api";

const fmtUsd = (val: string | number) =>
  Number(val).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });

export const BusinessIntelligencePage: React.FC = () => {
  const [segments, setSegments] = useState<SegmentMetric[]>([]);
  const [merchants, setMerchants] = useState<MerchantMetric[]>([]);
  const [branches, setBranches] = useState<BranchMetric[]>([]);
  const [channels, setChannels] = useState<ChannelMetric[]>([]);
  const [geo, setGeo] = useState<GeographyMetric[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    setLoading(true);
    setError(null);
    try {
      const [s, m, b, c, g] = await Promise.all([
        bankingApi.getCustomerSegments(),
        bankingApi.getTopMerchants(10),
        bankingApi.getBranchPerformance(),
        bankingApi.getPaymentChannels(),
        bankingApi.getGeography()
      ]);
      setSegments(s);
      setMerchants(m);
      setBranches(b);
      setChannels(c);
      setGeo(g);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load BI analytics");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, []);

  if (loading) return <LoadingPanel message="Loading enterprise BI warehouse models..." />;
  if (error) return <ErrorPanel error={error} onRetry={() => void load()} />;

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Customer Segmentation (USD Volume)
          </h2>
          <div className="mt-4 h-72">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={segments.map((s) => ({ ...s, usd_num: Number(s.usd_volume) }))}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="segment" interval={0} tick={{ fontSize: 10 }} />
                <YAxis tick={{ fontSize: 10 }} />
                <Tooltip />
                <Bar dataKey="usd_num" name="USD Volume" fill="#4f46e5" radius={[4, 4, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Geographical Distribution (Synthetic GCC &amp; Global Hubs)
          </h2>
          <div className="mt-4 h-72">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={geo.map((g) => ({ ...g, label: g.city, usd_num: Number(g.usd_volume) }))}
                margin={{ bottom: 24 }}
              >
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis
                  dataKey="label"
                  interval={0}
                  angle={-22}
                  textAnchor="end"
                  height={56}
                  tick={{ fontSize: 10 }}
                />
                <YAxis tick={{ fontSize: 10 }} />
                <Tooltip />
                <Bar dataKey="usd_num" name="USD Volume" fill="#0284c7" radius={[4, 4, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-6 xl:grid-cols-2">
        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">Branch Performance</h2>
          <div className="mt-4 max-h-72 overflow-y-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-slate-500 dark:border-slate-800">
                <tr>
                  <th className="pb-2 pr-2 font-medium">Code</th>
                  <th className="pb-2 pr-2 font-medium">Branch</th>
                  <th className="pb-2 pr-2 font-medium">City</th>
                  <th className="pb-2 pr-2 text-right font-medium">Tx</th>
                  <th className="pb-2 text-right font-medium">USD Volume</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {branches.map((b) => (
                  <tr key={b.branch_id}>
                    <td className="whitespace-nowrap py-2 pr-2 font-mono text-[11px]">{b.branch_code}</td>
                    <td className="py-2 pr-2 font-medium">{b.branch_name}</td>
                    <td className="py-2 pr-2 text-slate-500">{b.city}</td>
                    <td className="py-2 pr-2 text-right tabular-nums">{b.tx_count.toLocaleString()}</td>
                    <td className="whitespace-nowrap py-2 text-right font-medium tabular-nums">
                      ${fmtUsd(b.usd_volume)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm dark:border-slate-800 dark:bg-slate-900">
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Payment Channel Reliability &amp; Merchant Summary
          </h2>
          <div className="mt-4 overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-slate-500 dark:border-slate-800">
                <tr>
                  <th className="pb-2 pr-2 font-medium">Channel</th>
                  <th className="pb-2 pr-2 text-right font-medium">Total Tx</th>
                  <th className="pb-2 pr-2 text-right font-medium">Settled</th>
                  <th className="pb-2 pr-2 text-right font-medium">Success Rate</th>
                  <th className="pb-2 text-right font-medium">USD Volume</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {channels.map((c) => (
                  <tr key={c.channel}>
                    <td className="whitespace-nowrap py-2 pr-2 font-medium">{c.channel}</td>
                    <td className="py-2 pr-2 text-right tabular-nums">{c.tx_count.toLocaleString()}</td>
                    <td className="py-2 pr-2 text-right tabular-nums">{c.settled_count.toLocaleString()}</td>
                    <td className="py-2 pr-2 text-right font-semibold tabular-nums text-emerald-700 dark:text-emerald-300">
                      {c.success_rate_pct.toFixed(2)}%
                    </td>
                    <td className="whitespace-nowrap py-2 text-right tabular-nums">${fmtUsd(c.usd_volume)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p className="mt-4 text-[11px] text-slate-500">
            Top merchant count loaded: {merchants.length} (all synthetic data).
          </p>
        </div>
      </div>
    </div>
  );
};
