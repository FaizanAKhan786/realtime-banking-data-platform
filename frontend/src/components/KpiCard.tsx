import React from "react";
import { LucideIcon } from "lucide-react";

interface KpiCardProps {
  title: string;
  value: string | number;
  subtitle?: string;
  icon: LucideIcon;
  accent?: "indigo" | "emerald" | "amber" | "rose" | "slate";
}

const ACCENT_MAP: Record<NonNullable<KpiCardProps["accent"]>, string> = {
  indigo: "bg-indigo-50 text-indigo-700 dark:bg-indigo-950/60 dark:text-indigo-300",
  emerald: "bg-emerald-50 text-emerald-700 dark:bg-emerald-950/60 dark:text-emerald-300",
  amber: "bg-amber-50 text-amber-700 dark:bg-amber-950/60 dark:text-amber-300",
  rose: "bg-rose-50 text-rose-700 dark:bg-rose-950/60 dark:text-rose-300",
  slate: "bg-slate-100 text-slate-700 dark:bg-slate-800 dark:text-slate-300"
};

export const KpiCard: React.FC<KpiCardProps> = ({
  title,
  value,
  subtitle,
  icon: Icon,
  accent = "indigo"
}) => (
  <div className="min-w-0 overflow-hidden rounded-xl border border-slate-200 bg-white p-5 shadow-sm transition-shadow hover:shadow-md dark:border-slate-800 dark:bg-slate-900">
    <div className="flex items-start justify-between gap-3">
      <div className="min-w-0 flex-1">
        <p className="truncate text-xs font-medium uppercase tracking-wider text-slate-500 dark:text-slate-400">
          {title}
        </p>
        <p className="mt-2 truncate text-2xl font-semibold tracking-tight text-slate-900 tabular-nums dark:text-slate-100">
          {value}
        </p>
        {subtitle && (
          <p className="mt-1 truncate text-xs text-slate-500 dark:text-slate-400">{subtitle}</p>
        )}
      </div>
      <div className={`shrink-0 rounded-lg p-2.5 ${ACCENT_MAP[accent]}`}>
        <Icon className="h-5 w-5" />
      </div>
    </div>
  </div>
);
