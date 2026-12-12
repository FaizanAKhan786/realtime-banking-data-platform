import React from "react";
import { AlertCircle, Database, Loader2 } from "lucide-react";

export const LoadingPanel: React.FC<{ message?: string }> = ({
  message = "Loading banking telemetry..."
}) => (
  <div className="flex min-h-[240px] flex-col items-center justify-center rounded-xl border border-slate-200 bg-white p-8 text-slate-500 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-400">
    <Loader2 className="h-7 w-7 animate-spin text-indigo-600" />
    <p className="mt-3 text-sm font-medium">{message}</p>
  </div>
);

export const ErrorPanel: React.FC<{ error: string; onRetry?: () => void }> = ({
  error,
  onRetry
}) => (
  <div className="rounded-xl border border-rose-200 bg-rose-50 p-6 text-rose-800 dark:border-rose-900 dark:bg-rose-950/40 dark:text-rose-200">
    <div className="flex items-start gap-3">
      <AlertCircle className="mt-0.5 h-5 w-5 shrink-0" />
      <div className="flex-1">
        <h3 className="text-sm font-semibold">Unable to fetch live telemetry</h3>
        <p className="mt-1 text-xs opacity-90">{error}</p>
        {onRetry && (
          <button
            onClick={onRetry}
            className="mt-3 rounded-lg bg-rose-700 px-3 py-1.5 text-xs font-medium text-white hover:bg-rose-800"
          >
            Retry Request
          </button>
        )}
      </div>
    </div>
  </div>
);

export const EmptyPanel: React.FC<{ title: string; subtitle: string }> = ({
  title,
  subtitle
}) => (
  <div className="flex min-h-[200px] flex-col items-center justify-center rounded-xl border border-dashed border-slate-300 bg-white p-8 text-center dark:border-slate-700 dark:bg-slate-900">
    <Database className="h-7 w-7 text-slate-400" />
    <h3 className="mt-3 text-sm font-semibold text-slate-800 dark:text-slate-200">{title}</h3>
    <p className="mt-1 max-w-md text-xs text-slate-500 dark:text-slate-400">{subtitle}</p>
  </div>
);
