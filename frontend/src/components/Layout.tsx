import React from "react";
import {
  Activity,
  BarChart3,
  Building2,
  Cpu,
  LayoutDashboard,
  Moon,
  ShieldCheck,
  Sun,
  Table2
} from "lucide-react";

export type PageId =
  | "overview"
  | "transactions"
  | "streaming"
  | "quality"
  | "bi"
  | "infrastructure";

interface LayoutProps {
  activePage: PageId;
  onSelectPage: (page: PageId) => void;
  darkMode: boolean;
  onToggleDark: () => void;
  executionMode: string;
  children: React.ReactNode;
}

const NAV_ITEMS: Array<{ id: PageId; label: string; icon: React.ComponentType<{ className?: string }> }> = [
  { id: "overview", label: "Executive Overview", icon: LayoutDashboard },
  { id: "transactions", label: "Live Transactions", icon: Table2 },
  { id: "streaming", label: "Streaming Analytics", icon: Activity },
  { id: "quality", label: "Data Quality & DQ", icon: ShieldCheck },
  { id: "bi", label: "Business Intelligence", icon: BarChart3 },
  { id: "infrastructure", label: "Infrastructure Health", icon: Cpu }
];

export const Layout: React.FC<LayoutProps> = ({
  activePage,
  onSelectPage,
  darkMode,
  onToggleDark,
  executionMode,
  children
}) => {
  return (
    <div className={darkMode ? "dark" : ""}>
      <div className="flex min-h-screen bg-slate-50 text-slate-900 dark:bg-slate-950 dark:text-slate-100">
        {/* Dark Enterprise Sidebar */}
        <aside className="flex w-64 shrink-0 flex-col border-r border-slate-800 bg-slate-950 text-slate-200">
          <div className="flex items-center gap-3 border-b border-slate-800 px-5 py-5">
            <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-indigo-600 text-white">
              <Building2 className="h-5 w-5" />
            </div>
            <div>
              <p className="text-sm font-semibold tracking-tight text-white">FinStream CDC</p>
              <p className="text-[11px] text-slate-400">Banking Data Platform</p>
            </div>
          </div>

          <nav className="flex-1 space-y-1 px-3 py-4">
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              const isActive = activePage === item.id;
              return (
                <button
                  key={item.id}
                  onClick={() => onSelectPage(item.id)}
                  className={`flex w-full items-center gap-3 rounded-lg px-3 py-2.5 text-left text-sm font-medium transition-colors ${
                    isActive
                      ? "bg-indigo-600 text-white shadow-sm"
                      : "text-slate-300 hover:bg-slate-900 hover:text-white"
                  }`}
                >
                  <Icon className="h-4 w-4 shrink-0" />
                  <span>{item.label}</span>
                </button>
              );
            })}
          </nav>

          <div className="border-t border-slate-800 p-4 text-xs text-slate-400">
            <div className="flex items-center justify-between">
              <span>Mode</span>
              <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[11px] text-emerald-400">
                {executionMode}
              </span>
            </div>
            <p className="mt-2 text-[11px] text-slate-500">
              100% synthetic banking ledger &amp; CDC telemetry
            </p>
          </div>
        </aside>

        {/* Main Content Area */}
        <div className="flex flex-1 flex-col overflow-hidden">
          <header className="flex items-center justify-between border-b border-slate-200 bg-white px-6 py-4 dark:border-slate-800 dark:bg-slate-900">
            <div>
              <h1 className="text-lg font-semibold tracking-tight text-slate-900 dark:text-white">
                {NAV_ITEMS.find((n) => n.id === activePage)?.label}
              </h1>
              <p className="text-xs text-slate-500 dark:text-slate-400">
                PostgreSQL CDC · Kafka KRaft · Spark Structured Streaming · Delta Lake · DuckDB/ClickHouse
              </p>
            </div>
            <button
              onClick={onToggleDark}
              aria-label="Toggle dark mode"
              className="inline-flex items-center gap-2 rounded-lg border border-slate-200 bg-slate-50 px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-100 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-200"
            >
              {darkMode ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
              <span>{darkMode ? "Light" : "Dark"}</span>
            </button>
          </header>

          <main className="flex-1 overflow-y-auto p-6">{children}</main>
        </div>
      </div>
    </div>
  );
};
