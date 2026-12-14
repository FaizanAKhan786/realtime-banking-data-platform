import React, { useEffect, useState } from "react";
import { Layout, PageId } from "./components/Layout";
import { BusinessIntelligencePage } from "./pages/BusinessIntelligencePage";
import { DataQualityPage } from "./pages/DataQualityPage";
import { InfrastructurePage } from "./pages/InfrastructurePage";
import { OverviewPage } from "./pages/OverviewPage";
import { StreamingPage } from "./pages/StreamingPage";
import { TransactionsPage } from "./pages/TransactionsPage";
import { bankingApi } from "./services/api";

export const App: React.FC = () => {
  const [page, setPage] = useState<PageId>("overview");
  const [darkMode, setDarkMode] = useState(false);
  const [executionMode, setExecutionMode] = useState("lightweight");
  const [drillDown, setDrillDown] = useState<{
    currency?: string;
    status?: string;
    transactionId?: string;
  }>({});

  useEffect(() => {
    bankingApi
      .getHealth()
      .then((h) => setExecutionMode(h.execution_mode))
      .catch(() => setExecutionMode("offline"));
  }, []);

  const handleDrillDown = (target: { currency?: string; status?: string; transactionId?: string }) => {
    setDrillDown(target);
    setPage("transactions");
  };

  return (
    <Layout
      activePage={page}
      onSelectPage={(next) => {
        setDrillDown({});
        setPage(next);
      }}
      darkMode={darkMode}
      onToggleDark={() => setDarkMode((d) => !d)}
      executionMode={executionMode}
    >
      {page === "overview" && <OverviewPage onDrillDown={handleDrillDown} />}
      {page === "transactions" && (
        <TransactionsPage
          initialCurrency={drillDown.currency}
          initialStatus={drillDown.status}
          initialTxId={drillDown.transactionId}
        />
      )}
      {page === "streaming" && <StreamingPage />}
      {page === "quality" && <DataQualityPage />}
      {page === "bi" && <BusinessIntelligencePage />}
      {page === "infrastructure" && <InfrastructurePage />}
    </Layout>
  );
};

export default App;
