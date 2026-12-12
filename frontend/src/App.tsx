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

  useEffect(() => {
    bankingApi
      .getHealth()
      .then((h) => setExecutionMode(h.execution_mode))
      .catch(() => setExecutionMode("offline"));
  }, []);

  return (
    <Layout
      activePage={page}
      onSelectPage={setPage}
      darkMode={darkMode}
      onToggleDark={() => setDarkMode((d) => !d)}
      executionMode={executionMode}
    >
      {page === "overview" && <OverviewPage />}
      {page === "transactions" && <TransactionsPage />}
      {page === "streaming" && <StreamingPage />}
      {page === "quality" && <DataQualityPage />}
      {page === "bi" && <BusinessIntelligencePage />}
      {page === "infrastructure" && <InfrastructurePage />}
    </Layout>
  );
};

export default App;
