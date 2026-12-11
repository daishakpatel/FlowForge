import { createBrowserRouter, Navigate, type RouteObject } from "react-router";
import { LoginPage, RequireAuth } from "./auth/Login";
import { Layout } from "./components/Layout";
import { Empty, RouteError } from "./components/ui";
import { DefinitionDetailPage, DefinitionsPage } from "./pages/definitions";
import { SettingsPage } from "./pages/misc";
import { AIPage } from "./pages/AI/AIPage";
import { ReportPage } from "./pages/AI/ReportPage";
import { ClusterPage } from "./pages/Cluster/ClusterPage";
import { MarketDataPage } from "./pages/MarketData/MarketDataPage";
import { RunsPage } from "./pages/runs";

/** routes is the whole route tree; every page sits under an error boundary with a retry. */
export const routes: RouteObject[] = [
  { path: "/login", element: <LoginPage />, errorElement: <RouteError /> },
  {
    element: <RequireAuth />,
    errorElement: <RouteError />,
    children: [
      {
        element: <Layout />,
        children: [
          {
            errorElement: <RouteError />,
            children: [
              { index: true, element: <Navigate to="/runs" replace /> },
              { path: "runs", element: <RunsPage /> },
              // The run page carries React Flow and dagre, so it loads on first use (its own chunk).
              {
                path: "runs/:runId",
                lazy: async () => ({
                  Component: (await import("./pages/RunDetail/RunDetailPage")).RunDetailPage,
                }),
              },
              { path: "definitions", element: <DefinitionsPage /> },
              { path: "definitions/:id", element: <DefinitionDetailPage /> },
              { path: "cluster", element: <ClusterPage /> },
              { path: "market-data", element: <MarketDataPage /> },
              { path: "ai", element: <AIPage /> },
              { path: "ai/reports/:id", element: <ReportPage /> },
              { path: "settings", element: <SettingsPage /> },
              // Development builds only: the Playwright suite compares the page with the API here.
              ...(import.meta.env.DEV
                ? [
                    {
                      path: "debug/state-diff/:runId",
                      lazy: async () => ({
                        Component: (await import("./pages/RunDetail/StateDiffPage")).StateDiffPage,
                      }),
                    },
                  ]
                : []),
              { path: "*", element: <Empty title="Page not found." /> },
            ],
          },
        ],
      },
    ],
  },
];

export const makeRouter = () => createBrowserRouter(routes);
