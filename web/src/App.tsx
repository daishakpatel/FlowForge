import { createBrowserRouter, Navigate, type RouteObject } from "react-router";
import { LoginPage, RequireAuth } from "./auth/Login";
import { Layout } from "./components/Layout";
import { Empty, RouteError } from "./components/ui";
import { DefinitionDetailPage, DefinitionsPage } from "./pages/definitions";
import { Placeholder, SettingsPage } from "./pages/misc";
import { RunDetailPage, RunsPage } from "./pages/runs";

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
              { path: "runs/:runId", element: <RunDetailPage /> },
              { path: "definitions", element: <DefinitionsPage /> },
              { path: "definitions/:id", element: <DefinitionDetailPage /> },
              { path: "cluster", element: <Placeholder title="Workers & Cluster" task="07.02" /> },
              { path: "market-data", element: <Placeholder title="Market Data" task="07.02" /> },
              { path: "ai", element: <Placeholder title="AI" task="07.03" /> },
              { path: "settings", element: <SettingsPage /> },
              { path: "*", element: <Empty title="Page not found." /> },
            ],
          },
        ],
      },
    ],
  },
];

export const makeRouter = () => createBrowserRouter(routes);
