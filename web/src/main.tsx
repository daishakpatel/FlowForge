import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { RouterProvider } from "react-router";
import { ApiError, configureApi } from "./api/client";
import { makeRouter } from "./App";
import { sessionApi, useSession } from "./auth/session";
import "./styles.css";

// A rejected key ends the session; RequireAuth then sends the user to /login.
configureApi(sessionApi);

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 10_000, // live updates invalidate what changed; this only spares remounts
      // Retry only what may pass next time: not a 4xx, which will fail the same way.
      retry: (n, err) => n < 2 && !(err instanceof ApiError && err.status >= 400 && err.status < 500),
    },
  },
});

const root = document.getElementById("root");
if (!root) throw new Error("index.html has no #root element");
// A signed-out session leaves no data behind for the next key used in this tab.
useSession.subscribe((s, prev) => {
  if (prev.token && !s.token) queryClient.clear();
});

createRoot(root).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={makeRouter()} />
    </QueryClientProvider>
  </StrictMode>,
);
