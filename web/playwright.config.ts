import { defineConfig, devices } from "@playwright/test";

// The smoke flow runs the dashboard (vite dev server, /api proxied to FF_WEB_API_URL) against a
// live control plane: `make failover-up`, then `make web-e2e`. FF_WEB_E2E_BASE_URL points it at a
// dashboard already running instead, such as the Dockerfile.web image. See docs/architecture/web-ui.md.
const port = 5173;
const external = process.env.FF_WEB_E2E_BASE_URL;

export default defineConfig({
  testDir: "e2e",
  timeout: 90_000,
  retries: 0,
  reporter: [["list"], ["html", { open: "never" }]],
  use: {
    baseURL: external ?? `http://127.0.0.1:${port}`,
    trace: "retain-on-failure",
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
  webServer: external
    ? undefined
    : {
        command: `npm run dev -- --host 127.0.0.1 --port ${port} --strictPort`,
        url: `http://127.0.0.1:${port}`,
        reuseExistingServer: !process.env.CI,
        timeout: 60_000,
      },
});
