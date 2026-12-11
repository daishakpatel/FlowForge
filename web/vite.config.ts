import react from "@vitejs/plugin-react";
import type { ProxyOptions } from "vite";
import { defineConfig } from "vitest/config";

// The dev server proxies /api to a FlowForge API (FF_WEB_API_URL, default the Compose API on
// 127.0.0.1:8080), so the browser talks to one origin and the API needs no CORS.
const api = process.env.FF_WEB_API_URL ?? "http://127.0.0.1:8080";

const proxy: Record<string, ProxyOptions> = {
  "/api": {
    target: api,
    changeOrigin: true,
    // Node holds a response's headers until its first body byte, and the event stream's first
    // byte may be a 15 s keep-alive away: send an event stream's headers at once. (nginx in
    // Dockerfile.web forwards them as they arrive.)
    configure: (p) =>
      p.on("proxyRes", (proxyRes, _req, res) => {
        if (proxyRes.headers["content-type"]?.startsWith("text/event-stream")) {
          queueMicrotask(() => res.flushHeaders()); // after the proxy has copied status and headers
        }
      }),
  },
};

export default defineConfig({
  plugins: [react()],
  server: { port: 5173, strictPort: true, proxy },
  preview: { port: 4173, strictPort: true, proxy },
  build: { sourcemap: true, reportCompressedSize: true },
  test: {
    environment: "jsdom",
    globals: true,
    setupFiles: ["src/test/setup.ts"],
    include: ["src/**/*.test.{ts,tsx}"],
    restoreMocks: true,
  },
});
