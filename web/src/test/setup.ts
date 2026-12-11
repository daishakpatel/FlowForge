import "@testing-library/jest-dom/vitest";
import { cleanup } from "@testing-library/react";

// jsdom has no ResizeObserver; React Flow (07.02) measures its viewport with one.
if (typeof window !== "undefined" && !("ResizeObserver" in window)) {
  (window as { ResizeObserver?: unknown }).ResizeObserver = class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
}

afterEach(() => {
  cleanup();
  globalThis.sessionStorage?.clear(); // absent in the node environment (sse/stream.test.ts)
});
