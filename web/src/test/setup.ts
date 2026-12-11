import "@testing-library/jest-dom/vitest";
import { cleanup } from "@testing-library/react";

afterEach(() => {
  cleanup();
  globalThis.sessionStorage?.clear(); // absent in the node environment (sse/stream.test.ts)
});
