import { execFileSync } from "node:child_process";
import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { expect, type APIRequestContext, type Page } from "@playwright/test";

// Shared by the 07.02 specs. Every spec needs a live control plane and an operator or admin key:
//   make failover-up && FF_WEB_E2E_KEY=ff_... make web-e2e
export const key = process.env.FF_WEB_E2E_KEY ?? "";
export const apiURL = process.env.FF_WEB_API_URL ?? "http://127.0.0.1:8080";
export const auth = { Authorization: `Bearer ${key}` };

/** signIn opens path, signs in on the login page it redirects to, and waits for the live stream. */
export async function signIn(page: Page, path: string): Promise<void> {
  await page.goto(path);
  await expect(page).toHaveURL(/\/login$/);
  await page.getByLabel("API key").fill(key);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByRole("status").filter({ hasText: "Live" })).toBeVisible();
}

/** getJSON reads one API resource with the e2e key. */
export async function getJSON<T>(request: APIRequestContext, path: string): Promise<T> {
  const res = await request.get(`${apiURL}${path}`, { headers: auth });
  expect(res.status(), await res.text()).toBe(200);
  return (await res.json()) as T;
}

/**
 * compose runs `$FF_WEB_E2E_COMPOSE <args>` (for example "docker compose --profile core --profile
 * raft"), the chaos specs' way to kill and restart services. It runs without a shell.
 */
export const composeCmd = process.env.FF_WEB_E2E_COMPOSE ?? "";
export function compose(...args: string[]): void {
  const [bin = "docker", ...base] = composeCmd.split(" ").filter(Boolean);
  execFileSync(bin, [...base, ...args], { stdio: "inherit", cwd: "..", timeout: 120_000 });
}

/** shot saves a screenshot for docs/guides/dashboard.md when FF_WEB_E2E_SCREENSHOTS names a folder. */
export async function shot(page: Page, name: string): Promise<void> {
  const dir = process.env.FF_WEB_E2E_SCREENSHOTS;
  if (!dir) return;
  const file = `${dir}/${name}.png`;
  mkdirSync(dirname(file), { recursive: true });
  await page.screenshot({ path: file, fullPage: true });
}
