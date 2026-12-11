import { execSync } from "node:child_process";
import { expect, test } from "@playwright/test";
import { getJSON, key, shot, signIn } from "./helpers";

// 07.02: pausing the market-data processor shows on the Market Data page within 10 s. Compose has
// no processor, so this needs one running against the API's TimescaleDB and Kafka, and the shell
// commands that pause and resume it (trusted local configuration, for example
// "docker pause md-processor" and "docker unpause md-processor"):
//   FF_WEB_E2E_MD_PAUSE=... FF_WEB_E2E_MD_RESUME=... make web-e2e
const pause = process.env.FF_WEB_E2E_MD_PAUSE ?? "";
const resume = process.env.FF_WEB_E2E_MD_RESUME ?? "";

test.skip(!key, "set FF_WEB_E2E_KEY (an operator or admin key) to run against a live control plane");
test.skip(!pause || !resume, "set FF_WEB_E2E_MD_PAUSE and FF_WEB_E2E_MD_RESUME to pause the processor");

interface Pipeline {
  lag: { total: number } | null;
}

test("a paused processor shows as growing lag and stale data within 10 s", async ({ page, request }) => {
  test.setTimeout(120_000);
  await signIn(page, "/market-data");
  const lagStat = page.locator(".stat").filter({ hasText: "Consumer lag" }).locator(".stat-value");
  const newest = page.locator(".stat").filter({ hasText: "Newest tick" }).locator(".stat-value");
  await expect(lagStat).not.toHaveText("—");
  const before = (await getJSON<Pipeline>(request, "/api/v1/marketdata/pipeline")).lag?.total ?? 0;
  const ageBefore = await newest.textContent();
  await shot(page, "market-data");

  execSync(pause, { stdio: "inherit" });
  try {
    // The producer keeps writing while nothing consumes: lag rises and the newest tick ages.
    await expect
      .poll(async () => Number((await lagStat.textContent())?.replaceAll(",", "") ?? 0), { timeout: 10_000 })
      .toBeGreaterThan(before);
    await expect(newest).not.toHaveText(ageBefore ?? "", { timeout: 10_000 });
  } finally {
    execSync(resume, { stdio: "inherit" });
  }
});
