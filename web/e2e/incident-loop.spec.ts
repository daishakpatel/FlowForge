import { execSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { apiURL, auth, key, shot, signIn } from "./helpers";

// The 07.03 phase gate, driven by test/e2e/ui_incident_loop_test.go (make test-e2e-ui): the Go
// harness runs FlowForge, the market-data pipeline with its processor paused, and the AI service in
// mock mode, then this spec takes a stalled market-data-demo run through the dashboard:
// failure branch -> AI report -> approval -> recovery.
const definition = process.env.FF_WEB_E2E_AI_DEFINITION ?? "";
const resume = process.env.FF_WEB_E2E_MD_RESUME ?? "";

test.skip(!key || !definition || !resume, "run by the Go harness: make test-e2e-ui");

test("a stalled market-data run is investigated, approved in the dashboard and recovers", async ({
  page,
  request,
}) => {
  test.setTimeout(12 * 60_000);
  const res = await request.post(`${apiURL}/api/v1/workflows/${definition}/runs`, {
    headers: { ...auth, "Idempotency-Key": randomUUID() },
    data: { input: {} },
  });
  expect([200, 201], await res.text()).toContain(res.status());
  const run = (await res.json()) as { id: string };

  // The stall fails wait_for_catchup; the failure branch runs the AI investigation.
  await signIn(page, `/runs/${run.id}`);
  const status = page.locator(".heading-row .badge").first();
  await expect(status).toHaveText("NEEDS_ATTENTION", { timeout: 6 * 60_000 });
  await expect(page.getByText(/AI investigation available/)).toBeVisible({ timeout: 60_000 });
  await shot(page, "ai-run-banner");

  // The report: facts apart from hypotheses, in mock mode, with one PENDING retry_task.
  await page.getByRole("link", { name: /^report [0-9a-f]+/ }).click();
  await expect(page.getByRole("heading", { name: "Observed facts" })).toBeVisible();
  await expect(page.getByText("mock", { exact: true })).toBeVisible();
  const card = page.getByRole("article", { name: /^Approval / });
  await expect(card).toHaveCount(1);
  await expect(card.getByRole("heading", { name: "retry_task" })).toBeVisible();
  await expect(card.getByText(/run .* is NEEDS_ATTENTION/)).toBeVisible();
  await shot(page, "ai-report");

  // The inbox and the nav count show it too.
  const reportURL = page.url();
  await page.getByRole("navigation", { name: "Main" }).getByRole("link", { name: /^AI/ }).click();
  await expect(page.getByRole("article", { name: /^Approval / })).toHaveCount(1);
  await expect(page.getByRole("navigation", { name: "Main" })).toContainText("1 pending approvals");
  await shot(page, "ai-inbox");

  // The processor comes back; an operator approves; FlowForge reruns the task.
  execSync(resume, { stdio: "inherit" });
  await page.goto(reportURL);
  await card.getByRole("button", { name: "Approve" }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Approve" }).click();
  await expect(card.getByText("EXECUTED", { exact: true })).toBeVisible({ timeout: 30_000 });
  await shot(page, "ai-approved");

  await page.goto(`/runs/${run.id}`);
  await expect(status).toHaveText("SUCCEEDED", { timeout: 6 * 60_000 });
  await shot(page, "ai-run-recovered");
});
