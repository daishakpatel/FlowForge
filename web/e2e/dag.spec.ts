import { expect, test } from "@playwright/test";
import { apiURL, auth, key, shot, signIn } from "./helpers";

// 07.02: a six-task run with a failing task shows its retries, ends FAILED exactly as the API has
// it (checked on the dev-only state-diff view), and Retry failed tasks makes a new instance.
test.skip(!key, "set FF_WEB_E2E_KEY (an operator or admin key) to run against a live control plane");

test("a failing task shows its retries, the run ends FAILED as the API has it, and a retry adds an instance", async ({
  page,
  request,
}) => {
  const fast = { max_attempts: 3, strategy: "fixed", initial_delay_ms: 200, max_delay_ms: 200 };
  const created = await request.post(`${apiURL}/api/v1/workflows`, {
    headers: auth,
    data: {
      name: `web-dag-${Date.now()}`,
      on_failure: "fail",
      tasks: [
        { id: "start", type: "echo" },
        { id: "fetch", type: "sleep", depends_on: ["start"], config: { duration_ms: 1500 } },
        { id: "parse", type: "echo", depends_on: ["fetch"] },
        {
          id: "boom",
          type: "fail",
          depends_on: ["fetch"],
          config: { code: "UPSTREAM_DOWN", retryable: true, message: "upstream is down" },
          retry: fast,
        },
        { id: "report", type: "echo", depends_on: ["parse", "boom"] },
        // run_if always draws a conditional edge; it hangs off parse, not boom, so boom stays an
        // unhandled failure and the run ends FAILED (the handled-failure rule, workflow-semantics.md).
        { id: "cleanup", type: "echo", depends_on: ["parse"], run_if: "always" },
      ],
    },
  });
  expect(created.status(), await created.text()).toBe(201);
  const wf = (await created.json()) as { id: string };
  const started = await request.post(`${apiURL}/api/v1/workflows/${wf.id}/runs`, {
    headers: { ...auth, "Idempotency-Key": crypto.randomUUID() },
    data: { input: {} },
  });
  expect(started.status(), await started.text()).toBe(201);
  const run = (await started.json()) as { id: string };

  await signIn(page, `/runs/${run.id}`);
  const node = (k: string) => page.locator(`[data-testid="dag-node"][data-task-key="${k}"]`);
  await expect(page.locator('[data-testid="dag-node"]')).toHaveCount(6);
  await expect(page.locator(".dag-edge-conditional")).toHaveCount(1); // cleanup runs always

  // The run fails live; then the page must agree with the API task by task.
  await expect(page.locator(".heading-row").getByText("FAILED")).toBeVisible({ timeout: 60_000 });
  await expect(node("boom")).toHaveAttribute("data-status", "FAILED");
  await page.goto(`/debug/state-diff/${run.id}`);
  const diff = page.getByTestId("state-diff");
  await expect(diff).toHaveAttribute("data-run-status", "FAILED", { timeout: 15_000 });
  await expect(diff).toHaveAttribute("data-match", "true", { timeout: 15_000 });

  // The failing task's panel lists its three attempts, each with a fencing token and the error.
  await page.goto(`/runs/${run.id}?task=boom`);
  const panel = page.getByRole("complementary", { name: "Task boom" });
  await expect(panel.locator(".timeline li")).toHaveCount(3);
  await expect(panel.getByText("UPSTREAM_DOWN").first()).toBeVisible();
  await shot(page, "run-detail");

  // Retry failed tasks: a confirmed action that makes a new instance of boom.
  await page.getByRole("button", { name: "Retry failed tasks" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Reason").fill("e2e: retry after fixing upstream");
  await dialog.getByRole("button", { name: "Retry failed tasks" }).click();
  await expect(page.getByText("Failed tasks are running again.")).toBeVisible();
  await expect(node("boom")).toContainText("run 2 of 2", { timeout: 30_000 });
  await expect(page.locator(".heading-row").getByText("FAILED")).toBeVisible({ timeout: 60_000 });
});
