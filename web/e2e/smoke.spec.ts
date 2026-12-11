import { expect, test } from "@playwright/test";

// The 07.01 smoke flow: sign in, start a run from its definition, and watch it reach SUCCEEDED on
// the run page by a live update. It needs a running control plane and an operator or admin key:
//   make failover-up && make web-e2e
const key = process.env.FF_WEB_E2E_KEY ?? "";
const api = process.env.FF_WEB_API_URL ?? "http://127.0.0.1:8080";

test.skip(!key, "set FF_WEB_E2E_KEY (an operator or admin key) to run against a live control plane");

test("sign in, start a run and see it succeed live", async ({ page, request }) => {
  // A two-task workflow whose first task sleeps, so the page shows the run in progress first.
  const name = `web-smoke-${Date.now()}`;
  const created = await request.post(`${api}/api/v1/workflows`, {
    headers: { Authorization: `Bearer ${key}` },
    data: {
      name,
      on_failure: "fail",
      tasks: [
        { id: "wait", type: "sleep", config: { duration_ms: 2000 } },
        { id: "done", type: "echo", depends_on: ["wait"] },
      ],
    },
  });
  expect(created.status(), await created.text()).toBe(201);
  const wf = (await created.json()) as { id: string };

  await page.goto(`/definitions/${wf.id}`);
  await expect(page).toHaveURL(/\/login$/);
  await page.getByLabel("API key").fill(key);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByRole("heading", { name: new RegExp(name) })).toBeVisible();
  await expect(page.getByRole("status").filter({ hasText: "Live" })).toBeVisible();

  await page.getByRole("button", { name: "Start run" }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Start run" }).click();
  await expect(page).toHaveURL(/\/runs\/run_/);

  // The run page never polls while the stream is live: SUCCEEDED arrives through an event.
  const heading = page.locator(".heading-row");
  await expect(heading.getByText("SUCCEEDED")).toBeVisible({ timeout: 60_000 });
  await expect(page.getByRole("cell", { name: "done" })).toBeVisible();
  await expect(page.getByRole("status").filter({ hasText: "Live" })).toBeVisible();
});
