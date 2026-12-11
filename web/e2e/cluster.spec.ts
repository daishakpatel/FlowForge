import { expect, test } from "@playwright/test";
import { compose, composeCmd, getJSON, key, shot, signIn } from "./helpers";

// 07.02: the Workers & Cluster page. The chaos tests kill containers, so they also need
// FF_WEB_E2E_COMPOSE (for example "docker compose --profile core --profile raft"); the nightly job
// sets it, a laptop run usually does not.
test.skip(!key, "set FF_WEB_E2E_KEY (an operator or admin key) to run against a live control plane");

interface Cluster {
  scheduler: { leader_id: string | null; epoch: number | null };
  raft: { available: boolean } | null;
}
interface Workers {
  items: { worker_id: string; status: string }[];
}

test("shows the scheduler leader the API reports, the quorum and the workers", async ({ page, request }) => {
  const c = await getJSON<Cluster>(request, "/api/v1/cluster/status");
  await signIn(page, "/cluster");
  if (c.scheduler.leader_id) await expect(page.getByText(c.scheduler.leader_id).first()).toBeVisible();
  if (c.raft) await expect(page.getByRole("status", { name: "Quorum" })).toBeVisible();
  await expect(page.getByRole("table", { name: "Workers" })).toBeVisible();
  await shot(page, "cluster");
});

test.describe("chaos", () => {
  test.skip(!composeCmd, "set FF_WEB_E2E_COMPOSE to let the spec kill and restart containers");
  test.describe.configure({ mode: "serial", timeout: 180_000 });

  test("a killed scheduler leader is replaced, and the page shows the new one within 5 s", async ({
    page,
    request,
  }) => {
    const before = await getJSON<Cluster>(request, "/api/v1/cluster/status");
    const old = before.scheduler.leader_id ?? "";
    expect(old).toMatch(/^scheduler-\d$/); // also the Compose service name (FF_SCHED_NODE_ID)
    await signIn(page, "/cluster");
    compose("kill", old);
    try {
      let next = "";
      await expect
        .poll(
          async () => {
            next = (await getJSON<Cluster>(request, "/api/v1/cluster/status")).scheduler.leader_id ?? "";
            return next !== "" && next !== old;
          },
          { timeout: 90_000, intervals: [250] },
        )
        .toBe(true);
      // The API has the new leader: the page must show it within 5 s (event or 5 s poll).
      await expect(page.locator(".facts").getByText(next, { exact: true })).toBeVisible({ timeout: 5_000 });
    } finally {
      compose("start", old);
    }
  });

  test("a killed worker's row turns LOST", async ({ page, request }) => {
    const workers = await getJSON<Workers>(request, "/api/v1/workers");
    const victim = workers.items.find((w) => w.status === "ACTIVE" && /^worker-\d$/.test(w.worker_id));
    test.skip(!victim, "no ACTIVE worker named like a Compose service");
    const id = victim?.worker_id ?? "";
    await signIn(page, "/cluster");
    compose("kill", id);
    try {
      const row = page.getByRole("table", { name: "Workers" }).getByRole("row").filter({ hasText: id });
      await expect(row).toContainText("LOST", { timeout: 90_000 }); // after FF_WORKER_LEASE_TTL
    } finally {
      compose("start", id);
    }
  });
});
