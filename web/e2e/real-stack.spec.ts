/**
 * Story L2-3: the whole journey in a real browser against the REAL containers (web image through nginx, API, worker,
 * database) on synthetic fixture data. Run with e2e/real-stack.config.ts (see there; normally via
 * ./deploy/tests/test_browser_e2e.sh). Skipped unless E2E_REAL_STACK is set.
 *
 * Sign in with a client key -> define a small neighbourhood -> start the run -> progress reaches "finished" ->
 * results: headline summary, at least one chart and the accuracy caveat -> My runs lists the run.
 * Building types used exist in the CI fixture data (tests/fixtures/synthetic_data.py).
 */
import { expect, test } from "@playwright/test";

// Node globals without @types/node (the web tsconfig has no node types).
const env = (globalThis as unknown as { process: { env: Record<string, string | undefined> } }).process.env;
const KEY = env.E2E_CLIENT_KEY ?? "";
// Selector dry run only: lets this spec run against the mock build to check its selectors (no server is involved,
// so nothing about the real stack is proved). Never set in CI.
const DRY_RUN_MOCK = env.E2E_DRY_RUN_MOCK === "1";

test.skip(!env.E2E_REAL_STACK, "needs the running Compose stack (E2E_REAL_STACK=1; see e2e/real-stack.config.ts)");

test("client: compose, run to the end, results with summary, chart and caveat, then My runs", async ({ page }) => {
  expect(KEY, "E2E_CLIENT_KEY must hold a client key from API_KEYS").not.toBe("");
  const name = `Browser test ${new Date().toISOString()}`;

  // --- sign in ---
  await page.goto("/login");
  await page.getByLabel("API key").fill(KEY);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByRole("heading", { level: 1, name: "Define a community composition" })).toBeVisible();
  await expect(page.getByText(/^Signed in as .+ \(client\)$/)).toBeVisible();
  if (!DRY_RUN_MOCK) {
    // The real API client, not the mock (the mock shows this banner).
    await expect(page.getByText("Demo data — not connected to a server")).toHaveCount(0);
  }

  // --- a small neighbourhood: 6 buildings, two building types with the default share ranges, 5 runs ---
  const form = page.getByRole("form", { name: "Your own composition" });
  await form.getByLabel("Composition name").fill(name);
  await form.getByLabel("Total buildings").fill("6");
  await form.getByRole("checkbox", { name: "Include Single-family detached" }).check();
  // The real labels come from the API's building-type catalogue (src/microgrid/community_load/building_types.yaml);
  // the mock catalogue names this type differently.
  await form.getByRole("checkbox", { name: DRY_RUN_MOCK ? "Include Multifamily" : "Include Multifamily, 1-3 stories", exact: true }).check();
  await form.getByLabel("Number of runs (at most)").fill("5");
  await form.getByRole("switch", { name: /convergence/i }).setChecked(false);
  await expect(form.getByRole("button", { name: "Start run" })).toBeEnabled();
  await form.getByRole("button", { name: "Start run" }).click();

  // --- progress until finished ---
  await expect(page).toHaveURL(/\/runs\/[^/]+$/, { timeout: 30_000 });
  const runId = decodeURIComponent(new URL(page.url()).pathname.split("/").pop() ?? "");
  expect(runId).not.toBe("");
  await expect(page.getByText(`Run ${runId}`)).toBeVisible();
  await expect(page.getByRole("progressbar", { name: "Run progress" })).toBeVisible();
  await expect(page.getByRole("heading", { level: 1, name: "Estimate finished" })).toBeVisible({ timeout: 240_000 });

  // --- results ---
  await page.getByRole("link", { name: "View results" }).click();
  await expect(page).toHaveURL(new RegExp(`/results/${runId}$`));
  await expect(page.getByRole("heading", { level: 1, name: `Results for run ${runId}` })).toBeVisible();
  await expect(page.getByRole("note").filter({ hasText: /not validated for engineering or investment decisions/i })).toBeVisible({
    timeout: 60_000,
  });
  const summary = page.getByRole("region", { name: "Summary" });
  await expect(summary).toBeVisible();
  await expect(summary.getByRole("group", { name: /^Peak demand/ })).toBeVisible();
  await expect(summary.getByRole("group", { name: /^Annual energy/ })).toBeVisible();
  await expect(page.getByRole("img", { name: /^Load over the year/ })).toBeVisible();

  // --- My runs lists this run, finished, with the neighbourhood's name ---
  await page.getByRole("navigation", { name: "Main" }).getByRole("link", { name: "My runs" }).click();
  await expect(page.getByRole("heading", { level: 1, name: "My runs" })).toBeVisible();
  const row = page.getByRole("list", { name: "Runs, newest first" }).getByRole("listitem").filter({ hasText: `Run ${runId}` });
  await expect(row).toHaveCount(1);
  await expect(row).toContainText("State: Finished");
  if (!DRY_RUN_MOCK) await expect(row).toContainText(name); // the name the API stored (scenario.name); real stack only
  await expect(row.getByRole("link", { name: "View results" })).toBeVisible();
});
