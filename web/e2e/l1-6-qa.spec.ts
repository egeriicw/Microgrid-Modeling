// QA L1-6 (see l1-6-qa.config.ts): My runs and Results driven by keyboard at 390 px and 1280 px on the built app
// (mock mode, full-year document: 8,760 hourly + 35,040 15-minute points).
import { expect, test, type Page } from "@playwright/test";

const OUT = "test-results/qa-l1-6";

function watch(page: Page) {
  const problems: string[] = [];
  page.on("console", (m) => {
    if (m.type() === "error") problems.push(`console: ${m.text()} @ ${m.location().url}`);
  });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  page.on("response", (r) => {
    if (r.status() >= 400) problems.push(`HTTP ${r.status()} ${r.url()}`);
  });
  return problems;
}

async function signIn(page: Page) {
  await page.goto("/login");
  await page.getByLabel(/api key/i).fill("client");
  await page.getByRole("button", { name: /sign in/i }).click();
  await expect(page.getByRole("heading", { name: /define a community composition/i })).toBeVisible();
}

/** Tab through the page; for each stop: a description, whether it is on screen, and whether focus is visibly drawn. */
async function tabStops(page: Page, max = 120) {
  // Start sequential navigation at the very top of the document.
  await page.evaluate(() => {
    const a = document.createElement("a");
    a.href = "#";
    a.id = "qa-start";
    a.textContent = "qa start";
    document.body.prepend(a);
    a.focus();
  });
  const stops: { name: string; visibleFocus: boolean; inViewport: boolean }[] = [];
  for (let i = 0; i < max; i++) {
    await page.keyboard.press("Tab");
    const s = await page.evaluate(() => {
      const el = document.activeElement as HTMLElement | null;
      if (!el || el === document.body) return null;
      const cs = getComputedStyle(el);
      const r = el.getBoundingClientRect();
      const ring =
        (cs.outlineStyle !== "none" && parseFloat(cs.outlineWidth) > 0) ||
        cs.boxShadow !== "none" ||
        el.classList.contains("Mui-focusVisible") ||
        !!el.closest(".Mui-focusVisible");
      const name = `${el.tagName.toLowerCase()}[${el.getAttribute("role") ?? ""}] ${(el.getAttribute("aria-label") ?? (el as HTMLInputElement).labels?.[0]?.textContent ?? el.textContent ?? "").trim().slice(0, 50)}`;
      el.scrollIntoView({ block: "center" });
      return { name, visibleFocus: ring, inViewport: r.width > 0 && r.height > 0 };
    });
    if (!s) {
      stops.push({ name: "(body)", visibleFocus: true, inViewport: true });
      break;
    }
    if (s.name.includes("qa start")) break;
    stops.push({ name: s.name, visibleFocus: s.visibleFocus, inViewport: s.inViewport });
  }
  return stops;
}

const noHorizontalScroll = (page: Page) =>
  page.evaluate(() => ({ scroll: document.scrollingElement!.scrollWidth, client: document.scrollingElement!.clientWidth }));

for (const width of [390, 1280]) {
  test(`My runs at ${width} px: list, link to progress/results, keyboard`, async ({ page }) => {
    const problems = watch(page);
    await page.setViewportSize({ width, height: 900 });
    await signIn(page);
    // Empty state first.
    await page.getByRole("link", { name: /my runs/i }).first().click();
    await expect(page.getByText(/you have not started any runs yet/i)).toBeVisible();
    await page.screenshot({ path: `${OUT}/runs-empty-${width}.png`, fullPage: true });
    // One run, started from the composition page.
    await page.goto("/composition");
    await page.getByRole("checkbox", { name: /include single-family detached/i }).check();
    await page.getByRole("button", { name: /start run/i }).click();
    await expect(page.getByRole("progressbar", { name: /run progress/i })).toBeVisible();
    await page.getByRole("link", { name: /my runs/i }).first().click();
    const items = page.getByRole("listitem");
    await expect(items).toHaveCount(1);
    await expect(items.first()).toContainText(/state:/i);
    await page.screenshot({ path: `${OUT}/runs-one-${width}.png`, fullPage: true });
    const stops = await tabStops(page);
    await page.evaluate(() => document.getElementById("qa-start")?.remove());
    console.log(`runs ${width}:`, JSON.stringify(stops));
    expect(stops.some((s) => /view (progress|results|details)/i.test(s.name))).toBe(true);
    expect(stops.filter((s) => !s.visibleFocus).map((s) => s.name)).toEqual([]);
    // Operate the row link by keyboard.
    await page.getByRole("link", { name: /view (progress|results)/i }).focus();
    await page.keyboard.press("Enter");
    await expect(page).toHaveURL(/\/(runs|results)\/[^/]+$/);
    const o = await noHorizontalScroll(page);
    expect(o.scroll).toBeLessThanOrEqual(o.client);
    // The only console error seen in review was /favicon.ico (404): reported, not a screen defect.
    expect(problems.filter((p) => !p.includes("/favicon.ico"))).toEqual([]);
  });

  test(`Results at ${width} px: timing, keyboard, layout`, async ({ page }) => {
    const problems = watch(page);
    await page.setViewportSize({ width, height: 900 });
    await signIn(page);
    const t0 = Date.now();
    await page.goto("/results/demo-run");
    await expect(page.getByRole("region", { name: /summary/i })).toBeVisible({ timeout: 60_000 });
    await expect(page.locator("canvas").first()).toBeVisible();
    await page.waitForFunction(() => document.querySelectorAll("canvas").length >= 5, null, { timeout: 60_000 });
    const firstRender = Date.now() - t0;
    // Switch to 15-minute (35,040 points) and time it.
    const t1 = Date.now();
    await page.getByRole("button", { name: "15-minute", exact: true }).click();
    await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))));
    const quarter = Date.now() - t1;
    console.log(`results ${width}: first render ${firstRender} ms (incl. sign-in redirect + doc generation), 15-minute switch ${quarter} ms`);
    await page.screenshot({ path: `${OUT}/results-${width}.png`, fullPage: true });
    const stops = await tabStops(page, 200);
    await page.evaluate(() => document.getElementById("qa-start")?.remove());
    console.log(`results ${width}: ${stops.length} tab stops`, JSON.stringify(stops));
    // The resolution toggle is one tab stop (roving focus); arrow keys move between Daily / Hourly / 15-minute.
    for (const want of [/15-minute/i, /zoom in/i, /reset zoom/i, /time series chart/i, /show data table/i]) {
      expect(stops.some((s) => want.test(s.name)), String(want)).toBe(true);
    }
    expect(stops.filter((s) => !s.visibleFocus).map((s) => s.name)).toEqual([]);
    // Keyboard operation: Hourly by keyboard, then open a data table with Space.
    await page.getByRole("button", { name: "15-minute", exact: true }).focus();
    await page.keyboard.press("ArrowLeft");
    await expect(page.getByRole("button", { name: "Hourly", exact: true })).toBeFocused();
    await page.keyboard.press("Enter");
    await expect(page.getByRole("button", { name: "Hourly", exact: true })).toHaveAttribute("aria-pressed", "true");
    const tableBox = page.getByRole("checkbox", { name: /show data table/i }).first();
    await tableBox.focus();
    await page.keyboard.press("Space");
    await expect(tableBox).toBeChecked();
    await page.screenshot({ path: `${OUT}/results-table-${width}.png`, fullPage: true });
    const o = await noHorizontalScroll(page);
    expect(o.scroll).toBeLessThanOrEqual(o.client);
    // The only console error seen in review was /favicon.ico (404): reported, not a screen defect.
    expect(problems.filter((p) => !p.includes("/favicon.ico"))).toEqual([]);
  });
}
