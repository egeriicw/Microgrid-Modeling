// Drives the production build in headless Chromium with real mouse events.
// Usage: npm run build && [TOLERANCE=0] node scripts/measure.mjs <label=file> [label=file ...]
import { createRequire } from "node:module";
import { mkdirSync, readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { preview } from "vite";

const { chromium } = createRequire(import.meta.url)("playwright"); // pre-installed, deliberately not a dependency
const root = fileURLToPath(new URL("..", import.meta.url));
const results = `${root}results/`;
mkdirSync(results, { recursive: true });
const cases = process.argv.slice(2).map((a) => a.split(/=(.*)/s).slice(0, 2));
if (!cases.length) throw new Error("Usage: node scripts/measure.mjs <label=file> [label=file ...]");

const server = await preview({ root, preview: { port: 4199, strictPort: true }, logLevel: "error" });
const round = (x, d = 0) => +x.toFixed(d);
const median = (xs) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)];

/** Memory held by this browser's processes, in MB: the page (including the map's worker threads) and the GPU process. */
function processMb() {
  const parent = {}, info = {};
  for (const pid of readdirSync("/proc").filter((d) => /^\d+$/.test(d))) {
    try {
      const status = readFileSync(`/proc/${pid}/status`, "utf8");
      parent[pid] = status.match(/PPid:\s+(\d+)/)[1];
      info[pid] = {
        cmd: readFileSync(`/proc/${pid}/cmdline`, "utf8"),
        now: +(status.match(/VmRSS:\s+(\d+)/)?.[1] ?? 0) / 1024,
        peak: +(status.match(/VmHWM:\s+(\d+)/)?.[1] ?? 0) / 1024,
      };
    } catch { /* the process ended while we were reading */ }
  }
  const ours = Object.keys(info).filter((p) => { while (p && p !== String(process.pid)) p = parent[p]; return p; });
  const biggest = (type) => ours.map((p) => info[p]).filter((i) => i.cmd.includes(type)).sort((a, b) => b.now - a.now)[0];
  const page = biggest("--type=renderer"), gpu = biggest("--type=gpu-process");
  return { page: round(page.now), pagePeak: round(page.peak), gpu: round(gpu?.now ?? 0) };
}

const rows = [];
for (const [label, file] of cases) {
  const browser = await chromium.launch();
  const page = await browser.newPage({ viewport: { width: 1400, height: 900 }, acceptDownloads: true });
  page.on("console", (m) => m.type() === "error" && console.log(label, "console:", m.text()));
  page.on("pageerror", (e) => console.log(label, "pageerror:", e.message));
  page.on("crash", () => console.log(label, "PAGE CRASHED"));
  await page.goto(`http://localhost:4199/?tolerance=${process.env.TOLERANCE ?? 0.375}`);
  await page.waitForFunction(() => window.__spike.map?.map.isStyleLoaded());
  const canvas = await page.locator("[data-testid=map] canvas").first().boundingBox();
  const mid = { x: canvas.x + canvas.width / 2, y: canvas.y + canvas.height / 2 };

  await page.setInputFiles("input[type=file]", file);
  await page.waitForFunction(() => window.__spike.load || window.__spike.error, null, { timeout: 600_000 });
  const load = await page.evaluate(() => window.__spike.load ?? { error: window.__spike.error });
  if (load.error) { console.log(label, load.error); await browser.close(); continue; }
  const cdp = await page.context().newCDPSession(page);
  await cdp.send("HeapProfiler.collectGarbage");
  const heap = (await cdp.send("Runtime.getHeapUsage")).usedSize / 1048576;
  const mem = processMb();
  await page.screenshot({ path: `${results}${label}-city.png` });
  const count = await page.evaluate(() => window.__spike.data.features.length);

  // Frame gaps while dragging and wheel-zooming.
  const frames = async (act) => {
    await page.evaluate(() => {
      window.__gaps = []; let last = performance.now(); window.__run = true;
      const f = (t) => { window.__gaps.push(t - last); last = t; if (window.__run) requestAnimationFrame(f); };
      requestAnimationFrame(f);
    });
    await act();
    const g = await page.evaluate(() => { window.__run = false; return window.__gaps.slice(1).sort((a, b) => a - b); });
    return { median: round(g[Math.floor(g.length / 2)]), p95: round(g[Math.floor(g.length * 0.95)]), max: round(g.at(-1)) };
  };
  const pan = async () => {
    await page.mouse.move(mid.x, mid.y); await page.mouse.down();
    for (let i = 1; i <= 60; i++) { await page.mouse.move(mid.x + 200 * Math.sin(i / 10), mid.y + 2 * i); await page.waitForTimeout(16); }
    await page.mouse.up(); await page.waitForTimeout(500);
  };
  const wheel = async () => {
    await page.mouse.move(mid.x, mid.y);
    for (let i = 0; i < 24; i++) { await page.mouse.wheel(0, i < 12 ? -240 : 240); await page.waitForTimeout(80); }
    await page.waitForTimeout(500);
  };
  const settle = async () => {
    await page.evaluate(() => {
      const m = window.__spike.map.map;
      window.__idle = false; m.once("idle", () => { window.__idle = true; }); m.triggerRepaint();
    });
    await page.waitForFunction(() => window.__idle, null, { timeout: 120_000 });
  };
  const cityPan = await frames(pan);
  const cityZoom = await frames(wheel);
  await settle();

  // Box selection of about 10% of the buildings, at whole-city zoom.
  await page.evaluate(() => { const s = window.__spike; s.map.map.fitBounds(s.data.index.bounds, { padding: 20, animate: false }); });
  await settle();
  const box = await page.evaluate(({ w, h }) => {
    const { map: { map }, data } = window.__spike;
    let lo = 0, hi = 1;
    const at = (f) => {
      const p = [w / 2 - (f * w) / 2, h / 2 - (f * h) / 2, w / 2 + (f * w) / 2, h / 2 + (f * h) / 2].map(Math.round);
      const a = map.unproject([p[0], p[3]]), b = map.unproject([p[2], p[1]]);
      return { p, n: data.index.inRect([a.lng, a.lat, b.lng, b.lat]).length };
    };
    for (let i = 0; i < 14; i++) { const m = (lo + hi) / 2; if (at(m).n < data.features.length / 10) lo = m; else hi = m; }
    return at(hi);
  }, { w: canvas.width, h: canvas.height });
  const boxRuns = [];
  for (let run = 0; run < 3; run++) {
    await page.keyboard.down("Shift");
    await page.mouse.move(canvas.x + box.p[0], canvas.y + box.p[1]); await page.mouse.down();
    await page.mouse.move(mid.x, mid.y); await page.mouse.move(canvas.x + box.p[2], canvas.y + box.p[3]);
    if (run === 2) await page.screenshot({ path: `${results}${label}-box-drag.png` });
    await page.evaluate(() => { window.__spike.select = undefined; });
    await page.mouse.up(); await page.keyboard.up("Shift");
    await page.waitForFunction(() => window.__spike.select, null, { timeout: 120_000 });
    boxRuns.push(await page.evaluate(() => ({ ...window.__spike.select, n: window.__spike.selection.size })));
    if (run < 2) {
      await page.evaluate(() => { window.__spike.select = undefined; });
      await page.getByRole("button", { name: "Clear" }).click();
      await page.waitForFunction(() => window.__spike.select);
    }
  }
  const summary = await page.getByTestId("summary").textContent();
  await page.screenshot({ path: `${results}${label}-box-selected.png` });
  // What the renderer alone would have reported for the same box.
  const rendered = await page.evaluate((p) => {
    const t = performance.now();
    const fs = window.__spike.map.map.queryRenderedFeatures([[p[0], p[1]], [p[2], p[3]]], { layers: ["fill"] });
    return { n: new Set(fs.map((f) => f.id)).size, ms: performance.now() - t };
  }, box.p);
  const [download] = await Promise.all([page.waitForEvent("download"), page.getByRole("button", { name: "Download JSON" }).click()]);
  const saved = JSON.parse(readFileSync(await download.path(), "utf8"));

  // Click selection and movement at street zoom, with the 10% still selected.
  const clicks = [];
  let clickOk = true;
  for (let k = 0; k < 5; k++) {
    const target = await page.evaluate((k) => {
      const { map: { map }, data, selection } = window.__spike;
      const n = data.features.length;
      for (let i = Math.floor((n * (k + 1)) / 7); i < n; i++) {
        const ring = data.features[i].geometry.type === "Polygon" && data.features[i].geometry.coordinates[0];
        if (!ring || selection.has(i)) continue;
        const pts = ring.slice(1), c = [0, 1].map((d) => pts.reduce((s, p) => s + p[d], 0) / pts.length);
        if (data.index.at(...c) !== i) continue;
        map.jumpTo({ center: c, zoom: 17 });
        return i;
      }
    }, k);
    await settle();
    await page.evaluate(() => { window.__spike.select = undefined; });
    await page.mouse.click(mid.x, mid.y);
    await page.waitForFunction(() => window.__spike.select);
    const r = await page.evaluate((i) => ({ ...window.__spike.select, ok: window.__spike.selection.has(i) }), target);
    clicks.push(r.paintedMs); clickOk &&= r.ok;
  }
  await page.screenshot({ path: `${results}${label}-street.png` });
  const streetPan = await frames(pan);
  const streetZoom = await frames(wheel);

  const row = {
    label, count, fileMb: round(statSync(file).size / 1048576, 1),
    parse: round(load.parse), index: round(load.index), draw: round(load.draw), total: round(load.total),
    boxN: boxRuns[0].n, boxLookup: round(median(boxRuns.map((r) => r.lookupMs))), boxPainted: round(median(boxRuns.map((r) => r.paintedMs))),
    renderedN: rendered.n, renderedMs: round(rendered.ms), savedN: saved.count, summary,
    click: round(median(clicks)), clickMax: round(Math.max(...clicks)), clickOk,
    heapMb: round(heap), pageMb: mem.page, pagePeakMb: mem.pagePeak, gpuMb: mem.gpu, cityPan, cityZoom, streetPan, streetZoom,
  };
  rows.push(row);
  console.log(JSON.stringify(row));
  await browser.close();
}
writeFileSync(`${results}results-${cases.map(([l]) => l).join("_")}.json`, JSON.stringify(rows, null, 2));
await server.close();
