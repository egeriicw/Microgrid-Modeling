// Check a results site in a real browser, for faults that the HTML alone does not show.
//
//     node scripts/check_site_in_browser.js FOLDER [WIDTH ...]        (widths in pixels, default 1440 390 320)
//
// On every page of the site in FOLDER, at every width:
//   * each tab shows its own part of the page and hides the others;
//   * the line of every range can be seen on its bar;
//   * the boxes with warnings and cautions, and every warning in them, can be seen;
//   * no text overlaps another or leaves its card, and the page does not scroll sideways;
//   * an explanation stays open while the pointer moves onto it;
//   * nothing is loaded from outside, and the browser reports no error.
//
// Prints each problem and ends with 1 if there is one, with 2 if it could not check, else with 0. It needs Node and the
// package playwright with its Chromium; it installs nothing. Guide: docs/runbooks/view-stage-1-results.md.
"use strict";

const fs = require("fs");
const path = require("path");
const { pathToFileURL } = require("url");
const { chromium } = require("playwright");

// How the heading of each part begins.
const PARTS = {
  "tab-overview": "1. Summary",
  "tab-homes": "3. Homes",
  "tab-commercial": "4. Commercial buildings",
  "tab-hourly": "Hourly electricity",
  "tab-method": "5. How the place was selected",
};

/** Runs in the page. Returns the problems with what is on show now. */
function look(expected) {
  const found = [];
  const seen = (e) => {
    const box = e.getBoundingClientRect();
    return e.checkVisibility({ opacityProperty: true, visibilityProperty: true }) && box.width > 0 && box.height > 0;
  };
  const colour = (value) => {
    const parts = (value.match(/[\d.]+/g) || []).map(Number);
    return value.startsWith("rgb") ? { rgb: parts.slice(0, 3), alpha: parts[3] ?? 1 } : { rgb: [0, 0, 0], alpha: 0 };
  };
  const light = (rgb) => {
    const [r, g, b] = rgb.map((v) => (v / 255 <= 0.04045 ? v / 255 / 12.92 : ((v / 255 + 0.055) / 1.055) ** 2.4));
    return 0.2126 * r + 0.7152 * g + 0.0722 * b;
  };
  const contrast = (a, b) => {
    const [low, high] = [light(a), light(b)].sort((x, y) => x - y);
    return (high + 0.05) / (low + 0.05);
  };
  const faint = (e) => {
    for (let p = e; p; p = p.parentElement) if (Number(getComputedStyle(p).opacity) < 0.9) return true;
    return false;
  };

  if (expected) {
    const shown = [...document.querySelectorAll(".panel")].filter(seen);
    if (shown.length !== 1) found.push(`${expected.tab} shows ${shown.length} parts of the page, not one`);
    for (const panel of shown) {
      const heading = panel.querySelector("h2")?.textContent ?? "";
      if (!heading.startsWith(expected.heading)) found.push(`${expected.tab} shows the part "${heading}"`);
      if (panel.getAttribute("aria-labelledby") !== expected.tab) found.push(`${expected.tab} does not name its part`);
    }
  }

  for (const box of document.querySelectorAll(".warnings, #warnings")) {
    const panel = box.closest(".panel");
    if (panel && !seen(panel)) continue;
    const name = box.getAttribute("aria-label") || box.querySelector("h3")?.textContent;
    for (const e of [box, ...box.querySelectorAll("h2, h3, li")]) {
      const style = getComputedStyle(e);
      const ink = colour(style.color);
      const back = colour(getComputedStyle(box).backgroundColor);
      const on = back.alpha ? back.rgb : [255, 255, 255];
      const said = e.textContent.slice(0, 40);
      if (!seen(e) || faint(e)) found.push(`a warning cannot be seen: "${name}": ${said}`);
      else if (ink.alpha < 0.9 || contrast(ink.rgb, on) < 4.5) found.push(`a warning is too pale: "${name}": ${said}`);
      else if (e.scrollHeight > e.clientHeight + 2 && style.overflowY !== "visible") found.push(`a warning is cut off: "${name}"`);
    }
  }

  for (const svg of document.querySelectorAll("figure svg[role=img]")) {
    if (!svg.checkVisibility()) continue;
    const title = svg.closest("figure").querySelector("figcaption").textContent;
    const bars = [...svg.querySelectorAll(".bar")].map((b) => [b.getBoundingClientRect(), colour(getComputedStyle(b).fill)]);
    for (const line of svg.querySelectorAll(".whisker")) {
      const style = getComputedStyle(line);
      const ink = colour(style.stroke);
      const box = line.getBoundingClientRect();
      const bar = bars.find(([b]) => b.top <= box.top + 1 && b.bottom >= box.bottom - 1);
      const gone = !line.checkVisibility({ opacityProperty: true, visibilityProperty: true }) || faint(line);
      if (gone || ink.alpha * Number(style.strokeOpacity) < 0.9 || parseFloat(style.strokeWidth) < 1) {
        found.push(`a range line cannot be seen in "${title}"`);
      } else if (!bar) {
        found.push(`a range line is not on a bar in "${title}"`);
      } else if (contrast(ink.rgb, bar[1].rgb) < 3 || contrast(ink.rgb, [255, 255, 255]) < 3) {
        found.push(`a range line is too pale in "${title}"`);
      }
    }
    if (svg.querySelector(".whisker") && !seen(svg.closest("figure").querySelector(".legend"))) {
      found.push(`the range lines are not explained in "${title}"`);
    }
    const card = svg.closest("figure").getBoundingClientRect();
    const texts = [...svg.querySelectorAll("text")].map((t) => [t.getBoundingClientRect(), t.textContent]);
    const drawn = texts.filter(([b]) => b.width > 0);
    for (const [b, words] of drawn) {
      if (b.right > card.right + 1 || b.left < card.left - 1) found.push(`text leaves its card in "${title}": ${words}`);
    }
    drawn.forEach(([a, one], i) => {
      for (const [b, other] of drawn.slice(i + 1)) {
        const over = a.left < b.right - 1 && b.left < a.right - 1 && a.top + 3 < b.bottom && b.top + 3 < a.bottom;
        if (over) found.push(`text overlaps in "${title}": ${one} | ${other}`);
      }
    });
  }

  const wide = document.documentElement.scrollWidth;
  if (wide > document.documentElement.clientWidth) found.push(`the page scrolls sideways: it is ${wide} pixels wide`);
  return [...new Set(found)];
}

/** Whether an explanation stays while the pointer goes from its mark onto it. */
async function explanationStays(page) {
  const marks = page.locator("[data-tip]:visible");
  if (!(await marks.count())) return [];
  await marks.first().scrollIntoViewIfNeeded();
  await marks.first().hover();
  const tip = page.locator("#tip");
  if (!(await tip.isVisible())) return ["a mark is not explained when the pointer is on it"];
  const box = await tip.boundingBox();
  await page.mouse.move(box.x + Math.min(20, box.width / 2), box.y + box.height / 2, { steps: 8 });
  await page.waitForTimeout(600);
  const stays = await tip.isVisible();
  await page.keyboard.press("Escape");
  if (await tip.isVisible()) return ["an explanation does not close with Escape"];
  return stays ? [] : ["an explanation closes when the pointer moves onto it"];
}

async function main() {
  const [folder, ...given] = process.argv.slice(2);
  const widths = given.length ? given.map(Number) : [1440, 390, 320];
  if (!folder || widths.some((w) => !(w >= 200))) throw new Error("usage: check_site_in_browser.js FOLDER [WIDTH ...]");
  const files = JSON.parse(fs.readFileSync(path.join(folder, "site.json"), "utf-8")).files;
  const pages = files.filter((name) => name.endsWith(".html"));
  if (!pages.some((name) => /^(place|state)-/.test(name))) throw new Error(`${folder} has no page of a place`);
  const start = pathToFileURL(path.resolve(folder)).href + "/";

  const browser = await chromium.launch();
  let problems = 0;
  let views = 0;
  try {
    for (const width of widths) {
      const context = await browser.newContext({ viewport: { width, height: 900 } });
      for (const name of pages) {
        const page = await context.newPage();
        const heard = new Set();
        page.on("console", (m) => ["error", "warning"].includes(m.type()) && heard.add(`the browser says: ${m.text()}`));
        page.on("pageerror", (e) => heard.add(`a script failed: ${e}`));
        page.on("requestfailed", (r) => heard.add(`not loaded: ${r.url()}`));
        page.on("request", (r) => {
          if (!r.url().startsWith(start) && !r.url().startsWith("data:")) heard.add(`loaded from outside: ${r.url()}`);
        });
        await page.goto(start + name);
        const report = (tab, found) => {
          views += 1;
          for (const f of found) {
            problems += 1;
            console.log(`${name}${tab ? ` ${tab}` : ""} at ${width}: ${f}`);
          }
        };
        const tabs = await page.$$eval(".tabs a", (all) => all.map((a) => a.id));
        if (/^(place|state)-/.test(name) && tabs.join() !== Object.keys(PARTS).join()) {
          report("", [`the tabs are ${tabs.join(", ") || "missing"}`]);
        }
        for (const tab of tabs) {
          await page.click(`#${tab}`);
          report(tab, await page.evaluate(look, { tab, heading: PARTS[tab] }));
        }
        if (!tabs.length) report("", await page.evaluate(look, null));
        report("", [...(await explanationStays(page)), ...heard]);
        await page.close();
      }
      await context.close();
    }
  } finally {
    await browser.close();
  }
  console.log(`${pages.length} pages at ${widths.join(", ")} pixels, ${views} views: ${problems} problems`);
  return problems ? 1 : 0;
}

main().then(
  (code) => (process.exitCode = code),
  (error) => {
    console.error(`error: ${error.message}`);
    process.exitCode = 2;
  },
);
