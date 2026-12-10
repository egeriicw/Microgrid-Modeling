// QA L1-6a (independent review): REAL engine results documents (run_scenario(...).to_dict() on the synthetic
// fixtures) fed through the web's mapping, chart-option builders and summary. Every number the screen shows must be
// the engine's field (or an exact unit conversion of it).
//
// The documents are ~11-15 MB each, so they are generated, not committed:
//   uv run --extra dev python web/e2e/l1-6-gen-engine-docs.py /tmp/l1-6-docs
//   QA_ENGINE_DOCS=/tmp/l1-6-docs npm --prefix web exec -- vitest run src/qa/l1-6-engine-doc.test.tsx
// Without QA_ENGINE_DOCS this suite is skipped (it says so); the always-on checks are in l1-6-shapes.test.tsx.
import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { resultsFromApi } from "../api/mapping";
import type { Envelope, ResultsData } from "../api/types";
import { buildLoadDurationOption, buildSeasonalOption, buildTimeSeriesOption, HOUR_LABELS, SEASON_DEFS } from "../features/results/chartOptions";
import { ResultsSummary } from "../features/results/ResultsSummary";

declare const process: { env: Record<string, string | undefined> };
const nodeImport = (name: string) => import(/* @vite-ignore */ `node:${name}`);
const DIR = process.env.QA_ENGINE_DOCS;

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Doc = any;
const docs: Record<string, Doc> = {};
if (DIR) {
  const { readdirSync, readFileSync } = (await nodeImport("fs")) as { readdirSync(p: string): string[]; readFileSync(p: string, e: "utf8"): string };
  for (const f of readdirSync(DIR)) if (f.endsWith(".json")) docs[f.slice(0, -5)] = JSON.parse(readFileSync(`${DIR}/${f}`, "utf8"));
}
const names = Object.keys(docs).sort();
const fmt = (v: number, d = 1) => v.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
const asNum = (a: (number | null)[]) => a.map((v) => (v === null ? Number.NaN : v));
const same = (got: ArrayLike<number>, want: (number | null)[], what: string) => {
  expect(got.length, what).toBe(want.length);
  expect(Array.from(got), what).toEqual(asNum(want));
};
const sameEnv = (got: Envelope, want: Doc, what: string) => {
  same(got.mean, want.mean_kw, `${what} mean`);
  same(got.p10, want.p10_kw, `${what} p10`);
  same(got.p50, want.p50_kw, `${what} p50`);
  same(got.p90, want.p90_kw, `${what} p90`);
};

describe.skipIf(!DIR)("L1-6a against real engine documents (QA_ENGINE_DOCS)", () => {
  it("found the generated documents", () => {
    expect(names.length).toBeGreaterThanOrEqual(11);
  });

  describe.each(names)("%s", (name) => {
    const doc = docs[name];
    const r = doc.results;
    const data: ResultsData = resultsFromApi("qa", structuredClone(doc));

    it("hourly view = the engine's hourly envelopes, exactly (kW), on an unshifted wall-clock axis", () => {
      for (const part of ["total", "residential", "commercial"] as const) same(data.hourly[part], r.envelopes.hourly[part].mean_kw, `hourly ${part}`);
      same(data.hourly.p10, r.envelopes.hourly.total.p10_kw, "hourly p10");
      same(data.hourly.p50, r.envelopes.hourly.total.p50_kw, "hourly p50");
      same(data.hourly.p90, r.envelopes.hourly.total.p90_kw, "hourly p90");
      expect(data.hourly.ts.length).toBe(r.time.hourly.count);
      expect(data.hourly.ts[0]).toBe(Date.UTC(2018, 0, 1));
      expect(data.hourly.stepMs).toBe(3_600_000);
      const opt = buildTimeSeriesOption({ results: data, resolution: "1h", showBand: true, showTemperature: true }) as Doc;
      expect(opt.dataset.source.total).toEqual(r.envelopes.hourly.total.mean_kw);
      expect(opt.dataset.source.p10).toEqual(r.envelopes.hourly.total.p10_kw);
      expect(opt.dataset.source.p50).toEqual(r.envelopes.hourly.total.p50_kw);
      // The band is drawn as p10 + (p90 - p10): the top edge must be the engine's P90.
      expect(opt.dataset.source.span).toEqual(r.envelopes.hourly.total.p90_kw.map((v: number, i: number) => v - r.envelopes.hourly.total.p10_kw[i]));
      expect(opt.yAxis[0].name).toBe("kW");
      expect(opt.useUTC).toBe(true);
    });

    it("15-minute view = the engine's 15-minute envelopes (already kW: hour-mean of 4 quarter values = the hourly kW)", () => {
      if (r.envelopes["15min"] === null) {
        expect(data.quarterHour).toBeNull();
        return;
      }
      const q = data.quarterHour!;
      for (const part of ["total", "residential", "commercial"] as const) same(q[part], r.envelopes["15min"][part].mean_kw, `15min ${part}`);
      same(q.p10, r.envelopes["15min"].total.p10_kw, "15min p10");
      same(q.p90, r.envelopes["15min"].total.p90_kw, "15min p90");
      expect(q.stepMs).toBe(900_000);
      expect(q.ts.length).toBe(4 * data.hourly.ts.length);
      // Units: if the 15-minute series were kWh per interval, this ratio would be 1/4.
      for (const h of [0, 1000, 5000, 8759]) {
        const avg = (q.total[4 * h] + q.total[4 * h + 1] + q.total[4 * h + 2] + q.total[4 * h + 3]) / 4;
        expect(avg).toBeCloseTo(data.hourly.total[h], 3);
      }
      const opt = buildTimeSeriesOption({ results: data, resolution: "15min", showBand: true, showTemperature: false }) as Doc;
      expect(opt.dataset.source.total).toEqual(r.envelopes["15min"].total.mean_kw);
      expect(opt.dataset.source.ts.length).toBe(r.time["15min"].count);
      expect(opt.yAxis[0].name).toBe("kW");
    });

    it("temperature: engine hourly / 15-minute values, or null with the engine's reason", () => {
      const t = r.temperature;
      if (t.available) {
        same(data.hourly.temperature!, t.hourly, "hourly temperature");
        if (data.quarterHour) same(data.quarterHour.temperature!, t["15min"], "15-min temperature");
        expect(data.temperatureNote).toBeNull();
      } else {
        expect(data.hourly.temperature).toBeNull();
        expect(data.temperatureNote).toBe(t.reason);
      }
    });

    it("load-duration, seasonal and per-type views are the engine's fields (or null when absent)", () => {
      if (!r.load_duration) expect(data.loadDuration).toBeNull();
      else for (const p of ["total", "residential", "commercial"] as const) sameEnv(data.loadDuration![p], r.load_duration.hourly[p], `ldc ${p}`);
      if (!r.seasonal_daily) expect(data.seasonal).toBeNull();
      else
        for (const p of ["total", "residential", "commercial"] as const)
          for (const s of ["winter", "spring", "summer", "fall"] as const) sameEnv(data.seasonal![p][s], r.seasonal_daily.profiles[p][s], `seasonal ${p} ${s}`);
      if (!r.by_building_type) expect(data.byType).toBeNull();
      else {
        expect(data.byType!.map((t) => t.name)).toEqual(Object.keys(r.by_building_type));
        for (const t of data.byType!) {
          expect(t.meanAnnualEnergyKwh).toBe(r.by_building_type[t.name].mean_annual_energy_kwh);
          expect(t.source).toBe(r.by_building_type[t.name].source);
          sameEnv(t.hourly, r.by_building_type[t.name].hourly, `type ${t.name}`);
        }
      }
    });

    it("load-duration x axis: first point is the highest hour (1/n of hours), last is 100%; y is the engine curve", () => {
      if (!data.loadDuration) return;
      const n = r.load_duration.hourly.total.mean_kw.length;
      const opt = buildLoadDurationOption(data.loadDuration) as Doc;
      const total = opt.series.find((s: Doc) => s.name === "Total");
      expect(total.data[0]).toEqual([100 / n, r.load_duration.hourly.total.mean_kw[0]]);
      expect(total.data[n - 1]).toEqual([100, r.load_duration.hourly.total.mean_kw[n - 1]]);
      expect(r.load_duration.hourly.total.mean_kw[0]).toBeGreaterThanOrEqual(r.load_duration.hourly.total.mean_kw[n - 1]);
    });

    it("seasonal chart: season names match the engine's month lists; hour h is labelled h:00", () => {
      if (!data.seasonal) return;
      const opt = buildSeasonalOption(data.seasonal) as Doc;
      expect(r.seasonal_daily.hours).toEqual(Array.from({ length: 24 }, (_, h) => h));
      expect(opt.xAxis.data).toEqual(HOUR_LABELS);
      expect(HOUR_LABELS[r.seasonal_daily.hours[13]]).toBe("13:00");
      for (const [season, months] of Object.entries(r.seasonal_daily.seasons) as [keyof typeof SEASON_DEFS, string[]][]) {
        expect(SEASON_DEFS[season].name).toContain(`${months[0]}-${months[2]}`);
        const s = opt.series.find((x: Doc) => x.name === SEASON_DEFS[season].name);
        expect(s.data).toEqual(r.seasonal_daily.profiles.total[season].mean_kw);
      }
    });

    it("headline: P50 with the P10 to P90 range from results.scalars, kWh/1000 = MWh, fraction*100 = %", () => {
      render(<ResultsSummary data={data} />);
      const box = screen.getByRole("region", { name: /summary/i });
      expect(box).toHaveTextContent(`Simulated neighbourhoods used: ${r.n_runs}`);
      const s = r.scalars;
      if (!s) {
        expect(box).toHaveTextContent(/not available for this run/i);
        return;
      }
      const peak = within(box).getByRole("group", { name: /peak demand/i });
      expect(peak).toHaveTextContent(`${fmt(s.peak_kw.p50)} kW`);
      if (r.n_runs === 1) {
        // One neighbourhood has no range (fix pass): the screen must say so and print none.
        expect(box).toHaveTextContent(/only one neighbourhood was simulated/i);
        expect(box).not.toHaveTextContent(/Range:/);
        return;
      }
      expect(peak).toHaveTextContent(`Range: ${fmt(s.peak_kw.p10)} to ${fmt(s.peak_kw.p90)} kW`);
      const e = within(box).getByRole("group", { name: /annual energy/i });
      expect(e).toHaveTextContent(`${fmt(s.annual_energy_kwh.p50 / 1000)} MWh`);
      expect(e).toHaveTextContent(`Range: ${fmt(s.annual_energy_kwh.p10 / 1000)} to ${fmt(s.annual_energy_kwh.p90 / 1000)} MWh`);
      const lf = within(box).getByRole("group", { name: /load factor/i });
      expect(lf).toHaveTextContent(`${fmt(s.load_factor.p50 * 100)}%`);
      expect(lf).toHaveTextContent(`Range: ${fmt(s.load_factor.p10 * 100)}% to ${fmt(s.load_factor.p90 * 100)}%`);
      // The engine's peak is the highest HOURLY value of each run's hourly profile: the words must say "hour".
      expect(peak).toHaveTextContent(/hour/i);
    });

    it("convergence state shown matches what the engine actually did", () => {
      render(<ResultsSummary data={data} />);
      const box = screen.getByRole("region", { name: /summary/i });
      const c = doc.convergence;
      const mode = doc.config_snapshot?.ensemble?.mode;
      if (c.checks.length > 0 && c.converged === true) expect(box).toHaveTextContent(/convergence: converged/i);
      else if (c.checks.length > 0 && c.converged === false) expect(box).toHaveTextContent(/convergence: not converged/i);
      else {
        expect(box).toHaveTextContent(/convergence: not checked/i);
        // "A fixed number was simulated" is only true for a fixed-mode run.
        if (mode !== "fixed") expect(box).not.toHaveTextContent(/fixed number/i);
      }
    });

    it("the range wording is only claimed when it describes the simulated neighbourhoods", () => {
      // "About 8 in 10 simulated neighbourhoods fall in this range" cannot be true for 1 neighbourhood.
      if (r.n_runs !== 1) return;
      render(<ResultsSummary data={data} />);
      expect(screen.getByRole("region", { name: /summary/i })).not.toHaveTextContent(/8 in 10/);
    });
  });
});

describe.runIf(!DIR)("L1-6a real engine documents", () => {
  it("skipped: set QA_ENGINE_DOCS (see the header of this file)", () => {
    expect(DIR).toBeUndefined();
  });
});
