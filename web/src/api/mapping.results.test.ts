// L1-6a: every number the results screen draws comes from a field of the engine's results document. These tests tie
// each mapped value to its document field (docs/reference/results-schema.md) using the mock's engine-shaped document.
import { describe, expect, it } from "vitest";
import { generateResultsDocument } from "./fixtures";
import { resultsFromApi, runSummaryFromApi } from "./mapping";
import { SEASONS } from "./types";

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Doc = any;
const fresh = (): Doc => structuredClone(generateResultsDocument({ points: 96 * 4, seed: 11 }));
const arr = (a: ArrayLike<number>) => Array.from(a);

describe("resultsFromApi: hourly and 15-minute come from their own envelopes (never one from the other)", () => {
  it("hourly view = results.envelopes.hourly; 15-minute view = results.envelopes['15min']", () => {
    const doc = fresh();
    const r = resultsFromApi("x", doc);
    const h = doc.results.envelopes.hourly;
    const q = doc.results.envelopes["15min"];
    expect(r.hourly.stepMs).toBe(3_600_000);
    expect(arr(r.hourly.total)).toEqual(h.total.mean_kw);
    expect(arr(r.hourly.residential)).toEqual(h.residential.mean_kw);
    expect(arr(r.hourly.commercial)).toEqual(h.commercial.mean_kw);
    expect(arr(r.hourly.p10)).toEqual(h.total.p10_kw);
    expect(arr(r.hourly.p50)).toEqual(h.total.p50_kw);
    expect(arr(r.hourly.p90)).toEqual(h.total.p90_kw);
    expect(arr(r.hourly.temperature!)).toEqual(doc.results.temperature.hourly);
    expect(r.quarterHour!.stepMs).toBe(15 * 60_000);
    expect(arr(r.quarterHour!.total)).toEqual(q.total.mean_kw);
    expect(arr(r.quarterHour!.p10)).toEqual(q.total.p10_kw);
    expect(arr(r.quarterHour!.p90)).toEqual(q.total.p90_kw);
    expect(arr(r.quarterHour!.temperature!)).toEqual(doc.results.temperature["15min"]);
  });

  it("the hourly P10 is the engine's hourly P10, not an average of 15-minute P10s", () => {
    const doc = fresh();
    doc.results.envelopes.hourly.total.p10_kw[0] = 12345.5; // impossible to get by averaging the 15-minute values
    expect(resultsFromApi("x", doc).hourly.p10[0]).toBe(12345.5);
  });

  it("no 15-minute block: quarterHour is null (the hourly data is not resampled)", () => {
    const doc = fresh();
    doc.results.time["15min"] = null;
    doc.results.envelopes["15min"] = null;
    doc.results.temperature["15min"] = null;
    const r = resultsFromApi("x", doc);
    expect(r.quarterHour).toBeNull();
    expect(r.hourly.total.length).toBe(doc.results.time.hourly.count);
  });

  it("fails loudly when the hourly block is missing (it is always written by the engine)", () => {
    const doc = fresh();
    doc.results.envelopes.hourly = null;
    expect(() => resultsFromApi("x", doc)).toThrow(/hourly/);
  });
});

describe("resultsFromApi: summaries are the engine's fields", () => {
  it("load-duration curves = results.load_duration.hourly", () => {
    const doc = fresh();
    const r = resultsFromApi("x", doc);
    for (const part of ["total", "residential", "commercial"] as const) {
      const e = doc.results.load_duration.hourly[part];
      expect(arr(r.loadDuration![part].mean)).toEqual(e.mean_kw);
      expect(arr(r.loadDuration![part].p10)).toEqual(e.p10_kw);
      expect(arr(r.loadDuration![part].p90)).toEqual(e.p90_kw);
    }
  });

  it("seasonal daily profiles = results.seasonal_daily.profiles (a null for a season with no data stays a gap)", () => {
    const doc = fresh();
    doc.results.seasonal_daily.profiles.total.summer.mean_kw[3] = null;
    const r = resultsFromApi("x", doc);
    for (const s of SEASONS) {
      // NaN on our side = null in the document (a season with no data in this four-day fixture).
      expect(arr(r.seasonal!.commercial[s].mean).map((v) => (Number.isNaN(v) ? null : v))).toEqual(doc.results.seasonal_daily.profiles.commercial[s].mean_kw);
    }
    expect(Number.isNaN(r.seasonal!.total.summer.mean[3])).toBe(true);
  });

  it("scalars = results.scalars (peak, annual energy, load factor, sector energy)", () => {
    const doc = fresh();
    const r = resultsFromApi("x", doc);
    const s = doc.results.scalars;
    expect(r.scalars!.peakKw).toEqual({ mean: s.peak_kw.mean, p10: s.peak_kw.p10, p50: s.peak_kw.p50, p90: s.peak_kw.p90, min: s.peak_kw.min, max: s.peak_kw.max, n: s.peak_kw.n });
    expect(r.scalars!.annualEnergyKwh.p50).toBe(s.annual_energy_kwh.p50);
    expect(r.scalars!.loadFactor.p90).toBe(s.load_factor.p90);
    expect(r.scalars!.annualEnergyResidentialKwh.p10).toBe(s.annual_energy_residential_kwh.p10);
    expect(r.scalars!.annualEnergyCommercialKwh.p50).toBe(s.annual_energy_commercial_kwh.p50);
  });

  it("per building type = results.by_building_type, in document order", () => {
    const doc = fresh();
    const r = resultsFromApi("x", doc);
    const names = Object.keys(doc.results.by_building_type);
    expect(r.byType!.map((t) => t.name)).toEqual(names);
    const first = doc.results.by_building_type[names[0]];
    expect(r.byType![0].meanAnnualEnergyKwh).toBe(first.mean_annual_energy_kwh);
    expect(r.byType![0].source).toBe(first.source);
    expect(arr(r.byType![0].hourly.mean)).toEqual(first.hourly.mean_kw);
  });

  it("n_runs and n_rejected are read as given", () => {
    const doc = fresh();
    const r = resultsFromApi("x", doc);
    expect(r.nRuns).toBe(doc.results.n_runs);
    expect(r.nRejected).toBe(doc.n_rejected);
  });

  it("a summary absent from the document is null (shown as 'not available'), never recomputed", () => {
    const doc = fresh();
    delete doc.results.load_duration;
    doc.results.seasonal_daily = null;
    delete doc.results.scalars;
    delete doc.results.by_building_type;
    const r = resultsFromApi("x", doc);
    expect(r.loadDuration).toBeNull();
    expect(r.seasonal).toBeNull();
    expect(r.scalars).toBeNull();
    expect(r.byType).toBeNull();
  });

  it("a summary that is present but malformed is an error, not a silent gap", () => {
    const a = fresh();
    a.results.load_duration.hourly.total.mean_kw = [1, 2];
    expect(() => resultsFromApi("x", a)).toThrow(/load-duration/);
    const b = fresh();
    b.results.scalars.peak_kw.p50 = "big";
    expect(() => resultsFromApi("x", b)).toThrow(/peak_kw/);
    const c = fresh();
    c.results.seasonal_daily.profiles.total.winter.mean_kw = [1];
    expect(() => resultsFromApi("x", c)).toThrow(/seasonal/);
  });
});

describe("resultsFromApi: convergence state", () => {
  it("adaptive run that converged / did not converge", () => {
    const doc = fresh();
    expect(resultsFromApi("x", doc).convergence).toMatchObject({ state: "converged", notCheckedBecause: null, rule: doc.convergence.rule });
    doc.convergence.converged = false;
    expect(resultsFromApi("x", doc).convergence.state).toBe("not_converged");
  });
  it("a fixed number of runs (config_snapshot.ensemble.mode) is 'not checked', even though the engine writes converged=true", () => {
    const doc = fresh();
    doc.config_snapshot = { ensemble: { mode: "fixed" } };
    doc.convergence = { rule: "prd_default", converged: true, checks: [] };
    expect(resultsFromApi("x", doc).convergence).toMatchObject({ state: "not_checked", notCheckedBecause: "fixed" });
  });
  it("empty checks without a recorded mode is 'not reported', never assumed to be a fixed run", () => {
    const doc = fresh();
    doc.config_snapshot = {};
    doc.convergence = { rule: "prd_default", converged: true, checks: [] };
    expect(resultsFromApi("x", doc).convergence).toMatchObject({ state: "not_checked", notCheckedBecause: "not_reported" });
  });
  it("null or a missing block is 'not checked'", () => {
    const doc = fresh();
    doc.convergence.converged = null;
    expect(resultsFromApi("x", doc).convergence).toMatchObject({ state: "not_checked", notCheckedBecause: "not_reported" });
    delete doc.convergence;
    expect(resultsFromApi("x", doc).convergence).toMatchObject({ state: "not_checked", notCheckedBecause: "not_reported" });
  });
});

describe("runSummaryFromApi (GET /runs items)", () => {
  it("renames the RunOut fields", () => {
    const s = runSummaryFromApi({
      id: "abc",
      status: "succeeded",
      created_at: "2026-12-01T10:00:00Z",
      finished_at: "2026-12-01T10:05:00Z",
      owner: "client-1",
      error_message: null,
      cancel_requested: false,
      engine_version: "0.1",
      progress: {},
      seeds: {},
      started_at: null,
    });
    expect(s).toEqual({ runId: "abc", state: "succeeded", createdAt: "2026-12-01T10:00:00Z", finishedAt: "2026-12-01T10:05:00Z", owner: "client-1", errorMessage: null });
  });
  it("refuses an unknown status", () => {
    expect(() => runSummaryFromApi({ id: "a", status: "weird", created_at: "x" } as never)).toThrow(/status/);
  });
});
