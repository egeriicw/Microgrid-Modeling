// QA L1-6 (independent review), always-on: document variants the engine really writes, and the My runs page
// against the server's real shapes. Small engine-shaped documents (generateResultsDocument) with one edit each; the
// edits copy what the engine writes (src/microgrid/community_load/synthetic/{run,results,ensemble}.py).
import { render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { generateResultsDocument } from "../api/fixtures";
import { resultsFromApi, runSummaryFromApi } from "../api/mapping";
import { createMockClient } from "../api/mockClient";
import type { ApiClient, RunSummary } from "../api/types";
import { buildTimeSeriesOption, formatTooltip, stamp } from "../features/results/chartOptions";
import { ResultsSummary } from "../features/results/ResultsSummary";
import { dailyTable } from "../features/results/tables";
import { renderApp } from "../test/utils";

vi.mock("../charts/EChart", () => ({
  EChart: (props: { ariaLabel: string }) => <div role="img" aria-label={props.ariaLabel} />,
}));

declare const process: { env: Record<string, string | undefined> };
// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Doc = any;
const small = (): Doc => generateResultsDocument({ points: 96 * 4, seed: 5, runs: 5 });
const summaryText = (doc: Doc) => {
  render(<ResultsSummary data={resultsFromApi("qa", doc)} />);
  return screen.getByRole("region", { name: /summary/i }).textContent ?? "";
};

describe("convergence wording for every state the engine writes", () => {
  it("fixed run (engine today: converged=true, checks=[]) -> not checked, fixed number", () => {
    const d = small();
    d.config_snapshot = { ensemble: { mode: "fixed" } };
    d.converged = true;
    d.convergence = { rule: "legacy_window", converged: true, checks: [] };
    expect(summaryText(d)).toMatch(/convergence: not checked\. a fixed number/i);
  });

  it("fixed run after the planned engine change (converged=null, checks=[]) -> the same 'not checked'", () => {
    const d = small();
    d.config_snapshot = { ensemble: { mode: "fixed" } };
    d.converged = null;
    d.convergence = { rule: "legacy_window", converged: null, checks: [] };
    expect(summaryText(d)).toMatch(/convergence: not checked/i);
  });

  it("null convergence with checks present is never shown as converged", () => {
    const d = small();
    d.convergence = { ...d.convergence, converged: null };
    expect(summaryText(d)).not.toMatch(/convergence: converged/i);
  });

  it("adaptive run where no check fell due (engine: converged=false, checks=[]) is NOT described as a fixed-size run", () => {
    // Real engine case: ensemble {mode: adaptive, max_runs: 4, min_runs: 4, check_every: 3} -> no check ever runs.
    const d = small();
    d.config_snapshot = { ensemble: { mode: "adaptive", max_runs: 4, min_runs: 4, check_every: 3 } };
    d.converged = false;
    d.convergence = { rule: "legacy_window", converged: false, checks: [] };
    const text = summaryText(d);
    expect(text).toMatch(/convergence: not checked/i);
    expect(text).not.toMatch(/fixed number/i);
  });
});

describe("headline range wording is true for the number of neighbourhoods", () => {
  it("one simulated neighbourhood: no '8 in 10' claim", () => {
    const d = generateResultsDocument({ points: 96 * 4, seed: 5, runs: 1 });
    expect(summaryText(d)).not.toMatch(/8 in 10/);
  });
});

describe("nulls and non-numbers inside series", () => {
  it("a null inside the hourly envelope becomes a gap (null) in the chart, never 0", () => {
    const d = small();
    d.results.envelopes.hourly.total.mean_kw[5] = null;
    d.results.envelopes.hourly.total.p10_kw[5] = null;
    const data = resultsFromApi("qa", d);
    const opt = buildTimeSeriesOption({ results: data, resolution: "1h", showBand: true, showTemperature: false }) as Doc;
    expect(opt.dataset.source.total[5]).toBeNull();
    expect(opt.dataset.source.p10[5]).toBeNull();
    expect(opt.dataset.source.span[5]).toBeNull();
  });

  it("a string 'NaN' (not strict JSON from the engine) fails loudly", () => {
    const d = small();
    d.results.envelopes["15min"].total.p90_kw[3] = "NaN";
    expect(() => resultsFromApi("qa", d)).toThrow(/15min total P90.*position 4/);
  });

  it("hover on a gap does not print 'NaN kW'", () => {
    const d = small();
    d.results.envelopes.hourly.total.mean_kw[5] = null;
    const data = resultsFromApi("qa", d);
    const tip = formatTooltip(data.hourly.ts[5], data.hourly, ["total"]);
    // The overlay prints `${kw.toFixed(1)} kW`; a NaN here would read "NaN kW".
    expect(Number.isFinite(tip.loads[0].kw) || tip.loads[0].kw === null).toBe(true);
  });
});

describe("time axis is the engine's wall-clock time in any browser time zone", () => {
  it.each(["America/Los_Angeles", "Asia/Tokyo", "UTC"])("TZ=%s", (tz) => {
    const old = process.env.TZ;
    process.env.TZ = tz;
    try {
      const data = resultsFromApi("qa", small());
      expect(stamp(data.hourly.ts[0])).toBe("2018-01-01 00:00 (local time)");
      expect(stamp(data.quarterHour!.ts[5])).toBe("2018-01-01 01:15 (local time)");
      expect(dailyTable(data.hourly, "AMY2018").rows[0][0]).toBe("2018-01-01");
      expect(formatTooltip(data.hourly.ts[23], data.hourly, ["total"]).time).toBe("2018-01-01 23:00 (local time)");
    } finally {
      process.env.TZ = old;
    }
  });
});

// --- My runs (L1-6b) against the server's real shapes ------------------------------------------------------------

const serverRunOut = (over: Record<string, unknown> = {}) => ({
  id: "7d3c1a52-0f0b-4d55-9f1e-1b8a7c2a0001",
  status: "succeeded" as const,
  owner: "demo-data-client",
  seeds: {},
  engine_version: "0.1.0",
  progress: {},
  cancel_requested: false,
  error_message: null,
  // Exactly what the API returns on SQLite (the lite deployment and dev): no zone. Verified with the API's own
  // RunOut serialisation in review. On Postgres the same instant is "2026-12-10T17:40:18+00:00".
  created_at: "2026-12-10T17:40:18",
  started_at: null,
  finished_at: "2026-12-10T17:45:00",
  ...over,
});

describe("GET /runs: the mock and the server agree", () => {
  it("a mock item has exactly the keys the real mapping produces from a server RunOut", async () => {
    const mock = createMockClient({ pointsPerYear: 96 * 4 });
    await mock.login("client");
    await mock.startRun({
      kind: "custom",
      composition: { name: "qa", totalBuildings: 4, seeds: {}, maxRuns: 5, convergence: false, entries: [{ typeId: "sf", mode: "fraction", minFraction: 0, maxFraction: 1 }] },
    });
    const page = await mock.listRuns();
    const fromServer = runSummaryFromApi(serverRunOut() as never);
    expect(page.items).toHaveLength(1);
    expect(Object.keys(page.items[0]).sort()).toEqual(Object.keys(fromServer).sort());
    expect(Object.keys(page).sort()).toEqual(["items", "limit", "offset", "total"]);
  });

  it("the mock rejects a limit the server rejects (limit must be 1..200, offset 0..1,000,000)", async () => {
    const mock = createMockClient({ pointsPerYear: 96 * 4 });
    await mock.login("client");
    await expect(mock.listRuns({ limit: 500 })).rejects.toMatchObject({ status: 422 });
    await expect(mock.listRuns({ limit: 0 })).rejects.toMatchObject({ status: 422 });
  });

  it("a zone-less server timestamp is shown as the UTC instant it is, not as browser-local time", async () => {
    const old = process.env.TZ;
    process.env.TZ = "America/Los_Angeles";
    try {
      const base = createMockClient({ pointsPerYear: 96 * 4 });
      const item: RunSummary = runSummaryFromApi(serverRunOut() as never);
      const client: ApiClient = { ...base, listRuns: async () => ({ items: [item], total: 1, limit: 20, offset: 0 }), getRun: async () => { throw new Error("no detail"); } };
      await renderApp({ route: "/runs", role: "client", client });
      const row = (await screen.findAllByRole("listitem"))[0];
      const right = new Date("2026-12-10T17:40:18Z").toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
      expect(within(row).getByText(/^Requested/)).toHaveTextContent(`Requested ${right}`);
    } finally {
      process.env.TZ = old;
    }
  });
});
