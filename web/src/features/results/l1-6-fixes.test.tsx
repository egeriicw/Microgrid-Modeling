// L1-6 fix pass: on-screen statements must be true for the document they describe.
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { generateResultsDocument } from "../../api/fixtures";
import { resultsFromApi, runSummaryFromApi } from "../../api/mapping";
import { createMockClient } from "../../api/mockClient";
import { renderApp } from "../../test/utils";
import { P50_NAME, buildSeasonalOption, buildTimeSeriesOption, formatTooltip } from "./chartOptions";
import { ResultsSummary } from "./ResultsSummary";

vi.mock("../../charts/EChart", () => ({
  EChart: (props: { ariaLabel: string }) => <div role="img" aria-label={props.ariaLabel} />,
}));

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Doc = any;
const doc = (runs: number): Doc => generateResultsDocument({ points: 96 * 4, seed: 9, runs });
const summary = (d: Doc) => {
  render(<ResultsSummary data={resultsFromApi("x", d)} />);
  return screen.getByRole("region", { name: /summary/i }).textContent ?? "";
};

describe("range wording follows what the fields are", () => {
  it("N >= 20: percentile wording with the 'about 8 in 10' gloss", () => {
    const t = summary(doc(20));
    expect(t).toMatch(/10th to 90th percentile across 20 simulated neighbourhoods/);
    expect(t).toMatch(/about 8 in 10/i);
  });
  it("N = 6: percentile wording, no gloss", () => {
    const t = summary(doc(6));
    expect(t).toMatch(/10th to 90th percentile across 6 simulated neighbourhoods/);
    expect(t).not.toMatch(/8 in 10/);
  });
  it("N = 1: no range at all", () => {
    const t = summary(doc(1));
    expect(t).toMatch(/only one neighbourhood was simulated, so there is no range/i);
    expect(t).not.toMatch(/range:/i);
    expect(t).not.toMatch(/percentile/);
  });
  it("the peak notes that 15-minute demand can be higher", () => {
    expect(summary(doc(20))).toMatch(/Highest hourly average\. Demand over shorter moments \(15 minutes\) can be higher; see the 15-minute view\./);
  });
});

describe("convergence reads the run's mode from config_snapshot.ensemble.mode", () => {
  it("adaptive with no check reached", () => {
    const d = doc(5);
    d.config_snapshot = { ensemble: { mode: "adaptive" } };
    d.convergence = { rule: "prd_default", converged: false, checks: [] };
    const t = summary(d);
    expect(t).toMatch(/convergence: not checked\. Convergence checking was on, but the run ended before a check was due/i);
  });
  it("fixed mode is 'not checked' with the engine's old true and new null", () => {
    for (const converged of [true, null]) {
      const d = doc(5);
      d.config_snapshot = { ensemble: { mode: "fixed" } };
      d.convergence = { rule: "prd_default", converged, checks: [] };
      expect(resultsFromApi("x", d).convergence).toMatchObject({ state: "not_checked", notCheckedBecause: "fixed" });
    }
  });
});

describe("chart statements", () => {
  const r = resultsFromApi("x", doc(5));
  it("hover on a gap says 'no value' (null), never NaN", () => {
    const d = doc(5);
    d.results.envelopes.hourly.total.mean_kw[2] = null;
    const data = resultsFromApi("x", d);
    expect(formatTooltip(data.hourly.ts[2], data.hourly, ["total"]).loads[0].kw).toBeNull();
  });
  it("P50 is the median at each time step, not a single run", () => {
    expect(P50_NAME).toBe("P50 (the median at each time step, not a single run)");
  });
  it("no temperature axis while temperature is hidden", () => {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const off = buildTimeSeriesOption({ results: r, resolution: "1h", showBand: false, showTemperature: false }) as any;
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const on = buildTimeSeriesOption({ results: r, resolution: "1h", showBand: false, showTemperature: true }) as any;
    expect(off.yAxis).toHaveLength(1);
    expect(on.yAxis).toHaveLength(2);
  });
  it("seasonal axis does not claim local time", () => {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    expect((buildSeasonalOption(r.seasonal!) as any).xAxis.name).toBe("hour of day (as recorded in the source data)");
  });
  it("each 'Show data table' checkbox names its chart", async () => {
    await renderApp({ route: "/results/demo-run", role: "client" });
    await screen.findByText(/methodology demonstration/i);
    const names = screen.getAllByRole("checkbox", { name: /show data table/i }).map((c) => c.getAttribute("aria-label") ?? c.closest("label")?.textContent);
    expect(new Set(names).size).toBe(names.length);
    expect(screen.getByRole("checkbox", { name: "Show data table: Load-duration curve" })).toBeInTheDocument();
  });
});

describe("runs list time stamps and mock parity", () => {
  it("a zone-less server time stamp is read as UTC", () => {
    const s = runSummaryFromApi({ id: "a", status: "queued", created_at: "2026-12-10T17:40:18", finished_at: null, owner: null, error_message: null } as never);
    expect(new Date(s.createdAt).toISOString()).toBe("2026-12-10T17:40:18.000Z");
  });
  it("the mock honours the status filter and the server's limit/offset bounds", async () => {
    const c = createMockClient({ pointsPerYear: 96 * 4 });
    await c.login("client");
    await c.startRun({ kind: "predefined", compositionId: "dc_small_mixed" });
    expect((await c.listRuns({ status: "queued" })).items).toHaveLength(1);
    expect((await c.listRuns({ status: "succeeded" })).items).toHaveLength(0);
    await expect(c.listRuns({ limit: 201 })).rejects.toMatchObject({ status: 422 });
    await expect(c.listRuns({ offset: -1 })).rejects.toMatchObject({ status: 422 });
    await expect(c.listRuns({ offset: 1_000_001 })).rejects.toMatchObject({ status: 422 });
    expect((await c.listRuns({ limit: 200, offset: 1_000_000 })).items).toHaveLength(0);
  });
});
