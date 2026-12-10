// L1-6a: the results screen shows the engine's figures. Each number on screen is checked against its field in the
// results document the client was given.
import { screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { generateResultsDocument } from "../../api/fixtures";
import { resultsFromApi } from "../../api/mapping";
import { createMockClient } from "../../api/mockClient";
import type { ApiClient } from "../../api/types";
import { renderApp } from "../../test/utils";

vi.mock("../../charts/EChart", () => ({
  EChart: (props: { option: { series?: unknown[] }; ariaLabel: string }) => (
    <div role="img" aria-label={props.ariaLabel} data-series={props.option.series?.length ?? 0} />
  ),
}));

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Doc = any;
const fmt = (v: number, d: number) => v.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });

function clientFor(doc: Doc): ApiClient {
  const base = createMockClient({ pointsPerYear: 96 * 4 });
  return { ...base, getResults: async (id) => resultsFromApi(id, structuredClone(doc)) };
}

async function open(doc: Doc) {
  await renderApp({ route: "/results/demo-run", role: "client", client: clientFor(doc) });
  await screen.findByText(/methodology demonstration/i);
  return screen.getByRole("region", { name: /summary/i });
}

describe("headline summary (engine scalars)", () => {
  it("peak demand: P50 in kW with the P10 to P90 range, in words", async () => {
    const doc: Doc = generateResultsDocument({ points: 96 * 4, seed: 3 });
    const s = doc.results.scalars;
    const box = await open(doc);
    const peak = within(box).getByRole("group", { name: /peak demand/i });
    expect(peak).toHaveTextContent(`${fmt(s.peak_kw.p50, 1)} kW`);
    expect(peak).toHaveTextContent(`${fmt(s.peak_kw.p10, 1)} to ${fmt(s.peak_kw.p90, 1)} kW`);
    expect(peak).toHaveTextContent(`the 10th to 90th percentile across ${s.peak_kw.n} simulated neighbourhoods (about 8 in 10 of them fall in this range)`);
  });

  it("annual energy in MWh (kWh / 1000) and load factor as a percentage", async () => {
    const doc: Doc = generateResultsDocument({ points: 96 * 4, seed: 3 });
    const s = doc.results.scalars;
    const box = await open(doc);
    const energy = within(box).getByRole("group", { name: /annual energy/i });
    expect(energy).toHaveTextContent(`${fmt(s.annual_energy_kwh.p50 / 1000, 1)} MWh`);
    expect(energy).toHaveTextContent(`${fmt(s.annual_energy_kwh.p10 / 1000, 1)} to ${fmt(s.annual_energy_kwh.p90 / 1000, 1)} MWh`);
    const lf = within(box).getByRole("group", { name: /load factor/i });
    expect(lf).toHaveTextContent(`${fmt(s.load_factor.p50 * 100, 1)}%`);
    expect(lf).toHaveTextContent(`${fmt(s.load_factor.p10 * 100, 1)}% to ${fmt(s.load_factor.p90 * 100, 1)}%`);
  });

  it("number of simulated neighbourhoods used and the convergence state", async () => {
    const doc: Doc = generateResultsDocument({ points: 96 * 4, seed: 3 });
    const box = await open(doc);
    expect(box).toHaveTextContent(`Simulated neighbourhoods used: ${doc.results.n_runs}`);
    expect(box).toHaveTextContent(/convergence: converged/i);
  });

  it("convergence: not converged, and 'not checked' for a fixed number of runs or a null answer", async () => {
    const a: Doc = generateResultsDocument({ points: 96 * 4, seed: 3 });
    a.convergence.converged = false;
    expect(await open(a)).toHaveTextContent(/convergence: not converged/i);
  });

  it("convergence 'not checked' when the engine ran a fixed number of neighbourhoods", async () => {
    const b: Doc = generateResultsDocument({ points: 96 * 4, seed: 3 });
    b.config_snapshot = { ensemble: { mode: "fixed" } };
    b.convergence = { rule: "prd_default", converged: true, checks: [] };
    expect(await open(b)).toHaveTextContent(/convergence: not checked/i);
  });

  it("convergence 'not checked' when the answer is null", async () => {
    const c: Doc = generateResultsDocument({ points: 96 * 4, seed: 3 });
    c.convergence.converged = null;
    expect(await open(c)).toHaveTextContent(/convergence: not checked/i);
  });

  it("says the summary is not available when the document has no scalars (never recomputed)", async () => {
    const doc: Doc = generateResultsDocument({ points: 96 * 4, seed: 3 });
    delete doc.results.scalars;
    const box = await open(doc);
    expect(box).toHaveTextContent(/peak demand, annual energy and load factor: not available for this run/i);
  });
});

describe("charts from the engine's fields", () => {
  it("shows the load-duration, seasonal, split and per-building-type views", async () => {
    await open(generateResultsDocument({ points: 96 * 4, seed: 3 }));
    for (const name of [/load over the year/i, /load-duration curve/i, /seasonal daily profile/i, /residential and commercial/i, /which building types drive the load/i]) {
      expect(screen.getByRole("heading", { name })).toBeInTheDocument();
    }
  });

  it("a missing load-duration or seasonal field says 'not available for this run' instead of a substitute chart", async () => {
    const doc: Doc = generateResultsDocument({ points: 96 * 4, seed: 3 });
    delete doc.results.load_duration;
    delete doc.results.seasonal_daily;
    delete doc.results.by_building_type;
    await open(doc);
    for (const name of [/load-duration curve/i, /seasonal daily profile/i, /which building types drive the load/i]) {
      const section = screen.getByRole("region", { name });
      expect(section).toHaveTextContent(/not available for this run/i);
      expect(within(section).queryByRole("img")).toBeNull();
    }
  });

  it("the year view starts on a daily view labelled as derived from the hourly results; hourly and 15-minute are engine views", async () => {
    const user = userEvent.setup();
    await open(generateResultsDocument({ points: 96 * 4, seed: 3 }));
    const daily = screen.getByRole("button", { name: /^daily$/i });
    expect(daily).toHaveAttribute("aria-pressed", "true");
    const section = screen.getByRole("region", { name: /load over the year/i });
    expect(section).toHaveTextContent(/daily view: each day's average and highest hour, worked out from the engine's hourly results/i);
    await user.click(screen.getByRole("button", { name: /^hourly$/i }));
    expect(screen.getByRole("button", { name: /^hourly$/i })).toHaveAttribute("aria-pressed", "true");
  });

  it("the 15-minute option is disabled, with a reason, when the run has no 15-minute data", async () => {
    const doc: Doc = generateResultsDocument({ points: 96 * 4, seed: 3 });
    doc.results.time["15min"] = null;
    doc.results.envelopes["15min"] = null;
    doc.results.temperature["15min"] = null;
    await open(doc);
    expect(screen.getByRole("button", { name: /^15-minute$/i })).toBeDisabled();
    expect(screen.getByText(/15-minute data is not available for this run/i)).toBeInTheDocument();
  });

  it("keeps the accuracy caveat on the results screen", async () => {
    await open(generateResultsDocument({ points: 96 * 4, seed: 3 }));
    expect(screen.getByText(/not validated for engineering or investment decisions/i)).toBeInTheDocument();
  });
});
