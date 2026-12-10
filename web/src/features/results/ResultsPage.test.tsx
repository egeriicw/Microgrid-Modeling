import { screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { createMockClient } from "../../api/mockClient";
import type { ApiClient } from "../../api/types";
import { renderApp } from "../../test/utils";

// ECharts needs a real canvas; jsdom has none. The fake records the options it was given and hands back a
// fake chart so the zoom controls can be checked.
const zoomState = { start: 0, end: 100 };
const dispatchAction = vi.fn((p: { start: number; end: number }) => {
  zoomState.start = p.start;
  zoomState.end = p.end;
});
const fakeChart = {
  dispatchAction,
  on: vi.fn(),
  off: vi.fn(),
  getOption: () => ({ dataZoom: [{ ...zoomState }] }),
  getZr: () => ({ on: vi.fn(), off: vi.fn() }),
  containPixel: () => false,
  convertFromPixel: () => 0,
};
vi.mock("../../charts/EChart", async () => {
  const { useEffect } = await import("react");
  return {
    EChart: (props: { option: { series?: unknown[] }; ariaLabel: string; onReady?: (c: unknown) => void }) => {
      const { onReady } = props;
      useEffect(() => onReady?.(fakeChart), [onReady]);
      return <div role="img" aria-label={props.ariaLabel} data-series={props.option.series?.length ?? 0} />;
    },
  };
});

beforeEach(() => {
  dispatchAction.mockClear();
  Object.assign(zoomState, { start: 0, end: 100 });
});

describe("results screen", () => {
  async function open(role: "admin" | "client" | "demo" = "client") {
    await renderApp({ route: "/results/demo-run", role });
    await screen.findByText(/methodology demonstration/i); // results have loaded
  }

  it("shows the accuracy caveat and the AMY2018 weather-year label (FR-WEB-8)", async () => {
    await open();
    expect(
      screen.getByText(/methodology demonstration with benchmark checks.*not validated for engineering or investment decisions/i),
    ).toBeInTheDocument();
    expect(screen.getByText(/weather year: AMY2018/i)).toBeInTheDocument();
    expect(screen.getByText(/actual 2018 weather, not a typical year/i)).toBeInTheDocument();
    expect(screen.getByText(/calibration status/i)).toBeInTheDocument();
  });

  it("shows a progress indicator while results load", async () => {
    await renderApp({ route: "/results/demo-run", role: "client" });
    expect(screen.getByRole("progressbar", { name: /loading results/i })).toBeInTheDocument();
    await screen.findByText(/methodology demonstration/i);
    expect(screen.queryByRole("progressbar", { name: /loading results/i })).not.toBeInTheDocument();
  });

  it("renders time series, load-duration, seasonal profile, residential/commercial split and per-type views", async () => {
    await open();
    expect(screen.getByRole("heading", { name: /load over the year/i })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: /load-duration curve/i })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: /seasonal daily profile/i })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: /residential and commercial split/i })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: /which building types drive the load/i })).toBeInTheDocument();
    expect(screen.getAllByRole("img")).toHaveLength(6);
  });

  it("toggles daily / hourly / 15-minute resolution (daily first: a full year of hourly lines is unreadable)", async () => {
    const user = userEvent.setup();
    await open();
    const daily = screen.getByRole("button", { name: /^daily$/i });
    const hourly = screen.getByRole("button", { name: /^hourly$/i });
    const quarter = screen.getByRole("button", { name: /^15-minute$/i });
    expect(daily).toHaveAttribute("aria-pressed", "true");
    await user.click(quarter);
    expect(quarter).toHaveAttribute("aria-pressed", "true");
    expect(hourly).toHaveAttribute("aria-pressed", "false");
    expect(daily).toHaveAttribute("aria-pressed", "false");
  });

  it("starts with Total; the band shows in the hourly view; residential, commercial and temperature are opt-in (U4)", async () => {
    const user = userEvent.setup();
    await open();
    const chart = () => screen.getByRole("img", { name: /load over the year/i });
    expect(chart()).toHaveAccessibleName(/load over the year \(daily average and highest hour\): total, weather year/i);
    expect(Number(chart().getAttribute("data-series"))).toBe(2); // daily average + highest hour, no band
    await user.click(screen.getByRole("button", { name: /^hourly$/i }));
    expect(chart()).toHaveAccessibleName(/load over the year \(hourly\): total, with the uncertainty band, weather year/i);
    const band = screen.getByRole("checkbox", { name: "Uncertainty band (P10 to P90)" });
    expect(band).toBeChecked();
    expect(band).toHaveAccessibleDescription(
      "At each time step the shaded band runs from the 10th to the 90th percentile of the simulated neighbourhoods. The white dashed line inside it is P50, the median at each time step (not a single run).",
    );
    for (const name of ["Residential", "Commercial", "Temperature"]) expect(screen.getByRole("checkbox", { name })).not.toBeChecked();
    const base = Number(chart().getAttribute("data-series")); // band base + band + P50 + Total
    expect(base).toBe(4);
    await user.click(screen.getByRole("checkbox", { name: "Residential" }));
    await user.click(screen.getByRole("checkbox", { name: "Temperature" }));
    expect(Number(chart().getAttribute("data-series"))).toBe(base + 2);
    expect(chart()).toHaveAccessibleName(/total, residential, with the uncertainty band, with temperature/i);
    await user.click(band);
    expect(Number(chart().getAttribute("data-series"))).toBe(base + 2 - 3);
  });

  it("has keyboard-operable zoom controls that drive the chart", async () => {
    const user = userEvent.setup();
    await open();
    await user.click(screen.getByRole("button", { name: /zoom in/i }));
    expect(dispatchAction).toHaveBeenLastCalledWith({ type: "dataZoom", start: 25, end: 75 });
    await user.click(screen.getByRole("button", { name: /pan right/i }));
    expect(dispatchAction).toHaveBeenLastCalledWith({ type: "dataZoom", start: 37.5, end: 87.5 });
    await user.click(screen.getByRole("button", { name: /reset zoom/i }));
    expect(dispatchAction).toHaveBeenLastCalledWith({ type: "dataZoom", start: 0, end: 100 });
  });

  it("supports keyboard shortcuts on the focusable chart region", async () => {
    const user = userEvent.setup();
    await open();
    const region = screen.getByRole("group", { name: /time series chart/i });
    expect(region).toHaveAttribute("tabindex", "0");
    region.focus();
    await user.keyboard("+");
    expect(dispatchAction).toHaveBeenLastCalledWith({ type: "dataZoom", start: 25, end: 75 });
  });

  it("says so when the API reports no weather year, calibration status or temperature (real API today)", async () => {
    const base = createMockClient({ pointsPerYear: 96 * 20 });
    const client: ApiClient = {
      ...base,
      getResults: async (id) => {
        const r = await base.getResults(id);
        return { ...r, weatherYear: null, calibrationStatus: null, hourly: { ...r.hourly, temperature: null }, quarterHour: { ...r.quarterHour!, temperature: null } };
      },
    };
    await renderApp({ route: "/results/demo-run", role: "client", client });
    await screen.findByText(/methodology demonstration/i); // the caveat is still shown
    expect(screen.getByText(/weather year: not reported/i)).toBeInTheDocument();
    expect(screen.getByText("Calibration status: Not checked against measured data (no site data was uploaded).")).toBeInTheDocument();
    expect(screen.queryByRole("checkbox", { name: /temperature/i })).not.toBeInTheDocument();
    expect(screen.getByText(/these results do not include temperature/i)).toBeInTheDocument();
    expect(screen.queryByText(/AMY2018/)).not.toBeInTheDocument();
  });

  it("gives the server's reason when temperature is not available, as text", async () => {
    const base = createMockClient({ pointsPerYear: 96 * 20 });
    const reason = "no temperature source declared <b>(config)</b>";
    const client: ApiClient = {
      ...base,
      getResults: async (id) => {
        const r = await base.getResults(id);
        return { ...r, temperatureNote: reason, hourly: { ...r.hourly, temperature: null }, quarterHour: { ...r.quarterHour!, temperature: null } };
      },
    };
    const { container } = await renderApp({ route: "/results/demo-run", role: "client", client });
    expect(await screen.findByText(/these results do not include temperature/i)).toHaveTextContent(reason);
    expect(container.querySelector("main b")).toBeNull();
  });

  it("shows the run's data files on the results screen when the server reports them", async () => {
    const base = createMockClient({ runsPerTick: 50, tickMs: 1, pointsPerYear: 96 * 20 });
    await base.login("client");
    const { runId } = await base.startRun({
      kind: "custom",
      composition: { name: "t", totalBuildings: 5, seeds: {}, maxRuns: 50, convergence: false, entries: [{ typeId: "sf", mode: "fraction", minFraction: 0, maxFraction: 1 }] },
    });
    await base.watchRun(runId, () => undefined, new AbortController().signal);
    await renderApp({ route: `/results/${runId}`, role: "client", client: base });
    const panel = await screen.findByRole("region", { name: /data used/i });
    expect(panel).toHaveTextContent(/DC_upgrade0\.xlsx/);
  });

  it("labels time as the data's local clock time, not as UTC (the results document has no time zone)", async () => {
    const user = userEvent.setup();
    await open();
    const section = screen.getByRole("region", { name: /load over the year/i });
    await user.click(within(section).getByRole("checkbox", { name: /show data table/i }));
    expect(within(section).getByRole("columnheader", { name: /date \(local time\)/i })).toBeInTheDocument();
    expect(screen.queryByText(/\(UTC\)/)).toBeNull();
  });

  it("offers a data-table alternative for each chart", async () => {
    const user = userEvent.setup();
    await open();
    const section = screen.getByRole("region", { name: /residential and commercial split/i });
    await user.click(within(section).getByRole("checkbox", { name: /show data table/i }));
    const table = within(section).getByRole("table");
    expect(within(table).getByText("Residential")).toBeInTheDocument();
    expect(within(table).getByText("Commercial")).toBeInTheDocument();
    expect(table).toHaveAccessibleName(/AMY2018/);
  });

  it("puts weather year, its explanation and the calibration status each on their own line (U8)", async () => {
    await open();
    const chip = screen.getByText(/weather year: AMY2018/i);
    const note = screen.getByText("AMY2018 is actual 2018 weather, not a typical year.");
    const cal = screen.getByText("Calibration status: Not checked against measured data (no site data was uploaded).");
    const box = note.parentElement!;
    expect(box).toContainElement(cal);
    expect(box).toContainElement(chip);
    expect(getComputedStyle(box).display).toBe("grid"); // one item per row
  });

  it("shows a reported calibration status as the server gives it", async () => {
    const base = createMockClient({ pointsPerYear: 96 * 20 });
    const client: ApiClient = { ...base, getResults: async (id) => ({ ...(await base.getResults(id)), calibrationStatus: "Calibrated against 2023 meter data" }) };
    await renderApp({ route: "/results/demo-run", role: "client", client });
    expect(await screen.findByText("Calibration status: Calibrated against 2023 meter data")).toBeInTheDocument();
  });
});
