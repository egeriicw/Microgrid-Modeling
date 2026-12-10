// L1-6a: what each chart plots is the engine's field, value for value.
import { describe, expect, it } from "vitest";
import { generateResultsDocument } from "../../api/fixtures";
import { resultsFromApi } from "../../api/mapping";
import { SEASONS } from "../../api/types";
import {
  buildByTypeEnergyOption,
  buildByTypeHourlyOption,
  buildLoadDurationOption,
  buildSeasonalOption,
  buildSplitOption,
  buildTimeSeriesOption,
  dailyView,
  formatTooltip,
  ldcPercent,
} from "./chartOptions";
import { byTypeTable, dailyTable, loadDurationTable, seasonalTable, splitTable } from "./tables";

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Opt = any;
const doc: Opt = generateResultsDocument({ points: 96 * 3, seed: 5 });
const r = resultsFromApi("x", doc);
const R = doc.results;

describe("time-series chart: each resolution draws its own engine envelope", () => {
  it("hourly view plots envelopes.hourly (mean and the P10/P50/P90 band)", () => {
    const o: Opt = buildTimeSeriesOption({ results: r, resolution: "1h", showBand: true, showTemperature: true });
    const src = o.dataset.source;
    expect(src.total).toEqual(R.envelopes.hourly.total.mean_kw);
    expect(src.p10).toEqual(R.envelopes.hourly.total.p10_kw);
    expect(src.p50).toEqual(R.envelopes.hourly.total.p50_kw);
    src.span.forEach((v: number, i: number) => expect(v + src.p10[i]).toBeCloseTo(R.envelopes.hourly.total.p90_kw[i], 9));
    expect(src.temperature).toEqual(R.temperature.hourly);
    expect(o.yAxis[0].name).toMatch(/kW/);
  });

  it("15-minute view plots envelopes['15min']", () => {
    const o: Opt = buildTimeSeriesOption({ results: r, resolution: "15min", showBand: true, showTemperature: true });
    expect(o.dataset.source.total).toEqual(R.envelopes["15min"].total.mean_kw);
    expect(o.dataset.source.p10).toEqual(R.envelopes["15min"].total.p10_kw);
    expect(o.dataset.source.temperature).toEqual(R.temperature["15min"]);
  });

  it("15-minute view without 15-minute data is refused, not resampled", () => {
    expect(() => buildTimeSeriesOption({ results: { ...r, quarterHour: null }, resolution: "15min", showBand: false, showTemperature: false })).toThrow(/15-minute/);
  });

  it("daily view = daily average and highest hour of the engine's HOURLY mean, labelled as such; no band", () => {
    const d = dailyView(r.hourly);
    const h = R.envelopes.hourly.total.mean_kw.slice(24, 48);
    expect(d.total[1]).toBeCloseTo(h.reduce((a: number, b: number) => a + b, 0) / 24, 9);
    expect(d.dailyPeak![1]).toBe(Math.max(...h));
    const o: Opt = buildTimeSeriesOption({ results: r, resolution: "1d", showBand: true, showTemperature: false });
    expect(o.series.some((s: Opt) => s.stack === "band")).toBe(false);
    const names = o.series.map((s: Opt) => s.name);
    expect(names).toContain("Total, daily average");
    expect(names).toContain("Total, highest hour of the day");
    expect(o.yAxis[0].name).toMatch(/kW/);
    expect(o.yAxis[0].name).toMatch(/daily/i);
  });

  it("hover reads load and temperature at the same step of the engine data", () => {
    const t = formatTooltip(r.hourly.ts[5], r.hourly, ["total"]);
    expect(t.loads[0].kw).toBe(R.envelopes.hourly.total.mean_kw[5]);
    expect(t.temperatureC).toBe(R.temperature.hourly[5]);
    const d = formatTooltip(dailyView(r.hourly).ts[1], dailyView(r.hourly), ["total"]);
    expect(d.loads.map((l) => l.name)).toEqual(["Total, daily average", "Total, highest hour of the day"]);
    expect(d.time).not.toMatch(/\d\d:\d\d/);
  });
});

describe("summary charts plot the engine's summaries", () => {
  it("load-duration curve: y = load_duration.hourly.<part>.mean_kw; x = percent of hours at or above", () => {
    const o: Opt = buildLoadDurationOption(r.loadDuration!);
    const total = o.series.find((s: Opt) => s.name === "Total");
    expect(total.data.map((p: number[]) => p[1])).toEqual(R.load_duration.hourly.total.mean_kw);
    const n = R.load_duration.hourly.total.mean_kw.length;
    expect(total.data[0][0]).toBeCloseTo(100 / n, 9);
    expect(total.data[n - 1][0]).toBe(100);
    expect(ldcPercent(0, n)).toBeCloseTo(100 / n, 9);
    expect(o.yAxis.name).toMatch(/kW/);
    expect(o.xAxis.name).toMatch(/%/);
    const res = o.series.find((s: Opt) => s.name === "Residential");
    expect(res.data.map((p: number[]) => p[1])).toEqual(R.load_duration.hourly.residential.mean_kw);
  });

  it("seasonal: one line per season = seasonal_daily.profiles.total.<season>.mean_kw, 24 hours", () => {
    const o: Opt = buildSeasonalOption(r.seasonal!);
    expect(o.xAxis.data).toHaveLength(24);
    expect(o.yAxis.name).toMatch(/kW/);
    SEASONS.forEach((s, i) => expect(o.series[i].data).toEqual(R.seasonal_daily.profiles.total[s].mean_kw));
  });

  it("residential/commercial split: bars = scalars.annual_energy_<sector>_kwh.p50 in MWh", () => {
    const o: Opt = buildSplitOption(r.scalars!);
    expect(o.series[0].data).toEqual([R.scalars.annual_energy_residential_kwh.p50 / 1000, R.scalars.annual_energy_commercial_kwh.p50 / 1000]);
    expect(o.yAxis.name).toMatch(/MWh/);
  });

  it("per building type: bars = by_building_type.<type>.mean_annual_energy_kwh in MWh, largest first", () => {
    const o: Opt = buildByTypeEnergyOption(r.byType!, (n) => n);
    const pairs = Object.entries(R.by_building_type as Record<string, { mean_annual_energy_kwh: number }>)
      .map(([n, v]) => [n, v.mean_annual_energy_kwh / 1000] as const)
      .sort((a, b) => b[1] - a[1]);
    expect(o.yAxis.data).toEqual(pairs.map((p) => p[0]));
    expect(o.series[0].data).toEqual(pairs.map((p) => p[1]));
    expect(o.xAxis.name).toMatch(/MWh/);
    expect(o.yAxis.axisLabel.overflow).toBe("break"); // long names wrap, never cut (390 px)
  });

  it("per building type hourly: one stacked line per type = by_building_type.<type>.hourly.mean_kw", () => {
    const o: Opt = buildByTypeHourlyOption(r.byType!, r.hourly.ts, (n) => n);
    const names = Object.keys(R.by_building_type);
    expect(o.series.map((s: Opt) => s.name)).toEqual(names);
    names.forEach((n, i) => expect(o.series[i].data.map((p: number[]) => p[1])).toEqual(R.by_building_type[n].hourly.mean_kw));
    expect(o.yAxis.name).toMatch(/kW/);
  });
});

describe("data tables show the same engine values", () => {
  it("load-duration table samples the engine curve", () => {
    const t = loadDurationTable(r.loadDuration!, "AMY2018");
    expect(Number(t.rows[0][1])).toBeCloseTo(R.load_duration.hourly.total.mean_kw[0], 1);
    expect(t.caption).toMatch(/AMY2018/);
  });
  it("seasonal table = engine profiles", () => {
    const t = seasonalTable(r.seasonal!, "AMY2018");
    expect(t.rows).toHaveLength(24);
    expect(Number(t.rows[7][1])).toBeCloseTo(R.seasonal_daily.profiles.total.winter.mean_kw[7], 1);
  });
  it("split table = scalars P10 / P50 / P90 in MWh", () => {
    const t = splitTable(r.scalars!, "AMY2018");
    const s = R.scalars.annual_energy_residential_kwh;
    expect(t.rows[0].slice(1).map(Number)).toEqual([s.p50, s.p10, s.p90].map((v: number) => Number((v / 1000).toFixed(1))));
  });
  it("by-type table = mean_annual_energy_kwh in MWh", () => {
    const t = byTypeTable(r.byType!, (n) => n, "AMY2018");
    const first = R.by_building_type[t.rows[0][0] as string];
    expect(Number(t.rows[0][2])).toBeCloseTo(first.mean_annual_energy_kwh / 1000, 1);
  });
  it("daily table labels its values as derived from the engine's hourly mean", () => {
    const t = dailyTable(r.hourly, "AMY2018");
    expect(t.columns.join(" ")).toMatch(/hourly/i);
    expect(t.rows).toHaveLength(3);
  });
});
