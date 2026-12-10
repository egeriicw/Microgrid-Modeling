// ECharts option builders. Every plotted value is a field of the engine's results document (see api/mapping.ts),
// except the "Daily" year view, whose values are labelled on screen as daily averages / highest hours worked out from
// the engine's hourly results. The time-series options reuse the settings tuned in the Sprint 1 spike
// (docs/research/echarts-spike.md): column-wise `dataset` + `encode`, no symbols, no animation, `lttb` sampling,
// and the built-in tooltip replaced by a DOM overlay (see charts/hoverOverlay.ts). With these a 35,040-point,
// 3-series chart renders in about 140 ms and hover costs about 8 ms on the spike's (slow, no-GPU) machine.
import type { EChartsCoreOption } from "echarts/core";
import { SEASONS, type BuildingTypeLoad, type Envelope, type LoadPart, type LoadSeries, type ResultsData, type Season } from "../../api/types";
import { dailySummary } from "./stats";

// Okabe-Ito colour-blind-safe palette, one palette for every chart. Series are also told apart by line style, never
// by hue alone. Two entries are adjusted so that anything drawn on the white background has at least 3:1 contrast
// (WCAG 1.4.11): orange is darkened from #E69F00 (2.25:1) to #B36B00 (4.2:1), and the uncertainty band uses a deeper
// blue, #4A90C8 (3.4:1), instead of sky blue #56B4E9 (2.3:1). White is only used for the median line drawn INSIDE the
// band (3.4:1 against the band).
export const OKABE_ITO = {
  black: "#000000",
  orange: "#B36B00",
  bandBlue: "#4A90C8",
  white: "#FFFFFF",
  bluishGreen: "#009E73",
  yellow: "#F0E442",
  blue: "#0072B2",
  vermillion: "#D55E00",
  reddishPurple: "#CC79A7",
} as const;

/** "1d" = daily values worked out from the engine's hourly results (labelled); "1h" and "15min" are engine series. */
export type Resolution = "1d" | "1h" | "15min";
export type LoadKey = LoadPart;

export const LOAD_DEFS: { key: LoadKey; name: string; color: string; dash: "solid" | "dashed" | "dotted" }[] = [
  { key: "total", name: "Total", color: OKABE_ITO.black, dash: "solid" },
  { key: "residential", name: "Residential", color: OKABE_ITO.orange, dash: "dashed" },
  { key: "commercial", name: "Commercial", color: OKABE_ITO.blue, dash: "dotted" },
];
export const DAY_MS = 86_400_000;
export const DAILY_PEAK_NAME = "Total, highest hour of the day";
const DASH_DOT = [8, 3, 2, 3];

const dailyCache = new WeakMap<LoadSeries, LoadSeries>();

/**
 * The readable year view: per day, the average of the engine's hourly mean (total, residential, commercial,
 * temperature) and the highest hourly mean of the total. Labelled as derived wherever it is shown. No band: an
 * average of hourly percentiles is not a percentile of anything, so it is not drawn.
 */
export function dailyView(hourly: LoadSeries): LoadSeries {
  const hit = dailyCache.get(hourly);
  if (hit) return hit;
  const tot = dailySummary(hourly.ts, hourly.total, hourly.temperature);
  const res = dailySummary(hourly.ts, hourly.residential, null);
  const com = dailySummary(hourly.ts, hourly.commercial, null);
  const nan = () => new Float64Array(tot.length).fill(Number.NaN);
  const d: LoadSeries = {
    ts: Float64Array.from(tot, (r) => r.dayMs),
    stepMs: DAY_MS,
    total: Float64Array.from(tot, (r) => r.meanKw),
    residential: Float64Array.from(res, (r) => r.meanKw),
    commercial: Float64Array.from(com, (r) => r.meanKw),
    p10: nan(),
    p50: nan(),
    p90: nan(),
    temperature: hourly.temperature ? Float64Array.from(tot, (r) => r.meanTempC) : null,
    dailyPeak: Float64Array.from(tot, (r) => r.peakKw),
  };
  dailyCache.set(hourly, d);
  return d;
}

/** The data drawn at a resolution. 15-minute data is only ever the engine's 15-minute envelope. */
export function viewAt(results: Pick<ResultsData, "hourly" | "quarterHour">, resolution: Resolution): LoadSeries {
  if (resolution === "1h") return results.hourly;
  if (resolution === "1d") return dailyView(results.hourly);
  if (!results.quarterHour) throw new Error("15-minute data is not available for this run");
  return results.quarterHour;
}

const pad = (n: number) => String(n).padStart(2, "0");
export function stamp(ms: number, dateOnly = false): string {
  const d = new Date(ms);
  const date = `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
  return dateOnly ? `${date} (local time)` : `${date} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())} (local time)`;
}

export interface TooltipContent {
  time: string;
  loads: { name: string; kw: number | null }[];
  /** Null when the results carry no temperature. */
  temperatureC: number | null;
  temperatureName: string;
}

/**
 * Every shown load series (kW) and the temperature (deg C) at the SAME timestamp, looked up in the raw arrays so
 * it stays exact even when the drawn line is down-sampled.
 */
export function formatTooltip(tsMs: number, data: LoadSeries, keys: LoadKey[]): TooltipContent {
  if (typeof tsMs !== "number" || !Number.isFinite(tsMs)) throw new Error(`formatTooltip: bad timestamp ${String(tsMs)}`);
  const i = Math.min(data.ts.length - 1, Math.max(0, Math.round((tsMs - data.ts[0]) / data.stepMs)));
  const daily = data.stepMs === DAY_MS;
  const loads: TooltipContent["loads"] = [];
  for (const k of keys) {
    const name = LOAD_DEFS.find((d) => d.key === k)!.name;
    loads.push({ name: daily ? `${name}, daily average` : name, kw: gap(data[k][i]) });
    if (daily && k === "total" && data.dailyPeak) loads.push({ name: DAILY_PEAK_NAME, kw: gap(data.dailyPeak[i]) });
  }
  return {
    time: stamp(data.ts[i], daily),
    loads,
    temperatureC: data.temperature ? data.temperature[i] : null,
    temperatureName: daily ? "Temperature, daily average" : "Temperature",
  };
}

/** NaN (a null in the document) -> null, which ECharts draws as a gap. */
const gap = (v: number): number | null => (Number.isFinite(v) ? v : null);

const colCache = new WeakMap<LoadSeries, Record<string, (number | null)[]>>();
function columns(d: LoadSeries): Record<string, (number | null)[]> {
  let c = colCache.get(d);
  if (!c) {
    c = {
      ts: Array.from(d.ts),
      total: Array.from(d.total, gap),
      residential: Array.from(d.residential, gap),
      commercial: Array.from(d.commercial, gap),
      p10: Array.from(d.p10, gap),
      p50: Array.from(d.p50, gap),
      span: Array.from(d.p90, (v, i) => gap(v - d.p10[i])),
      ...(d.temperature ? { temperature: Array.from(d.temperature, gap) } : {}),
      ...(d.dailyPeak ? { dailyPeak: Array.from(d.dailyPeak, gap) } : {}),
    };
    colCache.set(d, c);
  }
  return c;
}

const fastBase = { showSymbol: false, emphasis: { disabled: true }, progressive: 5000, progressiveThreshold: 3000 };
const fast = { ...fastBase, sampling: "lttb" as const };
const base = {
  animation: false,
  useUTC: true,
  color: [OKABE_ITO.black, OKABE_ITO.orange, OKABE_ITO.blue, OKABE_ITO.bluishGreen, OKABE_ITO.vermillion],
  grid: { left: 64, right: 64, top: 72, bottom: 80 },
  legend: { top: 4 },
  // Off on purpose: the container div carries the accessible name (role=img + aria-label); ECharts' own aria
  // option would overwrite it with an auto-generated description.
  aria: { enabled: false },
};
const yKw = { type: "value" as const, name: "kW", scale: true };

/** Legend names (also the accessible wording): the band and the median are explained where they first appear. */
export const BAND_NAME = "Uncertainty band (P10 to P90)";
export const P50_NAME = "P50 (the median at each time step, not a single run)";

export interface TimeSeriesParams {
  results: Pick<ResultsData, "hourly" | "quarterHour">;
  resolution: Resolution;
  /** Load lines to draw; default all three. The results screen starts with Total only. */
  loads?: LoadKey[];
  /** Ignored in the daily view (no band there). */
  showBand: boolean;
  showTemperature: boolean;
  /** Phone-width layout: narrower side margins, taller top so a wrapped legend clears the axis titles. */
  compact?: boolean;
}

export const GRID_TOP = { wide: 72, compact: 104 } as const;

function bandSeries(x: string) {
  return [
    { type: "line" as const, name: "P10 (base)", encode: { x, y: "p10" }, stack: "band", silent: true, symbol: "none", lineStyle: { width: 0, opacity: 0 }, areaStyle: { opacity: 0 }, ...fastBase },
    { type: "line" as const, name: BAND_NAME, encode: { x, y: "span" }, stack: "band", symbol: "none", z: 1, itemStyle: { color: OKABE_ITO.bandBlue }, lineStyle: { width: 0, opacity: 0 }, areaStyle: { color: OKABE_ITO.bandBlue, opacity: 1 }, ...fastBase },
    // The median always lies inside the band: a white dashed line there; its legend swatch gets a black border.
    { type: "line" as const, name: P50_NAME, color: OKABE_ITO.white, z: 2, itemStyle: { color: OKABE_ITO.white, borderColor: OKABE_ITO.black, borderWidth: 1 }, encode: { x, y: "p50" }, lineStyle: { width: 1, type: "dashed" as const, color: OKABE_ITO.white }, ...fast },
  ];
}

export function buildTimeSeriesOption(p: TimeSeriesParams): EChartsCoreOption {
  const d = viewAt(p.results, p.resolution);
  const daily = p.resolution === "1d";
  const shown = p.loads ?? LOAD_DEFS.map((l) => l.key);
  const loads = LOAD_DEFS.filter((l) => shown.includes(l.key)).map((s) => ({
    type: "line" as const,
    name: daily ? `${s.name}, daily average` : s.name,
    color: s.color,
    encode: { x: "ts", y: s.key },
    lineStyle: { width: s.key === "total" ? 1.5 : 1, type: s.dash },
    z: 3, // lines on top of the band
    ...fast,
  }));
  const peak =
    daily && shown.includes("total")
      ? [{ type: "line" as const, name: DAILY_PEAK_NAME, color: OKABE_ITO.vermillion, encode: { x: "ts", y: "dailyPeak" }, lineStyle: { width: 1, type: DASH_DOT }, z: 3, ...fast }]
      : [];
  const showBand = p.showBand && !daily;
  const band = showBand ? bandSeries("ts") : [];
  const showTemp = p.showTemperature && d.temperature !== null;
  const tempName = daily ? "Temperature, daily average (°C)" : "Temperature (°C)";
  const temp = showTemp
    ? [{ type: "line" as const, name: tempName, yAxisIndex: 1, color: OKABE_ITO.reddishPurple, encode: { x: "ts", y: "temperature" }, lineStyle: { width: 1, type: "dashed" as const }, z: 3, ...fast }]
    : [];
  return {
    ...base,
    grid: { ...base.grid, left: p.compact ? 44 : 64, right: p.compact ? 44 : 64, top: p.compact ? GRID_TOP.compact : GRID_TOP.wide },
    legend: {
      top: 4,
      icon: "rect",
      itemGap: p.compact ? 8 : 10,
      data: [...loads.map((l) => l.name), ...peak.map((l) => l.name), ...(showBand ? [BAND_NAME, P50_NAME] : []), ...(showTemp ? [tempName] : [])],
    },
    dataset: { source: columns(d) },
    tooltip: { show: false }, // replaced by the DOM overlay
    xAxis: { type: "time" },
    yAxis: [
      { ...yKw, name: daily ? "kW (daily)" : "kW", nameGap: 14 },
      ...(showTemp ? [{ type: "value", name: "°C", position: "right", splitLine: { show: false }, scale: true, nameGap: 14 }] : []),
    ],
    dataZoom: [
      { type: "inside", xAxisIndex: 0, filterMode: "filter" },
      { type: "slider", xAxisIndex: 0, filterMode: "filter", height: 24, bottom: 24 },
    ],
    series: [...band, ...loads, ...peak, ...temp], // band first so the lines are drawn over it
  };
}

/** x of the i-th (0-based) value of an n-hour load-duration curve: the share of hours at or above that load. */
export function ldcPercent(i: number, n: number): number {
  return ((i + 1) / n) * 100;
}

export const LDC_BAND_NAME = "Total: P10 to P90 range";

export function buildLoadDurationOption(ldc: Record<LoadPart, Envelope>, compact = false): EChartsCoreOption {
  const n = ldc.total.mean.length;
  const pairs = (y: ArrayLike<number>) => Array.from(y, (v, i) => [ldcPercent(i, n), gap(v)]);
  const total = ldc.total;
  return {
    ...base,
    grid: { ...base.grid, top: compact ? GRID_TOP.compact : GRID_TOP.wide, left: compact ? 52 : 64, right: compact ? 16 : 64 },
    tooltip: { trigger: "axis", axisPointer: { type: "cross" }, valueFormatter: (v: number) => (typeof v === "number" ? `${v.toFixed(1)} kW` : "") },
    legend: { top: 4, data: [...LOAD_DEFS.map((d) => d.name), LDC_BAND_NAME] },
    xAxis: { type: "value", name: "% of hours at or above", nameLocation: "middle", nameGap: 28, min: 0, max: 100 },
    yAxis: yKw,
    series: [
      { type: "line", name: "P10 (base)", data: pairs(total.p10), stack: "ldc-band", silent: true, symbol: "none", lineStyle: { width: 0, opacity: 0 }, areaStyle: { opacity: 0 }, tooltip: { show: false }, ...fastBase },
      { type: "line", name: LDC_BAND_NAME, data: Array.from(total.p90, (v, i) => [ldcPercent(i, n), gap(v - total.p10[i])]), stack: "ldc-band", symbol: "none", z: 1, itemStyle: { color: OKABE_ITO.bandBlue }, lineStyle: { width: 0, opacity: 0 }, areaStyle: { color: OKABE_ITO.bandBlue, opacity: 0.5 }, tooltip: { show: false }, ...fastBase },
      ...LOAD_DEFS.map((s) => ({ type: "line", name: s.name, color: s.color, data: pairs(ldc[s.key].mean), lineStyle: { width: 1.5, type: s.dash }, z: 3, ...fast })),
    ],
  };
}

export const SEASON_DEFS: Record<Season, { name: string; color: string; dash: "solid" | "dashed" | "dotted" | number[] }> = {
  winter: { name: "Winter (Dec-Feb)", color: OKABE_ITO.blue, dash: "solid" },
  spring: { name: "Spring (Mar-May)", color: OKABE_ITO.bluishGreen, dash: "dashed" },
  summer: { name: "Summer (Jun-Aug)", color: OKABE_ITO.vermillion, dash: "dotted" },
  fall: { name: "Fall (Sep-Nov)", color: OKABE_ITO.orange, dash: DASH_DOT },
};

export const HOUR_LABELS = Array.from({ length: 24 }, (_, h) => `${pad(h)}:00`);

export function buildSeasonalOption(seasonal: Record<LoadPart, Record<Season, Envelope>>, compact = false): EChartsCoreOption {
  return {
    ...base,
    grid: { ...base.grid, top: compact ? GRID_TOP.compact : GRID_TOP.wide, left: compact ? 52 : 64, right: compact ? 16 : 64 },
    tooltip: { trigger: "axis", valueFormatter: (v: number) => (typeof v === "number" ? `${v.toFixed(1)} kW` : "no data") },
    xAxis: { type: "category", data: HOUR_LABELS, name: "hour of day (as recorded in the source data)", nameLocation: "middle", nameGap: 28 },
    yAxis: yKw,
    series: SEASONS.map((s) => ({
      type: "line",
      name: SEASON_DEFS[s].name,
      color: SEASON_DEFS[s].color,
      data: Array.from(seasonal.total[s].mean, gap),
      showSymbol: false,
      lineStyle: { width: 2, type: SEASON_DEFS[s].dash },
    })),
  };
}

type Scalars = NonNullable<ResultsData["scalars"]>;

/** Bars = the middle value (P50) of each sector's annual energy across the simulated neighbourhoods, MWh. */
export function buildSplitOption(scalars: Scalars): EChartsCoreOption {
  return {
    ...base,
    color: [OKABE_ITO.orange, OKABE_ITO.blue],
    legend: { show: false },
    tooltip: { trigger: "axis", valueFormatter: (v: number) => `${v.toFixed(1)} MWh` },
    xAxis: { type: "category", data: ["Residential", "Commercial"] },
    yAxis: { type: "value", name: "MWh per year" },
    series: [
      {
        type: "bar",
        name: "Annual energy, middle value (MWh)",
        colorBy: "data",
        data: [scalars.annualEnergyResidentialKwh.p50 / 1000, scalars.annualEnergyCommercialKwh.p50 / 1000],
        barWidth: "40%",
      },
    ],
  };
}

// Order chosen so neighbouring stacked areas are far apart in hue and lightness (orange and vermillion are not adjacent).
const TYPE_COLORS = [OKABE_ITO.blue, OKABE_ITO.orange, OKABE_ITO.bluishGreen, OKABE_ITO.reddishPurple, OKABE_ITO.black, OKABE_ITO.vermillion, OKABE_ITO.bandBlue];

/** Largest first: which building types use the most energy over the year (engine mean across neighbourhoods). */
export function sortedByEnergy(types: BuildingTypeLoad[]): BuildingTypeLoad[] {
  return [...types].sort((a, b) => b.meanAnnualEnergyKwh - a.meanAnnualEnergyKwh);
}

export function buildByTypeEnergyOption(types: BuildingTypeLoad[], label: (name: string) => string, compact = false): EChartsCoreOption {
  const sorted = sortedByEnergy(types);
  return {
    ...base,
    color: [OKABE_ITO.blue],
    legend: { show: false },
    grid: { left: compact ? 110 : 180, right: 32, top: 16, bottom: 48 },
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" }, valueFormatter: (v: number) => `${v.toFixed(1)} MWh` },
    xAxis: {
      type: "value",
      name: compact ? "MWh per year (average)" : "MWh per year (average across simulated neighbourhoods)",
      nameLocation: "middle",
      nameGap: 28,
      splitNumber: compact ? 2 : 5,
      axisLabel: { hideOverlap: true },
    },
    // Long names wrap onto several lines rather than being cut off.
    yAxis: { type: "category", data: sorted.map((t) => label(t.name)), inverse: true, axisLabel: { width: compact ? 100 : 170, overflow: "break", lineHeight: 14 } },
    series: [{ type: "bar", name: "Annual energy (MWh)", data: sorted.map((t) => t.meanAnnualEnergyKwh / 1000), barMaxWidth: 28 }],
  };
}

/** Hourly mean load per type, stacked (the engine's type means add up to the total mean). Starts on two weeks. */
export function buildByTypeHourlyOption(types: BuildingTypeLoad[], ts: Float64Array, label: (name: string) => string, compact = false): EChartsCoreOption {
  const twoWeeks = Math.min(100, ((14 * 24) / Math.max(1, ts.length)) * 100);
  return {
    ...base,
    color: TYPE_COLORS,
    grid: { ...base.grid, left: compact ? 52 : 64, right: compact ? 16 : 64, top: compact ? GRID_TOP.compact : GRID_TOP.wide },
    legend: { top: 4, data: types.map((t) => label(t.name)) },
    tooltip: { trigger: "axis", valueFormatter: (v: number) => (typeof v === "number" ? `${v.toFixed(1)} kW` : "") },
    xAxis: { type: "time" },
    yAxis: { ...yKw, name: "kW (hourly mean, stacked)", scale: false },
    dataZoom: [
      { type: "inside", xAxisIndex: 0, filterMode: "filter", start: 0, end: twoWeeks },
      { type: "slider", xAxisIndex: 0, filterMode: "filter", height: 24, bottom: 24, start: 0, end: twoWeeks },
    ],
    series: types.map((t) => ({
      type: "line",
      name: label(t.name),
      stack: "types",
      areaStyle: { opacity: 0.85 },
      lineStyle: { width: 0.5 },
      showSymbol: false,
      emphasis: { disabled: true },
      data: Array.from(t.hourly.mean, (v, i) => [ts[i], gap(v)]),
    })),
  };
}
