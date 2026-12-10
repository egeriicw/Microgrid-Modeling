// Data-table alternatives to each chart (keyboard and screen-reader friendly). The values are the engine's fields,
// except the daily table, whose columns say they are worked out from the engine's hourly results.
import { SEASONS, type BuildingTypeLoad, type Envelope, type LoadPart, type LoadSeries, type ResultsData, type Season } from "../../api/types";
import { HOUR_LABELS, SEASON_DEFS, ldcPercent, sortedByEnergy } from "./chartOptions";
import { dailySummary } from "./stats";

export interface TableData {
  caption: string;
  columns: string[];
  rows: (string | number)[][];
}

const WEATHER = (weatherYear: string) => `weather year ${weatherYear}`;
const f1 = (v: number) => (Number.isFinite(v) ? v.toFixed(1) : "no data");

/** From the engine's HOURLY series: each day's average and highest hourly mean (and average temperature). */
export function dailyTable(hourly: LoadSeries, weatherYear: string): TableData {
  const rows = dailySummary(hourly.ts, hourly.total, hourly.temperature);
  const columns = ["Date (local time)", "Daily average of the hourly mean load (kW)", "Highest hourly mean load of the day (kW)"];
  if (!hourly.temperature) {
    return { caption: `Daily total load worked out from the hourly results, ${WEATHER(weatherYear)}`, columns, rows: rows.map((r) => [r.date, f1(r.meanKw), f1(r.peakKw)]) };
  }
  return {
    caption: `Daily total load and temperature worked out from the hourly results, ${WEATHER(weatherYear)}`,
    columns: [...columns, "Daily average temperature (°C)"],
    rows: rows.map((r) => [r.date, f1(r.meanKw), f1(r.peakKw), f1(r.meanTempC)]),
  };
}

/** The engine's load-duration curve read at 10% steps of the hours (the first row is the highest hour). */
export function loadDurationTable(ldc: Record<LoadPart, Envelope>, weatherYear: string): TableData {
  const n = ldc.total.mean.length;
  const rows = Array.from({ length: 11 }, (_, k) => {
    const i = k === 0 ? 0 : Math.min(n - 1, Math.max(0, Math.round((k / 10) * n) - 1));
    return [ldcPercent(i, n).toFixed(1), f1(ldc.total.mean[i]), f1(ldc.total.p10[i]), f1(ldc.total.p90[i]), f1(ldc.residential.mean[i]), f1(ldc.commercial.mean[i])];
  });
  return {
    caption: `Load-duration curve read every 10 percent of the hours, ${WEATHER(weatherYear)}`,
    columns: ["Share of hours at or above (%)", "Total, mean (kW)", "Total, P10 (kW)", "Total, P90 (kW)", "Residential, mean (kW)", "Commercial, mean (kW)"],
    rows,
  };
}

export function seasonalTable(seasonal: Record<LoadPart, Record<Season, Envelope>>, weatherYear: string): TableData {
  return {
    caption: `Average daily profile of total load by season (mean across simulated neighbourhoods), ${WEATHER(weatherYear)}`,
    columns: ["Hour of day (as recorded in the source data)", ...SEASONS.map((s) => `${SEASON_DEFS[s].name} (kW)`)],
    rows: HOUR_LABELS.map((label, h) => [label, ...SEASONS.map((s) => f1(seasonal.total[s].mean[h]))]),
  };
}

export function splitTable(scalars: NonNullable<ResultsData["scalars"]>, weatherYear: string): TableData {
  const row = (name: string, s: { p10: number; p50: number; p90: number }) => [name, f1(s.p50 / 1000), f1(s.p10 / 1000), f1(s.p90 / 1000)];
  return {
    caption: `Annual energy by sector across the simulated neighbourhoods, ${WEATHER(weatherYear)}`,
    columns: ["Sector", "Middle value, P50 (MWh)", "Low end, P10 (MWh)", "High end, P90 (MWh)"],
    rows: [row("Residential", scalars.annualEnergyResidentialKwh), row("Commercial", scalars.annualEnergyCommercialKwh)],
  };
}

export function byTypeTable(types: BuildingTypeLoad[], label: (name: string) => string, weatherYear: string): TableData {
  return {
    caption: `Annual energy by building type (average across simulated neighbourhoods), ${WEATHER(weatherYear)}`,
    columns: ["Building type", "Data source", "Average annual energy (MWh)"],
    rows: sortedByEnergy(types).map((t) => [label(t.name), t.source ?? "not reported", f1(t.meanAnnualEnergyKwh / 1000)]),
  };
}
