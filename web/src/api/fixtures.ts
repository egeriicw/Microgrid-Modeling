// Deterministic synthetic data for the mock client and tests. NOT real data and not a model of any real
// neighborhood; it only has the right size and shape (seasonal + diurnal + weekday, weather-driven, with an
// ensemble band). Ported from the ECharts spike (web/spikes/echarts-35k/src/data.ts).
import { SEASONS, type BuildingType, type FilterOption, type LoadSeries, type Season } from "./types";

/** Linear-interpolation percentile (numpy's default), used only to build the synthetic fixtures below. */
export function percentile(values: ArrayLike<number>, p: number): number {
  if (values.length === 0) throw new Error("percentile: empty input");
  if (!(p >= 0 && p <= 100)) throw new Error(`percentile: p must be within [0, 100], got ${p}`);
  const sorted = Float64Array.from(values).sort();
  const rank = (p / 100) * (sorted.length - 1);
  const lo = Math.floor(rank);
  const hi = Math.ceil(rank);
  return sorted[lo] + (sorted[hi] - sorted[lo]) * (rank - lo);
}

export const YEAR_2018_START_MS = Date.UTC(2018, 0, 1);
export const STEP_15_MIN_MS = 15 * 60 * 1000;
export const FULL_YEAR_POINTS = 35_040;
const REALIZATIONS = 25;

export const BUILDING_TYPES: BuildingType[] = [
  { id: "sf", label: "Single-family detached", sector: "residential", source: "resstock", description: null, active: true },
  { id: "mf", label: "Multifamily", sector: "residential", source: "resstock", description: null, active: true },
  { id: "office", label: "Office", sector: "commercial", source: "comstock", description: null, active: true },
  { id: "retail", label: "Retail", sector: "commercial", source: "comstock", description: null, active: true },
  // Like the real catalogue's `civic`: listed, but the server cannot model it yet and refuses it.
  { id: "civic", label: "Civic building", sector: "commercial", source: "comstock", description: null, active: false },
];

export const FILTER_OPTIONS: FilterOption[] = [
  { id: "vintage", label: "Vintage", values: ["Any", "Before 1980", "1980-2009", "2010 or later"] },
];

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function gaussian(rand: () => number): number {
  const u = Math.max(rand(), 1e-12);
  return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * rand());
}

/** `points` 15-minute samples starting 2018-01-01 UTC; must be a positive multiple of 4 (whole hours). */
export function generateDataset(opts: { points: number; seed?: number }): LoadSeries & { temperature: Float64Array } {
  const { points } = opts;
  if (!Number.isInteger(points) || points <= 0 || points % 4 !== 0) {
    throw new Error(`points must be a positive multiple of 4, got ${points}`);
  }
  const stepMs = STEP_15_MIN_MS;
  const rand = mulberry32(opts.seed ?? 1);
  const mk = () => new Float64Array(points);
  const [ts, temperature, residential, commercial, total, p10, p50, p90] = [mk(), mk(), mk(), mk(), mk(), mk(), mk(), mk()];
  const level = Array.from({ length: REALIZATIONS }, () => 1 + 0.05 * gaussian(rand));
  const scratch = new Float64Array(REALIZATIONS);

  let weather = 0;
  for (let i = 0; i < points; i++) {
    const t = YEAR_2018_START_MS + i * stepMs;
    ts[i] = t;
    const dayOfYear = (t - YEAR_2018_START_MS) / 86_400_000;
    const hour = (t % 86_400_000) / 3_600_000;
    const weekday = new Date(t).getUTCDay();
    const isWeekend = weekday === 0 || weekday === 6;

    weather = 0.998 * weather + 0.12 * gaussian(rand);
    const seasonalT = 14 - 13 * Math.cos((2 * Math.PI * (dayOfYear - 15)) / 365);
    const diurnalT = 4 * Math.sin((2 * Math.PI * (hour - 9)) / 24);
    const temp = seasonalT + diurnalT + weather;
    temperature[i] = temp;

    const cooling = Math.max(0, temp - 18);
    const heating = Math.max(0, 12 - temp);
    const resShape = 0.55 + 0.25 * Math.exp(-(((hour - 7.5) / 2) ** 2)) + 0.45 * Math.exp(-(((hour - 19.5) / 2.5) ** 2));
    const comShape = isWeekend ? 0.35 : 0.3 + 0.7 / (1 + Math.exp(-(hour - 7.5) * 1.5)) / (1 + Math.exp((hour - 18) * 1.5));
    const res = 900 * resShape + 55 * cooling * resShape + 40 * heating * (0.5 + resShape);
    const com = 700 * comShape + 30 * cooling * comShape + 12 * heating * comShape;

    let rs = 0;
    let cs = 0;
    for (let r = 0; r < REALIZATIONS; r++) {
      const f = level[r] * (1 + 0.04 * gaussian(rand));
      const g = level[(r + 7) % REALIZATIONS] * (1 + 0.06 * gaussian(rand));
      rs += res * f;
      cs += com * g;
      scratch[r] = res * f + com * g;
    }
    residential[i] = rs / REALIZATIONS;
    commercial[i] = cs / REALIZATIONS;
    total[i] = residential[i] + commercial[i];
    p10[i] = percentile(scratch, 10);
    p50[i] = percentile(scratch, 50);
    p90[i] = percentile(scratch, 90);
  }
  return { ts, stepMs, total, residential, commercial, p10, p50, p90, temperature };
}

// ------------------------------------------------------------------------------------------------------------------
// An engine-shaped results document (docs/reference/results-schema.md, schema 1.1) for the mock client and tests.
// The numbers are synthetic, but every summary follows the engine's rules (synthetic/results.py): envelopes across
// runs at each step, hourly kW = mean of the four 15-minute kW values, load-duration = each run sorted high to low then
// the envelope, seasonal = per run the mean kW at each hour of day over the season's days then the envelope, and
// scalars = each run's peak / energy / load factor summarized across runs. The results screen itself never does this.

type Env = { mean_kw: (number | null)[]; p10_kw: (number | null)[]; p50_kw: (number | null)[]; p90_kw: (number | null)[] };

function envelopeOf(rows: Float64Array[], len: number): Env {
  const out: Env = { mean_kw: new Array(len), p10_kw: new Array(len), p50_kw: new Array(len), p90_kw: new Array(len) };
  const col = new Float64Array(rows.length);
  for (let i = 0; i < len; i++) {
    let sum = 0;
    for (let r = 0; r < rows.length; r++) {
      col[r] = rows[r][i];
      sum += col[r];
    }
    if (!Number.isFinite(sum)) {
      out.mean_kw[i] = out.p10_kw[i] = out.p50_kw[i] = out.p90_kw[i] = null; // like the engine: a season with no data
      continue;
    }
    col.sort();
    const at = (p: number) => {
      const rank = (p / 100) * (col.length - 1);
      const lo = Math.floor(rank);
      return col[lo] + (col[Math.ceil(rank)] - col[lo]) * (rank - lo);
    };
    out.mean_kw[i] = sum / rows.length;
    out.p10_kw[i] = at(10);
    out.p50_kw[i] = at(50);
    out.p90_kw[i] = at(90);
  }
  return out;
}

function statsOf(values: number[]) {
  const n = values.length;
  const mean = values.reduce((a, b) => a + b, 0) / n;
  const std = n > 1 ? Math.sqrt(values.reduce((a, b) => a + (b - mean) ** 2, 0) / (n - 1)) : 0;
  return { mean, std, p10: percentile(values, 10), p50: percentile(values, 50), p90: percentile(values, 90), min: Math.min(...values), max: Math.max(...values), n };
}

const SEASON_MONTHS: Record<Season, number[]> = { winter: [11, 0, 1], spring: [2, 3, 4], summer: [5, 6, 7], fall: [8, 9, 10] };

/** `points` 15-minute steps from 2018-01-01 00:00 local time (a positive multiple of 4); `runs` simulated neighbourhoods. */
export function generateResultsDocument(opts: { points: number; seed?: number; runs?: number }): Record<string, unknown> {
  const { points } = opts;
  if (!Number.isInteger(points) || points <= 0 || points % 4 !== 0) throw new Error(`points must be a positive multiple of 4, got ${points}`);
  const runs = opts.runs ?? 20;
  const rand = mulberry32(opts.seed ?? 1);
  const hours = points / 4;
  const resQ = Array.from({ length: runs }, () => new Float64Array(points));
  const comQ = Array.from({ length: runs }, () => new Float64Array(points));
  const tempQ = new Float64Array(points);
  const level = Array.from({ length: runs }, () => 1 + 0.06 * gaussian(rand));
  const sfShare = Array.from({ length: runs }, () => 0.55 + 0.1 * rand());
  const officeShare = Array.from({ length: runs }, () => 0.6 + 0.1 * rand());

  let weather = 0;
  for (let i = 0; i < points; i++) {
    const t = YEAR_2018_START_MS + i * STEP_15_MIN_MS;
    const dayOfYear = (t - YEAR_2018_START_MS) / 86_400_000;
    const hour = (t % 86_400_000) / 3_600_000;
    const weekday = new Date(t).getUTCDay();
    const isWeekend = weekday === 0 || weekday === 6;
    weather = 0.998 * weather + 0.12 * gaussian(rand);
    const temp = 14 - 13 * Math.cos((2 * Math.PI * (dayOfYear - 15)) / 365) + 4 * Math.sin((2 * Math.PI * (hour - 9)) / 24) + weather;
    tempQ[i] = temp;
    const cooling = Math.max(0, temp - 18);
    const heating = Math.max(0, 12 - temp);
    const resShape = 0.55 + 0.25 * Math.exp(-(((hour - 7.5) / 2) ** 2)) + 0.45 * Math.exp(-(((hour - 19.5) / 2.5) ** 2));
    const comShape = isWeekend ? 0.35 : 0.3 + 0.7 / (1 + Math.exp(-(hour - 7.5) * 1.5)) / (1 + Math.exp((hour - 18) * 1.5));
    const res = 900 * resShape + 55 * cooling * resShape + 40 * heating * (0.5 + resShape);
    const com = 700 * comShape + 30 * cooling * comShape + 12 * heating * comShape;
    for (let r = 0; r < runs; r++) {
      resQ[r][i] = res * level[r] * (1 + 0.04 * gaussian(rand));
      comQ[r][i] = com * level[(r + 7) % runs] * (1 + 0.06 * gaussian(rand));
    }
  }

  const hourlyOf = (q: Float64Array) => {
    const h = new Float64Array(q.length / 4);
    for (let k = 0; k < h.length; k++) h[k] = (q[4 * k] + q[4 * k + 1] + q[4 * k + 2] + q[4 * k + 3]) / 4;
    return h;
  };
  const totQ = resQ.map((r, k) => r.map((v, i) => v + comQ[k][i]));
  const resH = resQ.map(hourlyOf);
  const comH = comQ.map(hourlyOf);
  const totH = resH.map((r, k) => r.map((v, i) => v + comH[k][i]));
  const types: Record<string, { source: string; rows: Float64Array[] }> = {
    sf: { source: "resstock", rows: resH.map((r, k) => r.map((v) => v * sfShare[k])) },
    mf: { source: "resstock", rows: resH.map((r, k) => r.map((v) => v * (1 - sfShare[k]))) },
    office: { source: "comstock", rows: comH.map((r, k) => r.map((v) => v * officeShare[k])) },
    retail: { source: "comstock", rows: comH.map((r, k) => r.map((v) => v * (1 - officeShare[k]))) },
  };
  const sum = (a: Float64Array) => a.reduce((x, y) => x + y, 0);
  const max = (a: Float64Array) => a.reduce((x, y) => Math.max(x, y), -Infinity);
  const sortedDesc = (a: Float64Array) => Float64Array.from(a).sort().reverse();
  const seasonal = (rows: Float64Array[]) => {
    const out = {} as Record<Season, Env>;
    for (const s of SEASONS) {
      const perRun = rows.map((row) => {
        const sums = new Float64Array(24);
        const counts = new Float64Array(24);
        for (let k = 0; k < hours; k++) {
          if (!SEASON_MONTHS[s].includes(new Date(YEAR_2018_START_MS + k * 3_600_000).getUTCMonth())) continue;
          sums[k % 24] += row[k];
          counts[k % 24] += 1;
        }
        return sums.map((v, h) => (counts[h] ? v / counts[h] : Number.NaN));
      });
      out[s] = envelopeOf(perRun, 24);
    }
    return out;
  };
  const peaks = totH.map(max);
  const energies = totH.map(sum);

  return {
    schema_version: "1.1",
    engine_version: "demo data",
    seeds: { composition_seed: 1, archetype_seed: 2, perturbation_seed: 3 },
    config_snapshot: { ensemble: { mode: "adaptive", max_runs: runs + 2 } },
    datasets: {
      resstock: { dataset_id: "resstock:2025r1:amy2018:baseline:DC" },
      comstock: { dataset_id: "comstock:2025r3:amy2018:baseline:DC" },
    },
    metrics: [],
    converged: true,
    n_attempted: runs + 2,
    n_rejected: 2,
    convergence: {
      rule: "prd_default",
      converged: true,
      checks: [{ rule: "prd_default", n_attempted: runs + 2, n_feasible: runs, passed: true, consecutive_passes: 2, required_passes: 2, converged: true }],
    },
    results: {
      schema_version: "1.1",
      units: { power: "kW", energy: "kWh", temperature: "degC" },
      n_runs: runs,
      percentiles: [10, 50, 90],
      time: {
        hourly: { start: "2018-01-01T00:00:00", step_minutes: 60, count: hours },
        "15min": { start: "2018-01-01T00:00:00", step_minutes: 15, count: points },
      },
      envelopes: {
        hourly: { total: envelopeOf(totH, hours), residential: envelopeOf(resH, hours), commercial: envelopeOf(comH, hours) },
        "15min": { total: envelopeOf(totQ, points), residential: envelopeOf(resQ, points), commercial: envelopeOf(comQ, points) },
      },
      by_building_type: Object.fromEntries(
        Object.entries(types).map(([name, t]) => [
          name,
          { source: t.source, mean_annual_energy_kwh: t.rows.map(sum).reduce((a, b) => a + b, 0) / runs, hourly: envelopeOf(t.rows, hours) },
        ]),
      ),
      load_duration: {
        hourly: {
          total: envelopeOf(totH.map(sortedDesc), hours),
          residential: envelopeOf(resH.map(sortedDesc), hours),
          commercial: envelopeOf(comH.map(sortedDesc), hours),
        },
      },
      seasonal_daily: {
        seasons: { winter: ["Dec", "Jan", "Feb"], spring: ["Mar", "Apr", "May"], summer: ["Jun", "Jul", "Aug"], fall: ["Sep", "Oct", "Nov"] },
        hours: Array.from({ length: 24 }, (_, h) => h),
        profiles: { total: seasonal(totH), residential: seasonal(resH), commercial: seasonal(comH) },
      },
      scalars: {
        peak_kw: statsOf(peaks),
        annual_energy_kwh: statsOf(energies),
        load_factor: statsOf(energies.map((e, k) => e / (peaks[k] * hours))),
        annual_energy_residential_kwh: statsOf(resH.map(sum)),
        annual_energy_commercial_kwh: statsOf(comH.map(sum)),
      },
      energy_check: { checked: true, max_relative_difference: 0, tolerance: 1e-5 },
      temperature: {
        available: true,
        reason: null,
        units: "degC",
        source: { kind: "timeseries_column", column: "out.outdoor_air_drybulb_temp_c", declared_units: "C", file: null, time_column: null },
        source_resolution: "15min",
        hourly: Array.from(hourlyOf(tempQ)),
        "15min": Array.from(tempQ),
        derivation: { hourly: "mean of the four 15-minute values in each hour", "15min": "source values" },
        consistency: null,
      },
    },
  };
}
