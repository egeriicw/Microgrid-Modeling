// Translation between the API's JSON (types generated from api/openapi.json) and the UI's domain types.
// Only renaming and reshaping: every number shown is computed by the engine/API.
import type { components } from "./generated/openapi";
import {
  SEASONS,
  SEED_KEYS,
  TERMINAL_STATES,
  type BuildingType,
  type BuildingTypeLoad,
  type Composition,
  type ConvergenceInfo,
  type DataFiles,
  type Envelope,
  type LoadPart,
  type LoadSeries,
  type ProgressPayload,
  type ResultsData,
  type RunSummary,
  type Season,
  type Spread,
  type RunEvent,
  type RunState,
  type RunStatus,
  type ScenarioConfig,
  type Seeds,
  type Session,
} from "./types";

type RunOut = components["schemas"]["RunOut"];
type RunDetail = components["schemas"]["RunDetail"];
type CompositionRequest = components["schemas"]["CompositionRequest"];
type CompositionEntryApi = components["schemas"]["CompositionEntry"];

const STATES: readonly RunState[] = ["queued", "running", "succeeded", "failed", "cancelled"];
const isObj = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
const num = (v: unknown): number | undefined => (typeof v === "number" && Number.isFinite(v) ? v : undefined);
const strOrNull = (v: unknown): string | null => (typeof v === "string" ? v : null);

/** `GET /me` -> Session. Every field is checked: a session the browser cannot read is refused, never guessed. */
export function sessionFromMe(me: unknown): Session {
  const bad = (what: string) => new Error(`the server's account information could not be read (${what})`);
  if (!isObj(me)) throw bad("not an object");
  if (typeof me.subject !== "string" || !me.subject) throw bad("subject");
  if (typeof me.role !== "string" || !me.role) throw bad("role");
  if (!isObj(me.permissions) || !Object.values(me.permissions).every((v) => typeof v === "boolean")) throw bad("permissions");
  if (!Array.isArray(me.run_inputs) || !me.run_inputs.every((v) => typeof v === "string")) throw bad("run_inputs");
  if (typeof me.may_set_seeds !== "boolean") throw bad("may_set_seeds");
  const l = me.limits;
  if (!isObj(l)) throw bad("limits");
  const whole = (v: unknown, what: string): number => {
    if (typeof v !== "number" || !Number.isInteger(v) || v < 0) throw bad(what);
    return v;
  };
  let demoCaps: Session["limits"]["demoCaps"] = null;
  if (l.demo_caps !== null && l.demo_caps !== undefined) {
    if (!isObj(l.demo_caps)) throw bad("limits.demo_caps");
    demoCaps = { maxBuildings: whole(l.demo_caps.max_buildings, "demo_caps.max_buildings"), maxRuns: whole(l.demo_caps.max_runs, "demo_caps.max_runs") };
  }
  return {
    subject: me.subject,
    role: me.role,
    displayName: me.subject,
    permissions: { ...(me.permissions as Record<string, boolean>) },
    runInputs: [...(me.run_inputs as string[])],
    maySetSeeds: me.may_set_seeds,
    limits: {
      maxTotalBuildings: whole(l.max_total_buildings, "max_total_buildings"),
      maxEnsembleRuns: whole(l.max_ensemble_runs, "max_ensemble_runs"),
      defaultMinRuns: whole(l.default_min_runs, "default_min_runs"),
      demoCaps,
    },
  };
}

/** `GET /building-types` -> the form's catalogue (renaming only; inactive types are kept). */
export function buildingTypesFromApi(doc: unknown): BuildingType[] {
  if (!isObj(doc) || !Array.isArray(doc.items)) throw new Error("the building type list could not be read");
  return doc.items.map((t, i) => {
    const ok =
      isObj(t) &&
      typeof t.key === "string" &&
      typeof t.label === "string" &&
      (t.building_class === "residential" || t.building_class === "commercial") &&
      (t.source === "resstock" || t.source === "comstock") &&
      typeof t.active === "boolean" &&
      (t.description === null || t.description === undefined || typeof t.description === "string");
    if (!ok) throw new Error(`building type ${i + 1} in the server's list could not be read`);
    return {
      id: t.key as string,
      label: t.label as string,
      sector: t.building_class as BuildingType["sector"],
      source: t.source as BuildingType["source"],
      description: typeof t.description === "string" && t.description ? t.description : null,
      active: t.active as boolean,
    };
  });
}

/** The form's composition -> API `CompositionRequest`. No convergence rule is sent: the server's default applies. */
export function compositionToApi(c: Composition): CompositionRequest {
  return {
    name: c.name,
    total_buildings: c.totalBuildings,
    building_types: c.entries.map(
      (e): CompositionEntryApi =>
        e.mode === "count"
          ? { building_type: e.typeId, fixed_count: e.count }
          : { building_type: e.typeId, min_fraction: e.minFraction, max_fraction: e.maxFraction },
    ),
    max_runs: c.maxRuns,
    convergence: c.convergence,
  };
}

/** `RunDetail.data_files` -> DataFiles; null when the server did not send the block. */
export function dataFilesFrom(v: unknown): DataFiles | null {
  if (!isObj(v)) return null;
  const t = isObj(v.temperature) ? v.temperature : {};
  return {
    resstockCharacteristicsFile: strOrNull(v.resstock_characteristics_file),
    comstockCharacteristicsFile: strOrNull(v.comstock_characteristics_file),
    temperature: {
      source: strOrNull(t.source),
      file: strOrNull(t.file),
      column: strOrNull(t.column),
      timeColumn: strOrNull(t.time_column),
      units: strOrNull(t.units),
    },
  };
}

export const isTerminal = (s: RunState): boolean => TERMINAL_STATES.includes(s);

const STATE_TEXT: Record<RunState, string> = {
  queued: "Queued",
  running: "Running",
  succeeded: "Finished",
  failed: "Failed",
  cancelled: "Cancelled",
};

export function seedsFrom(v: unknown): Seeds | null {
  if (!isObj(v)) return null;
  const out = {} as Seeds;
  for (const k of SEED_KEYS) {
    const n = num(v[k]);
    if (n === undefined) return null;
    out[k] = n;
  }
  return out;
}

/** Fold one engine progress payload into a run status (the counts are the engine's; nothing is derived here
 *  except rejected = attempted - feasible, which is how the engine defines a rejected run). */
export function applyProgress(s: RunStatus, p: ProgressPayload): RunStatus {
  const attempted = num(p.n_attempted) ?? s.completedRuns;
  const feasible = num(p.n_feasible) ?? s.feasible;
  return {
    ...s,
    state: s.state === "queued" ? "running" : s.state,
    stage: typeof p.message === "string" && p.message ? p.message : (p.stage ?? s.stage),
    completedRuns: attempted,
    feasible,
    rejected: Math.max(0, attempted - feasible),
    maxRuns: num(p.max_runs) ?? s.maxRuns,
    converged: p.converged === undefined ? s.converged : typeof p.converged === "boolean" ? p.converged : null,
  };
}

export function runStatusFromApi(r: RunOut | RunDetail): RunStatus {
  if (!STATES.includes(r.status)) throw new Error(`unexpected run status from the API: ${String(r.status)}`);
  const config = "composition_snapshot" in r && isObj(r.composition_snapshot) ? (r.composition_snapshot as ScenarioConfig) : null;
  const ensemble = config && isObj(config.ensemble) ? config.ensemble : null;
  const mode = ensemble?.mode === "adaptive" || ensemble?.mode === "fixed" ? ensemble.mode : null;
  // The rule the engine says it used (the finished run's result), not the one written in the stored config.
  const result = "result" in r && isObj(r.result) ? r.result : null;
  const rule = result && isObj(result.convergence) && typeof result.convergence.rule === "string" ? result.convergence.rule : null;
  const base: RunStatus = {
    runId: r.id,
    state: r.status,
    stage: STATE_TEXT[r.status],
    completedRuns: 0,
    maxRuns: num(ensemble?.max_runs) ?? null,
    feasible: 0,
    rejected: 0,
    converged: null,
    seeds: seedsFrom(r.seeds),
    config,
    engineVersion: r.engine_version,
    cancelRequested: r.cancel_requested,
    ensembleMode: mode,
    convergenceRule: rule,
    dataFiles: "data_files" in r ? dataFilesFrom(r.data_files) : null,
    ...(r.error_message ? { message: r.error_message } : {}),
  };
  const withProgress = isObj(r.progress) && Object.keys(r.progress).length > 0 ? applyProgress(base, r.progress as ProgressPayload) : base;
  // The status from the server wins over the progress fold (a terminal run stays terminal).
  return { ...withProgress, state: r.status, stage: isTerminal(r.status) && r.status !== "succeeded" ? STATE_TEXT[r.status] : withProgress.stage };
}

/** Parse one SSE message from `/runs/{id}/events`; returns null for unknown event types. */
export function runEventFrom(event: string, data: string, id: string | undefined): RunEvent | null {
  if (event !== "status" && event !== "progress") return null; // checked before parsing: unknown data may not be JSON
  const parsed: unknown = JSON.parse(data);
  if (!isObj(parsed)) throw new Error("malformed run event: data is not an object");
  if (event === "status") {
    const st = parsed.status;
    if (typeof st !== "string" || !STATES.includes(st as RunState)) throw new Error(`malformed status event: ${String(st)}`);
    return { type: "status", status: st as RunState };
  }
  if (event === "progress") {
    return {
      type: "progress",
      id: id ?? "",
      stage: String(parsed.stage ?? ""),
      message: String(parsed.message ?? ""),
      payload: isObj(parsed.payload) ? (parsed.payload as ProgressPayload) : {},
      ts: String(parsed.ts ?? ""),
    };
  }
  return null;
}

/** "product:release:weather:scenario:state" -> the weather part, upper-cased (e.g. AMY2018), if all ids agree. */
export function weatherYearFrom(datasets: unknown): string | null {
  if (!isObj(datasets)) return null;
  const years = new Set<string>();
  for (const v of Object.values(datasets)) {
    const id = isObj(v) ? v.dataset_id : undefined;
    if (typeof id !== "string") continue;
    const parts = id.split(id.includes(":") ? ":" : "/");
    if (parts.length === 5 && parts[2]) years.add(parts[2].toUpperCase());
  }
  return years.size === 1 ? [...years][0] : null;
}

function f64(v: unknown, count: number, what: string): Float64Array {
  if (!Array.isArray(v)) throw new Error(`results: ${what} is missing`);
  if (v.length !== count) throw new Error(`results: ${what} has length ${v.length}, expected ${count}`);
  const out = new Float64Array(count);
  for (let i = 0; i < count; i++) {
    const x = v[i];
    // The engine writes strict JSON; null means "no value" (e.g. a season with no data) and becomes a gap.
    if (x === null) out[i] = Number.NaN;
    else if (typeof x === "number") out[i] = x;
    else throw new Error(`results: ${what} has a non-numeric value at position ${i + 1}`);
  }
  return out;
}

/** Strict: every value must be a finite number (the schema says missing or non-finite temperatures are errors). */
function strictF64(v: unknown, count: number, what: string): Float64Array {
  const out = f64(v, count, what);
  const arr = v as unknown[];
  for (let i = 0; i < count; i++) {
    if (typeof arr[i] !== "number" || !Number.isFinite(arr[i])) {
      throw new Error(`results: ${what} has a missing or non-numeric value at position ${i + 1}`);
    }
  }
  return out;
}

/**
 * The engine's local wall-clock ISO time encoded as UTC milliseconds, so labels never shift. The schema documents
 * `start` as local time with NO offset; a start carrying "Z" or an offset is refused rather than silently ignored.
 */
function wallClockMs(iso: string): number {
  if (/(Z|[+-]\d{2}:?\d{2})$/i.test(iso)) {
    throw new Error(`results: the time axis start ${iso} carries a time zone, but the results schema documents local time without one`);
  }
  const m = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?$/.exec(iso);
  if (!m) throw new Error(`results: unreadable time axis start ${iso}`);
  return Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], m[6] ? +m[6] : 0);
}

/** An engine envelope `{mean_kw, p10_kw, p50_kw, p90_kw}` of `count` values. */
function envelopeFrom(v: unknown, count: number, what: string): Envelope {
  if (!isObj(v)) throw new Error(`results: ${what} is missing`);
  return {
    mean: f64(v.mean_kw, count, `${what} mean`),
    p10: f64(v.p10_kw, count, `${what} P10`),
    p50: f64(v.p50_kw, count, `${what} P50`),
    p90: f64(v.p90_kw, count, `${what} P90`),
  };
}

/** One resolution's load series: `time.<res>` + `envelopes.<res>` (+ `temperature.<res>` when available). */
function seriesAt(r: Record<string, unknown>, res: "hourly" | "15min", temperatureAvailable: boolean): LoadSeries {
  const time = (r.time as Record<string, unknown>)[res];
  const envs = (r.envelopes as Record<string, unknown>)[res];
  if (!isObj(time) || !isObj(envs)) throw new Error(`results: the ${res} time series is missing`);
  const count = num(time.count);
  const stepMin = num(time.step_minutes);
  if (count === undefined || stepMin === undefined || typeof time.start !== "string") throw new Error(`results: incomplete ${res} time axis`);
  const stepMs = stepMin * 60_000;
  const t0 = wallClockMs(time.start);
  const ts = new Float64Array(count);
  for (let i = 0; i < count; i++) ts[i] = t0 + i * stepMs;
  const total = envelopeFrom(envs.total, count, `${res} total`);
  const t = r.temperature as Record<string, unknown> | undefined;
  return {
    ts,
    stepMs,
    total: total.mean,
    residential: envelopeFrom(envs.residential, count, `${res} residential`).mean,
    commercial: envelopeFrom(envs.commercial, count, `${res} commercial`).mean,
    p10: total.p10,
    p50: total.p50,
    p90: total.p90,
    temperature: temperatureAvailable && t ? strictF64(t[res], count, `temperature (${res})`) : null,
  };
}

const SCALAR_KEYS = ["mean", "p10", "p50", "p90", "min", "max", "n"] as const;

function spreadFrom(v: unknown, what: string): Spread {
  if (!isObj(v)) throw new Error(`results: scalars.${what} is missing`);
  const out = {} as Spread;
  for (const k of SCALAR_KEYS) {
    const x = num(v[k]);
    if (x === undefined) throw new Error(`results: scalars.${what}.${k} is not a number`);
    out[k] = x;
  }
  return out;
}

/** A summary block is optional: absent or null = not available (null returned); present but malformed = an error. */
function optional<T>(v: unknown, read: (x: unknown) => T): T | null {
  return v === undefined || v === null ? null : read(v);
}

const PARTS: readonly LoadPart[] = ["total", "residential", "commercial"];

function convergenceFrom(doc: Record<string, unknown>): ConvergenceInfo {
  const c = doc.convergence;
  if (!isObj(c)) return { state: "not_checked", notCheckedBecause: "not_reported", rule: null };
  const rule = strOrNull(c.rule);
  // The run's mode is read, never inferred: an adaptive run can also end with no check (too few runs for one).
  const snap = doc.config_snapshot;
  const ens = isObj(snap) && isObj(snap.ensemble) ? snap.ensemble : null;
  const mode = ens?.mode === "fixed" || ens?.mode === "adaptive" ? ens.mode : null;
  const noChecks = Array.isArray(c.checks) && c.checks.length === 0;
  // Fixed size: no convergence check runs. The engine writes converged=true (schema 1.1) or null (1.2): both "not checked".
  if (mode === "fixed") return { state: "not_checked", notCheckedBecause: "fixed", rule };
  if (noChecks) return { state: "not_checked", notCheckedBecause: mode === "adaptive" ? "no_check_reached" : "not_reported", rule };
  if (c.converged === true) return { state: "converged", notCheckedBecause: null, rule };
  if (c.converged === false) return { state: "not_converged", notCheckedBecause: null, rule };
  return { state: "not_checked", notCheckedBecause: "not_reported", rule };
}

/**
 * Map the results document (docs/reference/results-schema.md) to the screen's data. Renaming only: the hourly and
 * 15-minute series, load-duration curves, seasonal profiles, scalars and per-type loads are the engine's own fields.
 */
export function resultsFromApi(runId: string, doc: unknown): ResultsData {
  if (!isObj(doc) || !isObj(doc.results)) throw new Error("results: the document has no results block");
  const r = doc.results;
  if (!isObj(r.time) || !isObj(r.envelopes)) {
    throw new Error(num(r.n_runs) === 0 ? "This run has no feasible runs, so there is no time series to show." : "results: no time series in the document");
  }
  // Temperature (schema 1.1): always present in 1.1; a 1.0 document without it counts as not available.
  const t = r.temperature;
  let temperatureNote: string | null = null;
  let tempOk = false;
  if (!isObj(t)) {
    temperatureNote = "these results use schema 1.0, which has no temperature";
  } else if (t.available !== true) {
    temperatureNote = typeof t.reason === "string" && t.reason ? t.reason : "the results do not say why";
  } else {
    if (t.units !== "degC") throw new Error(`results: temperature units ${String(t.units)} are not degC`);
    tempOk = true;
  }
  const hourly = seriesAt(r, "hourly", tempOk);
  const quarterHour = isObj(r.time["15min"]) || isObj(r.envelopes["15min"]) ? seriesAt(r, "15min", tempOk) : null;
  const hours = hourly.ts.length;

  const loadDuration = optional(r.load_duration, (v) => {
    if (!isObj(v)) throw new Error("results: load-duration block is not an object");
    const h = v.hourly;
    if (!isObj(h)) throw new Error("results: load-duration hourly block is missing");
    return Object.fromEntries(PARTS.map((p) => [p, envelopeFrom(h[p], hours, `load-duration ${p}`)])) as Record<LoadPart, Envelope>;
  });
  const seasonal = optional(r.seasonal_daily, (v) => {
    const profiles = isObj(v) ? v.profiles : undefined;
    if (!isObj(profiles)) throw new Error("results: seasonal profiles are missing");
    return Object.fromEntries(
      PARTS.map((p) => {
        const byPart = profiles[p];
        if (!isObj(byPart)) throw new Error(`results: seasonal ${p} profile is missing`);
        return [p, Object.fromEntries(SEASONS.map((s) => [s, envelopeFrom(byPart[s], 24, `seasonal ${p} ${s}`)]))];
      }),
    ) as Record<LoadPart, Record<Season, Envelope>>;
  });
  const scalars = optional(r.scalars, (v) => {
    if (!isObj(v)) throw new Error("results: scalars block is not an object");
    return {
      peakKw: spreadFrom(v.peak_kw, "peak_kw"),
      annualEnergyKwh: spreadFrom(v.annual_energy_kwh, "annual_energy_kwh"),
      loadFactor: spreadFrom(v.load_factor, "load_factor"),
      annualEnergyResidentialKwh: spreadFrom(v.annual_energy_residential_kwh, "annual_energy_residential_kwh"),
      annualEnergyCommercialKwh: spreadFrom(v.annual_energy_commercial_kwh, "annual_energy_commercial_kwh"),
    };
  });
  const byType = optional(r.by_building_type, (v) => {
    if (!isObj(v)) throw new Error("results: by_building_type is not an object");
    return Object.entries(v).map(([name, x]): BuildingTypeLoad => {
      if (!isObj(x)) throw new Error(`results: building type ${name} is not an object`);
      const e = num(x.mean_annual_energy_kwh);
      if (e === undefined) throw new Error(`results: building type ${name} has no mean_annual_energy_kwh`);
      return { name, source: strOrNull(x.source), meanAnnualEnergyKwh: e, hourly: envelopeFrom(x.hourly, hours, `building type ${name}`) };
    });
  });
  const nRuns = num(r.n_runs);
  if (nRuns === undefined) throw new Error("results: n_runs is missing");
  return {
    runId,
    weatherYear: weatherYearFrom(doc.datasets),
    calibrationStatus: null,
    hourly,
    quarterHour,
    temperatureNote,
    nRuns,
    nRejected: num(doc.n_rejected) ?? null,
    convergence: convergenceFrom(doc),
    scalars,
    loadDuration,
    seasonal,
    byType,
  };
}

/** The API stores UTC. SQLite returns its stamps without a zone: mark those as UTC so no browser reads them as local. */
export function utcStamp(iso: string): string {
  return /(Z|[+-]\d{2}:?\d{2})$/i.test(iso) ? iso : `${iso}Z`;
}

/** One `GET /runs` item (RunOut) -> RunSummary. */
export function runSummaryFromApi(r: RunOut): RunSummary {
  if (!STATES.includes(r.status)) throw new Error(`unexpected run status from the API: ${String(r.status)}`);
  return {
    runId: r.id,
    state: r.status,
    createdAt: utcStamp(r.created_at),
    finishedAt: r.finished_at ? utcStamp(r.finished_at) : null,
    owner: r.owner ?? null,
    errorMessage: r.error_message ?? null,
  };
}
