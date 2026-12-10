// Domain types and the ApiClient interface. The UI depends only on this file. Two implementations: the mock
// (fixtures, for tests and offline work) and HttpApiClient (the real API, typed from src/api/generated/).
// The real API (api/openapi.json) is the source of truth for every shape here.
// Business rules (sampling, convergence, feasibility, role enforcement) live in the engine/API, not here.

export type Role = "admin" | "client" | "demo";

/** Size caps from `GET /me` (`limits`). The server enforces them; the form only checks them early. */
export interface Limits {
  maxTotalBuildings: number;
  maxEnsembleRuns: number;
  /** The engine's default minimum number of runs when convergence is on. */
  defaultMinRuns: number;
  /** Stricter caps for the demo role; null for other roles. */
  demoCaps: { maxBuildings: number; maxRuns: number } | null;
}

/**
 * Who is signed in and what the server lets them do, exactly as `GET /me` reports it. The browser never decides
 * any of this; it only hides controls the server would refuse (and the server still enforces every rule).
 */
export interface Session {
  subject: string;
  /** The role name as the server reports it (admin, client or demo today). */
  role: string;
  displayName: string;
  /** Permission flags, e.g. {"filters.use": false}. A flag that is absent counts as not granted. */
  permissions: Record<string, boolean>;
  /** Which `POST /runs` inputs the server accepts from this caller: "composition", "composition_id", "config". */
  runInputs: string[];
  maySetSeeds: boolean;
  limits: Limits;
}

export interface BuildingType {
  id: string;
  label: string;
  sector: "residential" | "commercial";
  source: "resstock" | "comstock";
  /** Plain-language description from the server, when it has one. */
  description: string | null;
  /** False: listed but not usable yet (the server refuses a composition naming it). */
  active: boolean;
}

export interface FilterOption {
  id: string;
  label: string;
  values: string[];
}

export type EntryMode = "fraction" | "count";

/**
 * Mirrors the engine's category config: either a fixed count, or a fraction range (min..max share of the buildings
 * left after fixed counts are taken out). See src/microgrid/community_load/synthetic/composition.py.
 */
export type CompositionEntry =
  | { typeId: string; mode: "fraction"; minFraction: number; maxFraction: number }
  | { typeId: string; mode: "count"; count: number };

/** The three engine seeds (API `RunCreate.seeds`, engine `rng` section). */
export const SEED_KEYS = ["composition_seed", "archetype_seed", "perturbation_seed"] as const;
export type SeedKey = (typeof SEED_KEYS)[number];
export type Seeds = Record<SeedKey, number>;

export interface Composition {
  name: string;
  totalBuildings: number;
  entries: CompositionEntry[];
  /** Seeds left out are drawn fresh by the server (FR-ENG-4: random by default, always recorded). */
  seeds: Partial<Seeds>;
  maxRuns: number;
  /**
   * On: stop early when the server's convergence rule holds (the rule is the server's default; the browser never
   * picks one). Off: a fixed ensemble of `maxRuns` runs.
   */
  convergence: boolean;
  /** Mock only: the real API takes no filter from this form yet, and the HTTP client refuses it loudly. */
  vintageFilter?: string;
}

/** A scenario config as the API stores it (`composition_snapshot`), without the server-built `data` section. */
export type ScenarioConfig = Record<string, unknown>;

/**
 * What to run. Mirrors the API's RunCreate (exactly one of config / composition id):
 * - `predefined`: a server-side composition by name (the only kind the demo role may start);
 * - `replay`: a stored config with explicit seeds (FR-ENG-4 d);
 * - `custom`: the composition form (API `composition`; the server builds the scenario from its registry).
 */
export type RunRequest =
  | { kind: "predefined"; compositionId: string }
  | { kind: "replay"; config: ScenarioConfig; seeds: Seeds }
  | { kind: "custom"; composition: Composition };

/** API run statuses (RunOut.status). */
export type RunState = "queued" | "running" | "succeeded" | "failed" | "cancelled";
export const TERMINAL_STATES: readonly RunState[] = ["succeeded", "failed", "cancelled"];

export interface RunStatus {
  runId: string;
  state: RunState;
  /** Human-readable stage text from the engine. */
  stage: string;
  completedRuns: number;
  /** Null until the server reports it (before the first progress event of a run whose config is unknown). */
  maxRuns: number | null;
  feasible: number;
  rejected: number;
  /** The engine's latest convergence answer: null = not checked (yet) or not reported. */
  converged: boolean | null;
  /** The server's error message for a failed run. */
  message?: string;
  /** Seeds the run used (resolved by the server at creation, so present from the start). */
  seeds: Seeds | null;
  /** The stored config (no server paths), used to replay the run; null when the server did not return it. */
  config: ScenarioConfig | null;
  engineVersion: string;
  cancelRequested: boolean;
  /** `ensemble.mode` of the stored config: "adaptive" = convergence on, "fixed" = off; null if not reported. */
  ensembleMode: "adaptive" | "fixed" | null;
  /** The convergence rule the engine reports in the finished run's result; null until then or if not reported. */
  convergenceRule: string | null;
  /** Which data files the run read (file names only); null when the server does not report them. */
  dataFiles: DataFiles | null;
}

/** API `RunDetail.data_files`: provenance as file names, never paths. A null field = not recorded for this run. */
export interface DataFiles {
  resstockCharacteristicsFile: string | null;
  comstockCharacteristicsFile: string | null;
  temperature: {
    /** "none" | "timeseries_column" | "weather_file" as declared; null for runs stored before it was recorded. */
    source: string | null;
    file: string | null;
    column: string | null;
    timeColumn: string | null;
    units: string | null;
  };
}

/** Progress payload of one engine event (engine ProgressEvent, stored by the worker as JSON). */
export interface ProgressPayload {
  stage?: string;
  run_index?: number;
  n_attempted?: number;
  n_feasible?: number;
  max_runs?: number;
  converged?: boolean | null;
  message?: string;
  convergence?: Record<string, unknown> | null;
}

/** One server-sent event from `/runs/{id}/events`. */
export type RunEvent =
  | { type: "progress"; id: string; stage: string; message: string; payload: ProgressPayload; ts: string }
  | { type: "status"; status: RunState };

/** A year of data at one resolution. Arrays are parallel and have the same length (8,760 hourly, 35,040 at 15 min). */
export interface LoadSeries {
  /** ms since epoch; the engine's local wall-clock time is encoded as if it were UTC so no browser time zone shifts it; labels say "local time" (the results document gives no zone). */
  ts: Float64Array;
  stepMs: number;
  /** kW (ensemble mean) */
  total: Float64Array;
  residential: Float64Array;
  commercial: Float64Array;
  /** kW, total load: 10th / 50th / 90th percentile across the simulated neighbourhoods at each step (engine values). */
  p10: Float64Array;
  p50: Float64Array;
  p90: Float64Array;
  /** degrees C, aligned with `ts`; null when the results do not include temperature. */
  temperature: Float64Array | null;
  /** Daily view only (derived in the browser, labelled so on screen): the highest hourly mean of each day, kW. */
  dailyPeak?: Float64Array;
}

/** An engine envelope (`mean_kw`, `p10_kw`, `p50_kw`, `p90_kw`), kW. A null in the document becomes NaN. */
export interface Envelope {
  mean: Float64Array;
  p10: Float64Array;
  p50: Float64Array;
  p90: Float64Array;
}

/** One engine scalar's spread across the simulated neighbourhoods (`results.scalars.<name>`). */
export interface Spread {
  mean: number;
  p10: number;
  p50: number;
  p90: number;
  min: number;
  max: number;
  n: number;
}

export type Season = "winter" | "spring" | "summer" | "fall";
export const SEASONS: readonly Season[] = ["winter", "spring", "summer", "fall"];
export type LoadPart = "total" | "residential" | "commercial";

/** The engine's convergence answer. "not_checked" covers a fixed number of runs and an unreported answer. */
export interface ConvergenceInfo {
  state: "converged" | "not_converged" | "not_checked";
  /**
   * Why "not checked" (from `config_snapshot.ensemble.mode` and `convergence`): "fixed" = a fixed number of runs;
   * "no_check_reached" = adaptive, but the run ended before any check was due; "not_reported" = the document does not
   * say. Null when a check was made.
   */
  notCheckedBecause: "fixed" | "no_check_reached" | "not_reported" | null;
  rule: string | null;
}

export interface BuildingTypeLoad {
  /** The composition category name as the engine reports it. */
  name: string;
  source: string | null;
  meanAnnualEnergyKwh: number;
  hourly: Envelope;
}

export interface ResultsData {
  runId: string;
  /** e.g. AMY2018 = actual 2018 weather, not a typical year. Null when the results do not say. */
  weatherYear: string | null;
  /** Null when the API does not report it. */
  calibrationStatus: string | null;
  /** `results.envelopes.hourly` (with the hourly temperature). Always present when there are results. */
  hourly: LoadSeries;
  /** `results.envelopes["15min"]`; null when the run has no 15-minute data. Never derived from the hourly data. */
  quarterHour: LoadSeries | null;
  /** Why the results have no temperature (the server's reason, shown as text); null when they have it. */
  temperatureNote: string | null;
  /** `results.n_runs`: simulated neighbourhoods summarized (feasible runs only). */
  nRuns: number;
  /** Top-level `n_rejected`; null when not reported. */
  nRejected: number | null;
  convergence: ConvergenceInfo;
  /** `results.scalars`; null when the document has none. */
  scalars: {
    peakKw: Spread;
    annualEnergyKwh: Spread;
    loadFactor: Spread;
    annualEnergyResidentialKwh: Spread;
    annualEnergyCommercialKwh: Spread;
  } | null;
  /** `results.load_duration.hourly`: index 0 = highest hour. Null when the document has none. */
  loadDuration: Record<LoadPart, Envelope> | null;
  /** `results.seasonal_daily.profiles`: 24 hourly values per season. Null when the document has none. */
  seasonal: Record<LoadPart, Record<Season, Envelope>> | null;
  /** `results.by_building_type`, in document order; null when the document has none. */
  byType: BuildingTypeLoad[] | null;
}

/** One row of `GET /runs` (RunOut). */
export interface RunSummary {
  runId: string;
  state: RunState;
  /**
   * ISO date-time when the run was requested (`created_at`). The API stores UTC; a stamp the server sends without a
   * zone (SQLite) is given a "Z" by the mapping, so this is always an unambiguous instant.
   */
  createdAt: string;
  /** Same convention as `createdAt`. */
  finishedAt: string | null;
  owner: string | null;
  errorMessage: string | null;
}

export interface RunListPage {
  items: RunSummary[];
  total: number;
  limit: number;
  offset: number;
}

/** One field-level message from a 422 response (`loc` joined with "."). */
export interface FieldError {
  field: string;
  message: string;
}

export class ApiError extends Error {
  /** HTTP status; 0 when the API could not be reached. */
  readonly status: number;
  readonly fieldErrors: FieldError[];
  constructor(status: number, message: string, fieldErrors: FieldError[] = []) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.fieldErrors = fieldErrors;
  }
}

export interface ApiClient {
  /** "mock" for the fixture client, "http" for the real API. */
  readonly kind: "mock" | "http";
  /** Validates the key and learns the session from the server (`GET /me`); rejects with ApiError(401) if wrong. */
  login(apiKey: string): Promise<Session>;
  logout(): Promise<void>;
  /** The stored key's session, asked of the server again; null when there is no key or the server does not answer. */
  getSession(): Promise<Session | null>;
  /** Called when the server rejects the stored key (401); returns an unsubscribe function. */
  onSignedOut(listener: () => void): () => void;
  listBuildingTypes(): Promise<BuildingType[]>;
  /** Empty unless the caller has the `filters.use` permission. */
  listFilterOptions(): Promise<FilterOption[]>;
  /** Names of the predefined compositions every role may run. */
  listPredefinedCompositions(): Promise<string[]>;
  startRun(request: RunRequest): Promise<{ runId: string }>;
  getRun(runId: string): Promise<RunStatus>;
  /**
   * Streams the run's events until the run is terminal (resolves) or `signal` aborts (resolves). Reconnects after
   * a dropped connection, resuming after the last event seen. Rejects with ApiError for 401/403/404/422.
   */
  watchRun(runId: string, onEvent: (e: RunEvent) => void, signal: AbortSignal): Promise<void>;
  cancelRun(runId: string): Promise<void>;
  getResults(runId: string): Promise<ResultsData>;
  /** `GET /runs`: the caller's runs, newest first (an admin sees everyone's). */
  listRuns(page?: { limit?: number; offset?: number; status?: RunState }): Promise<RunListPage>;
  /**
   * `GET /runs/{id}/download`: the run's load profiles as a CSV file (the server's bytes, unchanged). Rejects with
   * ApiError (404 with the server's reason when there is nothing to export at this resolution).
   */
  downloadCsv(runId: string, resolution: CsvResolution): Promise<CsvFile>;
}

/** Load-profile resolutions the CSV download offers (API `resolution` query: "hourly" | "15min"). */
export type CsvResolution = "hourly" | "15min";

/** A downloaded CSV, ready to be saved under `filename`. */
export interface CsvFile {
  blob: Blob;
  filename: string;
}
