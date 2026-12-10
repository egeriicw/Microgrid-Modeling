// The CSV download format (FR-WEB-4). The SERVER writes the real file: api/src/microgrid_api/services/csv_export.py
// (`build_plan`). This file holds (1) the layout constants pinned against that file by csvFormat.test.ts, (2) the
// file-name rule for the download, and (3) a builder used ONLY by the demo-data (mock) client so offline downloads
// look exactly like the server's. The real app never builds CSV in the browser: it saves the server's bytes.
import type { CsvResolution } from "./types";

/**
 * Metadata keys in the order the server writes them (csv_export.py, `build_plan`, the `meta` list).
 * "dataset_<product>" stands for one line per dataset (sorted by product); "renamed_columns" and "blank_cells"
 * appear only when needed. Change this together with the server file; csvFormat.test.ts reads it and compares.
 */
export const CSV_METADATA_KEYS = [
  "run_id",
  "scenario_name",
  "resolution",
  "engine_version",
  "results_schema_version",
  "api_version",
  "seeds",
  "total_buildings",
  "composition",
  "runs_attempted",
  "runs_rejected",
  "runs_accepted",
  "converged",
  "dataset_<product>",
  "data_file_resstock_characteristics",
  "data_file_comstock_characteristics",
  "weather_year",
  "units",
  "time_stamp_convention",
  "time_zone",
  "per_building_type",
  "renamed_columns",
  "temperature",
  "columns",
  "numbers",
  "blank_cells",
  "generated_at",
  "caveat",
] as const;

/** csv_export.py GROUPS and STATS: columns are `<group>_<stat>_kw`. */
export const CSV_GROUPS = ["total", "residential", "commercial"] as const;
export const CSV_STATS = ["mean", "p10", "p50", "p90"] as const;


/** The server's file name (`run-<id>-<resolution>.csv`), used when the response does not name the file. */
export const csvFallbackName = (runId: string, resolution: CsvResolution) => `run-${runId}-${resolution}.csv`;

/** The file name from a Content-Disposition header; `fallback` when absent or not a plain file name. */
export function filenameFromDisposition(header: string | null, fallback: string): string {
  if (!header) return fallback;
  let name: string | null = null;
  const star = /filename\*\s*=\s*(?:UTF-8|utf-8)''([^;]+)/.exec(header);
  if (star) {
    try {
      name = decodeURIComponent(star[1].trim());
    } catch {
      name = null;
    }
  }
  if (name === null) {
    const m = /filename\s*=\s*(?:"([^"]*)"|([^;\s]+))/.exec(header);
    name = m ? (m[1] ?? m[2]) : null;
  }
  // Only a plain name: no folders, no hidden or empty names.
  if (!name || /[/\\]|\p{Cc}/u.test(name) || name.startsWith(".")) return fallback;
  return capName(name);
}

/** Longest file name saved, in characters (code points), extension included. */
export const MAX_FILENAME_CHARS = 120;

function capName(name: string): string {
  const chars = Array.from(name); // code points, so a surrogate pair is never cut in half
  if (chars.length <= MAX_FILENAME_CHARS) return name;
  const ext = /\.[A-Za-z0-9]{1,10}$/.exec(name)?.[0] ?? "";
  return chars.slice(0, MAX_FILENAME_CHARS - ext.length).join("") + ext;
}

// ---- demo-data builder (mock client only) ------------------------------------------------------------------------

const ACCURACY_CAVEAT =
  "Methodology demonstration with benchmark checks — not validated for engineering or investment decisions.";
const AMY2018_LABEL = "2018 actual weather year (AMY2018)";
const NOT_RECORDED = "not recorded";
const NEWLINE = "\r\n";

/** Python's repr of a float (shortest round-trip text); empty for null, NaN and infinity (as the server writes). */
export function pyFloat(v: number | null | undefined): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return "";
  if (Object.is(v, -0)) return "-0.0";
  const [mant, expText] = v.toExponential().split("e");
  const neg = mant.startsWith("-");
  const digits = mant.replace("-", "").replace(".", "");
  const exp = Number(expText);
  let out: string;
  if (exp < -4 || exp >= 16) {
    const e = Math.abs(exp).toString().padStart(2, "0");
    out = `${digits[0]}${digits.length > 1 ? `.${digits.slice(1)}` : ""}e${exp < 0 ? "-" : "+"}${e}`;
  } else if (exp < 0) {
    out = `0.${"0".repeat(-exp - 1)}${digits}`;
  } else if (digits.length <= exp + 1) {
    out = `${digits}${"0".repeat(exp + 1 - digits.length)}.0`;
  } else {
    out = `${digits.slice(0, exp + 1)}.${digits.slice(exp + 1)}`;
  }
  return neg ? `-${out}` : out;
}

/** csv_export.clean_text: one displayable line, no double quotes. */
function cleanText(value: unknown): string {
  return String(value)
    .replace(/[\p{Cc}\p{Zl}\p{Zp}]/gu, " ")
    .replace(/\p{Cf}/gu, "")
    .replace(/\p{Cs}/gu, "�")
    .replace(/"/g, "'");
}
const cleanKey = (value: unknown) => cleanText(value).replace(/[^A-Za-z0-9_.-]/g, "_");
/** csv_export.neutralise: an apostrophe before a formula character that would start a spreadsheet cell. */
const neutralise = (text: string) => text.replace(/(^|[,;\t])(\s*)([=+\-@])/g, "$1$2'$3");

type Obj = Record<string, unknown>;
const isObj = (v: unknown): v is Obj => typeof v === "object" && v !== null && !Array.isArray(v);
const obj = (v: unknown): Obj => (isObj(v) ? v : {});
const txt = (v: unknown) => (v === null || v === undefined ? NOT_RECORDED : pyStr(v));

/** Python's repr of a str: single quotes unless the text holds a ' and no ". */
function pyStrRepr(s: string): string {
  const q = s.includes("'") && !s.includes('"') ? '"' : "'";
  const body = s.replace(/\\/g, "\\\\").replace(/\n/g, "\\n").replace(/\r/g, "\\r").replace(/\t/g, "\\t");
  return q + (q === "'" ? body.replace(/'/g, "\\'") : body) + q;
}
function pyRepr(v: unknown): string {
  if (typeof v === "string") return pyStrRepr(v);
  return pyStr(v);
}

/**
 * Python's str() of a JSON value, which the server's `_txt` writes (e.g. a scenario name stored as a list prints as
 * "['a', 'b']"). One known gap: JSON 1.0 arrives in JavaScript as 1, so Python prints "1.0" where this prints "1".
 */
export function pyStr(v: unknown): string {
  if (v === null || v === undefined) return "None";
  if (typeof v === "boolean") return v ? "True" : "False";
  if (typeof v === "number") return String(v);
  if (Array.isArray(v)) return `[${v.map(pyRepr).join(", ")}]`;
  if (isObj(v)) return `{${Object.entries(v).map(([k, x]) => `${pyStrRepr(k)}: ${pyRepr(x)}`).join(", ")}}`;
  return String(v);
}

function weatherYear(datasets: unknown): string {
  const years = new Set<string>();
  for (const entry of Object.values(obj(datasets))) {
    const id = obj(entry).dataset_id;
    if (typeof id !== "string") continue;
    const parts = id.split(id.includes(":") ? ":" : "/");
    if (parts.length === 5 && parts[2]) years.add(parts[2].toUpperCase());
  }
  if (years.size === 0) return "not recorded in the results document (no dataset ids)";
  if (years.size > 1) return `the dataset ids disagree: ${[...years].sort().join("; ")}`;
  const [year] = years;
  return year === "AMY2018" ? AMY2018_LABEL : `${year} (from the dataset ids)`;
}

function compositionText(config: Obj): [string, string] {
  const comp = obj(config.composition);
  const parts = Object.entries(obj(comp.categories)).map(([name, raw]) => {
    const b = obj(raw);
    const source = b.source !== undefined && b.source !== null ? ` (${String(b.source)})` : "";
    return b.fixed_count !== undefined && b.fixed_count !== null
      ? `${name}${source}: fixed count ${String(b.fixed_count)}`
      : `${name}${source}: fraction ${txt(b.min_fraction)} to ${txt(b.max_fraction)}`;
  });
  return [txt(comp.total_buildings), parts.join("; ") || NOT_RECORDED];
}

function typePrefixes(names: string[]): [string[], string[]] {
  const taken = new Set<string>(CSV_GROUPS);
  const prefixes: string[] = [];
  const renamed: string[] = [];
  for (const name of names) {
    const cleaned = neutralise(cleanText(name));
    let prefix = cleaned;
    if (taken.has(prefix)) {
      prefix = `type_${cleaned}`;
      for (let n = 2; taken.has(prefix); n++) prefix = `type_${cleaned}_${n}`;
      renamed.push(`'${prefix}' = building type '${cleaned}'`);
    }
    taken.add(prefix);
    prefixes.push(prefix);
  }
  return [prefixes, renamed];
}

/** Local wall-clock stamp like Python's naive `datetime.isoformat()` (the document's times carry no zone). */
const isoLocal = (ms: number) => new Date(ms).toISOString().slice(0, 19);

export interface MockCsvOptions {
  runId: string;
  resolution: CsvResolution;
  /** The run's stored config (scenario name, composition); null when the mock has none. */
  config: Obj | null;
  dataFiles: { resstockCharacteristicsFile: string | null; comstockCharacteristicsFile: string | null } | null;
  generatedAt: Date;
}

/**
 * The server's CSV (csv_export.build_plan + iter_csv) built from an engine results document, for the demo-data mode
 * only. Throws an Error with the server's 404 wording when the resolution has nothing to export.
 */
export function buildCsvFromDocument(doc: Obj, opts: MockCsvOptions): string {
  const { resolution } = opts;
  const res = obj(doc.results);
  if (res.n_runs === 0) throw new Error("this run has no feasible runs, so there is no profile to download");
  const axis = obj(res.time)[resolution];
  if (!isObj(axis)) {
    throw new Error(resolution === "15min" ? "this run has no 15-minute results to download" : "this run has no hourly results to download");
  }
  const count = Number(axis.count);
  const stepMin = Number(axis.step_minutes);
  const start = Date.parse(`${String(axis.start)}Z`);
  if (!Number.isInteger(count) || !Number.isInteger(stepMin) || Number.isNaN(start)) throw new Error("results not available");

  const blanks = { nul: 0, nonFinite: 0 };
  const values = (v: unknown): (number | null)[] => {
    if (!Array.isArray(v) || v.length !== count) throw new Error("results not available");
    for (const x of v) {
      if (x === null) blanks.nul += 1;
      else if (typeof x !== "number") throw new Error("results not available");
      else if (!Number.isFinite(x)) blanks.nonFinite += 1;
    }
    return v as (number | null)[];
  };
  const envelope = (block: unknown) => CSV_STATS.map((s) => values(obj(block)[`${s}_kw`]));

  const env = obj(obj(res.envelopes)[resolution]);
  const columns: string[] = [];
  const series: (number | null)[][] = [];
  for (const g of CSV_GROUPS) {
    columns.push(...CSV_STATS.map((s) => `${g}_${s}_kw`));
    series.push(...envelope(env[g]));
  }
  const byType = obj(res.by_building_type);
  let renamed: string[] = [];
  let perType: string;
  if (resolution === "hourly") {
    const [prefixes, r] = typePrefixes(Object.keys(byType));
    renamed = r;
    Object.values(byType).forEach((entry, i) => {
      columns.push(...CSV_STATS.map((s) => `${prefixes[i]}_${s}_kw`));
      series.push(...envelope(obj(entry).hourly));
    });
    perType = Object.keys(byType).length ? "included at hourly resolution" : "none in the results document";
  } else {
    perType = Object.keys(byType).length
      ? "not included: the results document has per-building-type series at hourly resolution only"
      : "none in the results document";
  }

  const units = obj(res.units);
  const temp = res.temperature;
  let tempNote: string;
  if (isObj(temp) && temp.available === true) {
    const tempUnits = cleanText(temp.units || units.temperature || "unknown units");
    const unitPart = tempUnits.replace(/[^A-Za-z0-9]/g, "").toLowerCase();
    columns.push(unitPart ? `temperature_${unitPart}` : "temperature");
    series.push(values(temp[resolution]));
    tempNote = `included (${tempUnits})`;
  } else if (isObj(temp)) {
    tempNote = `not available: ${String(temp.reason || "no reason given")}`;
  } else {
    tempNote = "not in the results document";
  }

  const seeds = obj(doc.seeds);
  const config = opts.config ?? {};
  const [total, composition] = compositionText(config);
  const conv = obj(doc.convergence);
  const scenario = config.scenario;
  const converged = doc.converged;
  const meta: [string, string][] = [
    ["run_id", opts.runId],
    ["scenario_name", isObj(scenario) ? txt(scenario.name) : NOT_RECORDED],
    ["resolution", `${resolution} (${stepMin}-minute steps)`],
    ["engine_version", txt(doc.engine_version)],
    ["results_schema_version", txt(res.schema_version ?? doc.schema_version)],
    ["api_version", "demo data"],
    ["seeds", Object.keys(seeds).length ? Object.entries(seeds).map(([k, v]) => `${k}=${txt(v)}`).join("; ") : NOT_RECORDED],
    ["total_buildings", total],
    ["composition", composition],
    ["runs_attempted", txt(doc.n_attempted)],
    ["runs_rejected", txt(doc.n_rejected)],
    ["runs_accepted", txt(res.n_runs)],
    ["converged", (converged === null || converged === undefined ? NOT_RECORDED : String(converged).toLowerCase()) + (conv.rule ? ` (rule: ${String(conv.rule)})` : "")],
  ];
  const datasets = obj(doc.datasets);
  for (const product of Object.keys(datasets).sort()) {
    const entry = datasets[product];
    if (isObj(entry)) meta.push([`dataset_${cleanKey(product)}`, `${txt(entry.dataset_id)} (load basis: ${txt(entry.load_basis)})`]);
  }
  meta.push(
    ["data_file_resstock_characteristics", txt(opts.dataFiles?.resstockCharacteristicsFile)],
    ["data_file_comstock_characteristics", txt(opts.dataFiles?.comstockCharacteristicsFile)],
    ["weather_year", weatherYear(doc.datasets)],
    ["units", `power in ${txt(units.power ?? "kW")}; each value is the average power over its interval (interval-average); temperature in deg C when present`],
    ["time_stamp_convention", "as in source data (start + i x step; start or end of interval not stated)"],
    ["time_zone", "not stated (time stamps carry no offset)"],
    ["per_building_type", perType],
  );
  if (renamed.length) meta.push(["renamed_columns", renamed.join("; ")]);
  meta.push(
    ["temperature", tempNote],
    ["columns", "<group>_<mean|p10|p50|p90>_kw: ensemble mean and 10th/50th/90th percentiles across runs"],
    ["numbers", "copied from the results document; written at full precision"],
  );
  if (blanks.nul || blanks.nonFinite) {
    meta.push([
      "blank_cells",
      `${blanks.nul} null and ${blanks.nonFinite} non-finite (NaN or infinity) values in the document are written as empty cells`,
    ]);
  }
  meta.push(["generated_at", `${opts.generatedAt.toISOString().slice(0, 19)}+00:00`], ["caveat", ACCURACY_CAVEAT]);

  const quote = (cell: string) => (/[",\r\n]/.test(cell) ? `"${cell.replace(/"/g, '""')}"` : cell);
  const out: string[] = meta.map(([k, v]) => neutralise(`# ${cleanKey(k)}: ${cleanText(v)}`) + NEWLINE);
  out.push(["timestamp", ...columns].map(quote).join(",") + NEWLINE);
  const stepMs = stepMin * 60_000;
  for (let i = 0; i < count; i++) {
    const row = [isoLocal(start + i * stepMs)];
    for (const s of series) row.push(pyFloat(s[i]));
    out.push(row.join(",") + NEWLINE);
  }
  return out.join("");
}
