// @vitest-environment node
// L2-2 (FR-WEB-4): the demo-data (mock) CSV has the SAME layout as the server's
// (api/src/microgrid_api/services/csv_export.py): metadata keys in the same order, the same column names.
// The server file is read here, so a change on either side fails this test.
import { describe, expect, it } from "vitest";
import { generateResultsDocument } from "./fixtures";
import { CSV_GROUPS, CSV_METADATA_KEYS, CSV_STATS, buildCsvFromDocument, filenameFromDisposition, pyFloat, pyStr } from "./csvFormat";

const nodeImport = (name: string) => import(/* @vite-ignore */ `node:${name}`);

async function serverSource(): Promise<string> {
  const { readFileSync } = (await nodeImport("fs")) as { readFileSync(p: string, e: "utf8"): string };
  const { fileURLToPath } = (await nodeImport("url")) as { fileURLToPath(u: string): string };
  return readFileSync(fileURLToPath(new URL("../../../api/src/microgrid_api/services/csv_export.py", import.meta.url).href), "utf8");
}

/** The metadata keys in the order build_plan writes them ("dataset_<product>" for the per-dataset lines). */
function serverKeys(src: string): string[] {
  const start = src.indexOf("meta: list[tuple[str, str]] = [");
  const end = src.indexOf("head = ", start);
  expect(start).toBeGreaterThan(0);
  expect(end).toBeGreaterThan(start);
  const section = src.slice(start, end);
  const found: { at: number; key: string }[] = [];
  for (const m of section.matchAll(/(?<![\w.])\(\s*"([a-z0-9_]+)",/g)) found.push({ at: m.index, key: m[1] });
  for (const m of section.matchAll(/\(\s*f"(dataset_)\{/g)) found.push({ at: m.index, key: "dataset_<product>" });
  // A tuple opened by a call (e.g. res.get("schema_version", ...)) is not a metadata line: hence the look-behind.
  return found.sort((a, b) => a.at - b.at).map((f) => f.key);
}

const tuple = (src: string, name: string) => {
  const m = new RegExp(`^${name} = \\(([^)]*)\\)`, "m").exec(src);
  expect(m, name).not.toBeNull();
  return [...m![1].matchAll(/"([^"]+)"/g)].map((x) => x[1]);
};

/** Parse like the API tests' `_parse`: comment lines, header row, data rows. */
function parse(text: string) {
  const lines = text.split("\r\n");
  expect(lines.at(-1)).toBe("");
  const meta: [string, string][] = [];
  let i = 0;
  while (lines[i].startsWith("#")) {
    const body = lines[i].slice(2);
    const cut = body.indexOf(": ");
    meta.push([body.slice(0, cut), body.slice(cut + 2)]);
    i += 1;
  }
  return { meta, header: lines[i].split(","), rows: lines.slice(i + 1, -1).map((l) => l.split(",")) };
}

const OPTS = {
  runId: "demo-run",
  config: { scenario: { name: "Demo neighbourhood" }, composition: { total_buildings: 10, categories: { sf: { min_fraction: 0.5, max_fraction: 1 } } } },
  dataFiles: { resstockCharacteristicsFile: "DC_upgrade0.xlsx", comstockCharacteristicsFile: "DC_upgrade0_agg.xlsx" },
  generatedAt: new Date(Date.UTC(2026, 11, 10, 9, 30, 5, 120)),
};

describe("mock CSV versus the server's format", () => {
  it("pins the server's metadata keys, in order, in one shared constant", async () => {
    expect(serverKeys(await serverSource())).toEqual([...CSV_METADATA_KEYS]);
  });

  it("uses the server's load groups and statistics", async () => {
    const src = await serverSource();
    expect([...CSV_GROUPS]).toEqual(tuple(src, "GROUPS"));
    expect([...CSV_STATS]).toEqual(tuple(src, "STATS"));
  });

  it("writes the metadata keys in the server's order (hourly and 15-minute)", () => {
    const doc = generateResultsDocument({ points: 96 * 2, seed: 1 });
    for (const resolution of ["hourly", "15min"] as const) {
      const { meta } = parse(buildCsvFromDocument(doc, { ...OPTS, resolution }));
      const keys = meta.map(([k]) => (k.startsWith("dataset_") ? "dataset_<product>" : k));
      // Optional lines (renamed_columns, blank_cells) are absent here; the rest is the pinned list exactly.
      const expected = CSV_METADATA_KEYS.filter((k) => k !== "renamed_columns" && k !== "blank_cells");
      const collapsed = keys.filter((k, i) => k !== "dataset_<product>" || keys[i - 1] !== "dataset_<product>");
      expect(collapsed).toEqual(expected);
      expect(meta.filter(([k]) => k.startsWith("dataset_")).map(([k]) => k)).toEqual(["dataset_comstock", "dataset_resstock"]);
    }
  });

  it("uses the server's column names: per-type columns hourly only, temperature_degc last", () => {
    const doc = generateResultsDocument({ points: 96 * 2, seed: 1 });
    const cols = (groups: string[]) => groups.flatMap((g) => CSV_STATS.map((s) => `${g}_${s}_kw`));
    const hourly = parse(buildCsvFromDocument(doc, { ...OPTS, resolution: "hourly" }));
    expect(hourly.header).toEqual(["timestamp", ...cols([...CSV_GROUPS, "sf", "mf", "office", "retail"]), "temperature_degc"]);
    expect(hourly.rows).toHaveLength(48);
    const quarter = parse(buildCsvFromDocument(doc, { ...OPTS, resolution: "15min" }));
    expect(quarter.header).toEqual(["timestamp", ...cols([...CSV_GROUPS]), "temperature_degc"]);
    expect(quarter.rows).toHaveLength(192);
    expect(quarter.rows[1][0]).toBe("2018-01-01T00:15:00");
    expect(Object.fromEntries(quarter.meta).per_building_type).toMatch(/hourly resolution only/);
  });

  it("copies every number from the document (Python's shortest float text) and fills the header like the server", () => {
    const doc = generateResultsDocument({ points: 96 * 2, seed: 1 });
    const { meta, header, rows } = parse(buildCsvFromDocument(doc, { ...OPTS, resolution: "hourly" }));
    const res = doc.results as { envelopes: { hourly: { total: { p90_kw: number[] } } } };
    const col = header.indexOf("total_p90_kw");
    expect(rows.map((r) => Number(r[col]))).toEqual(res.envelopes.hourly.total.p90_kw);
    expect(rows[2][0]).toBe("2018-01-01T02:00:00");
    const m = Object.fromEntries(meta);
    expect(m.run_id).toBe("demo-run");
    expect(m.scenario_name).toBe("Demo neighbourhood");
    expect(m.resolution).toBe("hourly (60-minute steps)");
    expect(m.seeds).toBe("composition_seed=1; archetype_seed=2; perturbation_seed=3");
    expect(m.weather_year).toBe("2018 actual weather year (AMY2018)");
    expect(m.converged).toBe("true (rule: prd_default)");
    expect(m.composition).toBe("sf: fraction 0.5 to 1");
    expect(m.dataset_resstock).toBe("resstock:2025r1:amy2018:baseline:DC (load basis: not recorded)");
    expect(m.data_file_resstock_characteristics).toBe("DC_upgrade0.xlsx");
    expect(m.generated_at).toBe("2026-12-10T09:30:05+00:00");
    expect(m.caveat).toBe("Methodology demonstration with benchmark checks — not validated for engineering or investment decisions.");
  });

  it("says when 15-minute results are missing, like the server's 404", () => {
    const doc = generateResultsDocument({ points: 96, seed: 1 }) as { results: { time: Record<string, unknown> } };
    doc.results.time["15min"] = null;
    expect(() => buildCsvFromDocument(doc, { ...OPTS, resolution: "15min" })).toThrow("this run has no 15-minute results to download");
  });

  it("cleans names so they cannot break a line or become a spreadsheet formula", () => {
    const doc = generateResultsDocument({ points: 96, seed: 1 });
    const text = buildCsvFromDocument(doc, { ...OPTS, config: { scenario: { name: 'x\r\n,=HYPERLINK("a")‮' } }, resolution: "hourly" });
    expect(text).toContain("# scenario_name: x  ,'=HYPERLINK('a')\r\n");
  });
});

describe("pyStr (Python str() of a config value, as the server's header prints it)", () => {
  // Expected texts are what Python 3 prints for str(value) of the same JSON value.
  it.each([
    ["dc_small_mixed", "dc_small_mixed"],
    [["dc_small_mixed"], "['dc_small_mixed']"],
    [["a", "b"], "['a', 'b']"],
    [["it's"], '["it\'s"]'],
    [[1, 2.5, true, null], "[1, 2.5, True, None]"],
    [[], "[]"],
    [{ a: 1 }, "{'a': 1}"],
  ])("%j -> %s", (v, text) => expect(pyStr(v)).toBe(text));

  it("a scenario name stored as a list prints like the server's", () => {
    const doc = generateResultsDocument({ points: 96, seed: 1 });
    const text = buildCsvFromDocument(doc, { ...OPTS, config: { scenario: { name: ["dc_small_mixed"] } }, resolution: "hourly" });
    expect(text).toContain("# scenario_name: ['dc_small_mixed']\r\n");
  });
});

describe("pyFloat (Python repr of a float)", () => {
  it.each([
    [2, "2.0"],
    [0.1 + 0.2, "0.30000000000000004"],
    [1e-17, "1e-17"],
    [1e-5, "1e-05"],
    [0.0001, "0.0001"],
    [1e16, "1e+16"],
    [123456789012345.6, "123456789012345.6"],
    [1.7976931348623156e300,"1.7976931348623156e+300"],
    [5e-324, "5e-324"],
    [-3.25, "-3.25"],
    [-0, "-0.0"],
  ])("%s -> %s", (v, text) => expect(pyFloat(v)).toBe(text));
  it("writes NaN, infinity and null as an empty cell", () => {
    expect([pyFloat(Number.NaN), pyFloat(Infinity), pyFloat(null)]).toEqual(["", "", ""]);
  });
});

describe("filenameFromDisposition", () => {
  it.each([
    ['attachment; filename="run-abc-hourly.csv"', "run-abc-hourly.csv"],
    ["attachment; filename=run-abc-15min.csv", "run-abc-15min.csv"],
    ["attachment; filename*=UTF-8''run-x.csv", "run-x.csv"],
  ])("%s", (h, name) => expect(filenameFromDisposition(h, "fallback.csv")).toBe(name));
  it("caps a long name at 120 characters and keeps the extension", () => {
    const name = filenameFromDisposition(`attachment; filename="${"a".repeat(300)}.csv"`, "fallback.csv");
    expect(name).toBe(`${"a".repeat(116)}.csv`);
    const emoji = filenameFromDisposition(`attachment; filename*=UTF-8''${"%F0%9F%98%80".repeat(200)}.csv`, "fallback.csv");
    expect(Array.from(emoji)).toHaveLength(120);
    expect(emoji.endsWith(".csv")).toBe(true);
    expect(emoji).not.toMatch(/\p{Cs}/u); // no surrogate pair cut in half
  });
  it.each([null, "", "attachment", 'attachment; filename="../../etc/passwd"', 'attachment; filename=".."'])("falls back for %s", (h) =>
    expect(filenameFromDisposition(h, "fallback.csv")).toBe("fallback.csv"),
  );
});
