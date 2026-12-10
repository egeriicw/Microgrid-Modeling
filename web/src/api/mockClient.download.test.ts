// L2-2: the demo-data client's CSV download follows the server's rules (404 until results exist, 401 signed out)
// and its file has the server's layout (see csvFormat.test.ts for the layout check against the API code).
import { describe, expect, it } from "vitest";
import { DEMO_RUN_ID, createMockClient } from "./mockClient";

describe("mock downloadCsv", () => {
  it("returns the demo run's hourly and 15-minute files under the server's names", async () => {
    const c = createMockClient({ pointsPerYear: 96 * 2 });
    await c.login("client");
    const hourly = await c.downloadCsv(DEMO_RUN_ID, "hourly");
    expect(hourly.filename).toBe("run-demo-run-hourly.csv");
    expect(hourly.blob.type).toBe("text/csv;charset=utf-8");
    const text = await hourly.blob.text();
    expect(text.startsWith("# run_id: demo-run\r\n")).toBe(true);
    expect(text).toContain("\r\ntimestamp,total_mean_kw,");
    const quarter = await c.downloadCsv(DEMO_RUN_ID, "15min");
    expect(quarter.filename).toBe("run-demo-run-15min.csv");
    expect((await quarter.blob.text()).split("\r\n").filter((l) => /^\d{4}-/.test(l))).toHaveLength(192);
  });

  it("refuses like the server: 404 before the run has results, 401 when signed out", async () => {
    const c = createMockClient({ pointsPerYear: 96 * 2, tickMs: 1, runsPerTick: 50 });
    await expect(c.downloadCsv(DEMO_RUN_ID, "hourly")).rejects.toMatchObject({ status: 401 });
    await c.login("client");
    const { runId } = await c.startRun({ kind: "predefined", compositionId: "dc_small_mixed" });
    await expect(c.downloadCsv(runId, "hourly")).rejects.toMatchObject({ status: 404, message: "results not available" });
    await c.watchRun(runId, () => undefined, new AbortController().signal);
    const text = await (await c.downloadCsv(runId, "hourly")).blob.text();
    expect(text).toContain(`# run_id: ${runId}\r\n# scenario_name: ['dc_small_mixed']\r\n`); // str() of a list, as the server prints it
    await expect(c.downloadCsv("nope", "hourly")).rejects.toMatchObject({ status: 404, message: "run not found" });
  });
});
