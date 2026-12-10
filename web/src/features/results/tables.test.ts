import { describe, expect, it } from "vitest";
import { generateResultsDocument } from "../../api/fixtures";
import { resultsFromApi } from "../../api/mapping";
import { byTypeTable, dailyTable, loadDurationTable, seasonalTable, splitTable } from "./tables";

const r = resultsFromApi("x", generateResultsDocument({ points: 96 * 10, seed: 3 }));

describe("data-table alternatives to the charts", () => {
  it("daily table has one row per day with kW and temperature columns, labelled as worked out from hourly results", () => {
    const t = dailyTable(r.hourly, "AMY2018");
    expect(t.columns).toEqual([
      "Date (local time)",
      "Daily average of the hourly mean load (kW)",
      "Highest hourly mean load of the day (kW)",
      "Daily average temperature (°C)",
    ]);
    expect(t.rows).toHaveLength(10);
    expect(t.rows[0][0]).toBe("2018-01-01");
    expect(t.caption).toMatch(/worked out from the hourly results/);
  });
  it("daily table drops the temperature column when the results have no temperature", () => {
    const t = dailyTable({ ...r.hourly, temperature: null }, "AMY2018");
    expect(t.columns).toHaveLength(3);
    expect(t.rows[0]).toHaveLength(3);
    expect(t.caption).not.toMatch(/temperature/i);
  });
  it("load-duration table has 11 rows from the highest hour down", () => {
    const t = loadDurationTable(r.loadDuration!, "AMY2018");
    expect(t.rows).toHaveLength(11);
    expect(t.columns[0]).toMatch(/hours at or above/i);
    expect(Number(t.rows[0][1])).toBeGreaterThanOrEqual(Number(t.rows[10][1]));
    expect(t.rows[10][0]).toBe("100.0");
  });
  it("seasonal table has 24 hourly rows and four season columns; a season with no data says so", () => {
    const t = seasonalTable(r.seasonal!, "AMY2018");
    expect(t.rows).toHaveLength(24);
    expect(t.columns).toHaveLength(5);
    expect(t.rows[1][0]).toBe("01:00");
    expect(t.rows[1][3]).toBe("no data"); // 10 January days: no summer
  });
  it("every table carries a caption naming the weather year given, not a fixed one", () => {
    for (const t of [dailyTable(r.hourly, "TMY3"), loadDurationTable(r.loadDuration!, "TMY3"), seasonalTable(r.seasonal!, "TMY3"), splitTable(r.scalars!, "TMY3"), byTypeTable(r.byType!, (n) => n, "TMY3")]) {
      expect(t.caption).toMatch(/TMY3/);
      expect(t.caption).not.toMatch(/AMY2018/);
    }
  });
});
