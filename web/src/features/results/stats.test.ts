import { describe, expect, it } from "vitest";
import { dailySummary } from "./stats";

describe("dailySummary (the only browser arithmetic on engine values; labelled on screen)", () => {
  it("gives the average, highest value and average temperature per wall-clock day", () => {
    const day = 86_400_000;
    const ts = Float64Array.from([0, day / 2, day, day + 3_600_000]);
    const rows = dailySummary(ts, Float64Array.from([2, 4, 10, 20]), Float64Array.from([0, 10, 20, 30]));
    expect(rows).toEqual([
      { dayMs: 0, date: "1970-01-01", meanKw: 3, peakKw: 4, meanTempC: 5 },
      { dayMs: day, date: "1970-01-02", meanKw: 15, peakKw: 20, meanTempC: 25 },
    ]);
  });
  it("leaves temperature as NaN when there is none", () => {
    expect(Number.isNaN(dailySummary([0], [1], null)[0].meanTempC)).toBe(true);
  });
});
