// The ONLY arithmetic the results screen does on engine numbers: grouping the engine's hourly values by day for the
// readable "Daily" view and the daily data table. Every place that shows these values labels them as daily averages
// or highest hours worked out from the engine's hourly results. Everything else on screen is an engine field.

export interface DailyRow {
  /** Midnight of the day (wall-clock ms, like the series it came from). */
  dayMs: number;
  date: string;
  meanKw: number;
  peakKw: number;
  /** NaN when there is no temperature; never shown then. */
  meanTempC: number;
}

/** Per day: average and highest of `kw`, and average temperature. Days are wall-clock days (the data's local time). */
export function dailySummary(ts: ArrayLike<number>, kw: ArrayLike<number>, tempC: ArrayLike<number> | null): DailyRow[] {
  const rows: DailyRow[] = [];
  let day = Number.NaN;
  let n = 0;
  let sum = 0;
  let peak = -Infinity;
  let tsum = 0;
  const flush = () => {
    if (n > 0) rows.push({ dayMs: day * 86_400_000, date: new Date(day * 86_400_000).toISOString().slice(0, 10), meanKw: sum / n, peakKw: peak, meanTempC: tsum / n });
  };
  for (let i = 0; i < ts.length; i++) {
    const d = Math.floor(ts[i] / 86_400_000);
    if (d !== day) {
      flush();
      day = d;
      n = 0;
      sum = 0;
      peak = -Infinity;
      tsum = 0;
    }
    n += 1;
    sum += kw[i];
    tsum += tempC ? tempC[i] : Number.NaN;
    if (kw[i] > peak) peak = kw[i];
  }
  flush();
  return rows;
}
