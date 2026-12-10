import { useId } from "react";
import { Box, Paper, Typography } from "@mui/material";
import type { ConvergenceInfo, ResultsData, Spread } from "../../api/types";

// Headline figures, straight from `results.scalars` (the engine's spread across simulated neighbourhoods). The only
// arithmetic is unit conversion for display: kWh / 1000 = MWh, and a load factor fraction x 100 = percent.

export const fmt = (v: number, digits = 1) => v.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits });
/** From this many neighbourhoods on, "about 8 in 10 fall in the P10-P90 range" is a fair plain-language gloss. */
export const GLOSS_MIN_N = 20;

/** What the range is, worded by what the fields are (P10 and P90 across N neighbourhoods); null when N = 1. */
export function rangeWords(n: number): string | null {
  if (n <= 1) return null;
  return `10th to 90th percentile across ${n} simulated neighbourhoods${n >= GLOSS_MIN_N ? " (about 8 in 10 of them fall in this range)" : ""}.`;
}

function Metric({ title, explain, spread, scale, unit }: { title: string; explain: string; spread: Spread; scale: number; unit: string }) {
  const id = useId();
  const show = (v: number) => `${fmt(v * scale)}${unit === "%" ? "%" : ` ${unit}`}`;
  const lowHigh = unit === "%" ? `${show(spread.p10)} to ${show(spread.p90)}` : `${fmt(spread.p10 * scale)} to ${fmt(spread.p90 * scale)} ${unit}`;
  const words = rangeWords(spread.n);
  return (
    <Box role="group" aria-labelledby={id} sx={{ border: 1, borderColor: "divider", borderRadius: 1, p: 1.5 }}>
      <Typography id={id} variant="h3" sx={{ fontSize: "1rem", fontWeight: 600 }}>{title}</Typography>
      <Typography sx={{ fontSize: "1.6rem", fontWeight: 700 }}>{show(spread.p50)}</Typography>
      {words ? (
        <>
          <Typography variant="body2">Middle value (median): half of the simulated neighbourhoods are higher, half lower.</Typography>
          <Typography variant="body2" sx={{ mt: 0.5 }}>
            Range: {lowHigh}, the {words}
          </Typography>
        </>
      ) : (
        <Typography variant="body2">Only one neighbourhood was simulated, so there is no range.</Typography>
      )}
      <Typography variant="body2" color="text.secondary" sx={{ mt: 0.5 }}>{explain}</Typography>
    </Box>
  );
}

export function convergenceText(c: ConvergenceInfo): string {
  if (c.state === "converged") return "Convergence: converged. The engine's check found that adding more simulated neighbourhoods had stopped changing the results.";
  if (c.state === "not_converged") {
    return "Convergence: not converged. The engine stopped at its maximum number of simulated neighbourhoods before its check passed, so treat the ranges with extra caution.";
  }
  if (c.notCheckedBecause === "fixed") {
    return "Convergence: not checked. A fixed number of neighbourhoods was simulated, so the engine did not test whether more would change the results.";
  }
  if (c.notCheckedBecause === "no_check_reached") {
    return "Convergence: not checked. Convergence checking was on, but the run ended before a check was due, so it is not known whether more neighbourhoods would change the results.";
  }
  return "Convergence: not checked. The results do not report a convergence check.";
}

export function ResultsSummary({ data }: { data: ResultsData }) {
  const id = useId();
  const s = data.scalars;
  return (
    <Paper component="section" aria-labelledby={id} sx={{ p: 2, mb: 3 }}>
      <Typography id={id} variant="h2" sx={{ fontSize: "1.3rem", mb: 1 }}>Summary</Typography>
      {s ? (
        <Box sx={{ display: "grid", gap: 1.5, gridTemplateColumns: { xs: "1fr", md: "repeat(3, 1fr)" } }}>
          <Metric title="Peak demand (highest hour)" explain="Highest hourly average. Demand over shorter moments (15 minutes) can be higher; see the 15-minute view." spread={s.peakKw} scale={1} unit="kW" />
          <Metric title="Annual energy" explain="Electricity used over the whole year." spread={s.annualEnergyKwh} scale={1 / 1000} unit="MWh" />
          <Metric title="Load factor" explain="Average demand as a share of the peak demand: higher means a flatter load." spread={s.loadFactor} scale={100} unit="%" />
        </Box>
      ) : (
        <Typography>Peak demand, annual energy and load factor: not available for this run (the results document has no summary figures).</Typography>
      )}
      <Box sx={{ mt: 1.5, display: "grid", gap: 0.5 }}>
        <Typography variant="body2">
          {`Simulated neighbourhoods used: ${data.nRuns}`}
          {data.nRejected ? ` (${data.nRejected} more were tried and rejected by the engine as infeasible)` : ""}
        </Typography>
        <Typography variant="body2">{convergenceText(data.convergence)}</Typography>
      </Box>
    </Paper>
  );
}
