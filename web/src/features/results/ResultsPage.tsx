import { useCallback, useId, useMemo } from "react";
import { Alert, Box, Chip, LinearProgress, Paper, Typography, useMediaQuery } from "@mui/material";
import { AccuracyCaveat } from "./caveat";
import { useQuery } from "@tanstack/react-query";
import { useParams } from "react-router-dom";
import { useApiClient } from "../../api/context";
import { EChart } from "../../charts/EChart";
import { DataUsedPanel } from "../run/DataUsedPanel";
import { buildByTypeEnergyOption, buildByTypeHourlyOption, buildLoadDurationOption, buildSeasonalOption, buildSplitOption } from "./chartOptions";
import { ChartCard } from "./ChartCard";
import { DownloadSection } from "./DownloadSection";
import { ResultsSummary } from "./ResultsSummary";
import { byTypeTable, loadDurationTable, seasonalTable, splitTable } from "./tables";
import { TimeSeriesChart } from "./TimeSeriesChart";

export { ACCURACY_CAVEAT } from "./caveat";

export const NOT_CALIBRATED = "Not checked against measured data (no site data was uploaded).";

/** Plain calibration line: not reported or "not calibrated" both mean no measured data was used. */
export function calibrationText(status: string | null): string {
  return status === null || /^not calibrated/i.test(status) ? NOT_CALIBRATED : status;
}

/** AMY<year> = actual weather of that year (not a typical year); anything else is described neutrally. */
export function weatherYearNote(weatherYear: string): string {
  const m = /^AMY(\d{4})$/.exec(weatherYear);
  return m
    ? `${weatherYear} is actual ${m[1]} weather, not a typical year.`
    : `Weather basis: ${weatherYear}. Check whether this is an actual year or a typical year before comparing.`;
}

/** A chart whose engine field is absent from the results document: said plainly, never replaced by a browser estimate. */
function Unavailable({ title, field }: { title: string; field: string }) {
  const id = useId();
  return (
    <Paper component="section" aria-labelledby={id} sx={{ p: 2, mb: 3 }}>
      <Typography id={id} variant="h2" sx={{ fontSize: "1.3rem" }}>{title}</Typography>
      <Typography sx={{ mt: 1 }}>Not available for this run: the results do not include {field}.</Typography>
    </Paper>
  );
}

export function ResultsPage() {
  const { runId = "" } = useParams();
  const client = useApiClient();
  const q = useQuery({ queryKey: ["results", runId], queryFn: () => client.getResults(runId), staleTime: Infinity });
  // Run detail, for the "data used" panel only. If it cannot be read the panel is simply absent (the results stand).
  const run = useQuery({ queryKey: ["run", runId], queryFn: () => client.getRun(runId), enabled: q.isSuccess });
  // Plain names for building types; the engine's category name is shown when the catalogue does not know it.
  const types = useQuery({ queryKey: ["building-types"], queryFn: () => client.listBuildingTypes(), enabled: q.isSuccess, staleTime: Infinity });
  const compact = useMediaQuery("(max-width:600px)");
  const data = q.data;
  // Shown wherever the weather year appears; the API does not report it yet for real runs.
  const wy = data ? (data.weatherYear ?? "not reported") : "";
  const catalogue = types.data;
  const label = useCallback((name: string) => catalogue?.find((t) => t.id === name)?.label ?? name, [catalogue]);

  const ldc = useMemo(() => (data?.loadDuration ? buildLoadDurationOption(data.loadDuration, compact) : null), [data, compact]);
  const seasonal = useMemo(() => (data?.seasonal ? buildSeasonalOption(data.seasonal, compact) : null), [data, compact]);
  const split = useMemo(() => (data?.scalars ? buildSplitOption(data.scalars) : null), [data]);
  const byTypeEnergy = useMemo(() => (data?.byType?.length ? buildByTypeEnergyOption(data.byType, label, compact) : null), [data, label, compact]);
  const byTypeHourly = useMemo(() => (data?.byType?.length ? buildByTypeHourlyOption(data.byType, data.hourly.ts, label, compact) : null), [data, label, compact]);

  return (
    <Box>
      <Typography variant="h1" sx={{ fontSize: "1.75rem", mb: 1 }}>Results for run {runId}</Typography>
      {q.isPending && <LinearProgress aria-label="Loading results" />}
      {q.isError && <Alert severity="error">{q.error.message}</Alert>}
      {data && (
        <>
          <AccuracyCaveat />
          {/* Each fact on its own line (U8); the weather year is never claimed when the API did not report it. */}
          <Box sx={{ display: "grid", gap: 0.75, justifyItems: "start", mb: 2 }}>
            <Chip color="primary" label={`Weather year: ${wy}`} />
            <Typography variant="body2">
              {data.weatherYear ? weatherYearNote(data.weatherYear) : "The results do not say which weather year was used."}
            </Typography>
            <Typography variant="body2">Calibration status: {calibrationText(data.calibrationStatus)}</Typography>
          </Box>

          <ResultsSummary data={data} />

          <TimeSeriesChart results={data} weatherYear={wy} temperatureNote={data.temperatureNote} />

          <DownloadSection runId={runId} hasQuarterHour={data.quarterHour !== null} />

          {ldc && data.loadDuration ? (
            <ChartCard
              title="Load-duration curve"
              subtitle={`Every hour of the year sorted from highest to lowest load (mean across simulated neighbourhoods, with the P10 to P90 range for the total). Weather year ${wy}`}
              table={() => loadDurationTable(data.loadDuration!, wy)}
            >
              <EChart option={ldc} ariaLabel={`Load-duration curve for total, residential and commercial load, weather year ${wy}`} />
            </ChartCard>
          ) : (
            <Unavailable title="Load-duration curve" field="a load-duration curve" />
          )}

          {seasonal && data.seasonal ? (
            <ChartCard
              title="Seasonal daily profile"
              subtitle={`Average load at each hour of the day in each season (mean across simulated neighbourhoods). Weather year ${wy}`}
              table={() => seasonalTable(data.seasonal!, wy)}
            >
              <EChart option={seasonal} ariaLabel={`Average daily profile of total load by season, weather year ${wy}`} />
            </ChartCard>
          ) : (
            <Unavailable title="Seasonal daily profile" field="seasonal daily profiles" />
          )}

          {split && data.scalars ? (
            <ChartCard
              title="Residential and commercial split"
              subtitle={`Middle value (P50) of each sector's annual energy across the simulated neighbourhoods; the data table gives the range. Weather year ${wy}`}
              table={() => splitTable(data.scalars!, wy)}
            >
              <EChart option={split} height={300} ariaLabel={`Annual energy in MWh, residential versus commercial, weather year ${wy}`} />
            </ChartCard>
          ) : (
            <Unavailable title="Residential and commercial split" field="annual energy by sector" />
          )}

          {byTypeEnergy && byTypeHourly && data.byType ? (
            <ChartCard
              title="Which building types drive the load"
              subtitle={`Average across simulated neighbourhoods. Top: energy over the year, largest first. Bottom: hourly load, stacked so the top edge is the total; move the slider to see other weeks. Weather year ${wy}`}
              table={() => byTypeTable(data.byType!, label, wy)}
            >
              <EChart option={byTypeEnergy} height={Math.max(160, 64 + 40 * data.byType.length)} ariaLabel={`Annual energy in MWh by building type, weather year ${wy}`} />
              <EChart option={byTypeHourly} height={380} ariaLabel={`Hourly load in kW by building type, stacked, weather year ${wy}`} />
            </ChartCard>
          ) : (
            <Unavailable title="Which building types drive the load" field="loads by building type" />
          )}

          {run.data?.dataFiles && <DataUsedPanel files={run.data.dataFiles} />}
        </>
      )}
    </Box>
  );
}
