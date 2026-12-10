// FR-WEB-4: download the run's load profiles as CSV. The server writes the file (GET /runs/{id}/download); this
// section only fetches it with the signed-in key and hands it to the browser's save. Nothing is computed here.
import { useCallback, useId, useRef, useState } from "react";
import { Alert, Box, Button, LinearProgress, Paper, Typography } from "@mui/material";
import { useApiClient } from "../../api/context";
import type { CsvResolution } from "../../api/types";
import { saveBlob } from "./saveFile";

type State = { kind: "idle" } | { kind: "busy" } | { kind: "done"; filename: string } | { kind: "error"; message: string };

const NAME: Record<CsvResolution, string> = { hourly: "hourly", "15min": "15-minute" };
const LABEL: Record<CsvResolution, string> = { hourly: "Hourly (CSV)", "15min": "15-minute (CSV)" };

/** The server's short reason as a sentence: capital first letter, full stop at the end. */
export function plainReason(message: string): string {
  const t = message.trim();
  if (!t) return "Something went wrong.";
  const s = t[0].toUpperCase() + t.slice(1);
  return /[.!?]$/.test(s) ? s : `${s}.`;
}

export function DownloadSection({ runId, hasQuarterHour }: { runId: string; hasQuarterHour: boolean }) {
  const client = useApiClient();
  const headingId = useId();
  const noQuarterId = useId();
  const [state, setState] = useState<Record<CsvResolution, State>>({ hourly: { kind: "idle" }, "15min": { kind: "idle" } });
  const [last, setLast] = useState<CsvResolution | null>(null);
  // Set synchronously, so a double click cannot start two downloads before React re-renders.
  const inFlight = useRef(new Set<CsvResolution>());
  const buttons = useRef<Partial<Record<CsvResolution, HTMLButtonElement | null>>>({});

  const download = useCallback(
    async (resolution: CsvResolution) => {
      if (inFlight.current.has(resolution)) return;
      inFlight.current.add(resolution);
      setLast(resolution);
      setState((s) => ({ ...s, [resolution]: { kind: "busy" } }));
      try {
        const file = await client.downloadCsv(runId, resolution);
        saveBlob(file.blob, file.filename);
        setState((s) => ({ ...s, [resolution]: { kind: "done", filename: file.filename } }));
      } catch (e) {
        const message = e instanceof Error ? e.message : String(e);
        setState((s) => ({ ...s, [resolution]: { kind: "error", message } }));
      } finally {
        inFlight.current.delete(resolution);
      }
    },
    [client, runId],
  );

  const current = last ? state[last] : null;
  const status =
    last && current?.kind === "busy"
      ? `Preparing the ${NAME[last]} file…`
      : current?.kind === "done"
        ? `Saved ${current.filename}. Look for it in your browser's downloads.`
        : "";
  const resolutions: CsvResolution[] = ["hourly", "15min"];

  return (
    <Paper component="section" aria-labelledby={headingId} sx={{ p: 2, mb: 3 }}>
      <Typography id={headingId} variant="h2" sx={{ fontSize: "1.3rem", mb: 1 }}>Download the numbers</Typography>
      <Box sx={{ display: "flex", gap: 1, flexWrap: "wrap" }}>
        {resolutions.map((r) => {
          const busy = state[r].kind === "busy";
          const unavailable = r === "15min" && !hasQuarterHour;
          return (
            <Button
              key={r}
              ref={(el: HTMLButtonElement | null) => void (buttons.current[r] = el)}
              variant="contained"
              onClick={() => void download(r)}
              // Busy: aria-disabled (not disabled), so keyboard focus stays on the button; clicks are ignored.
              disabled={unavailable}
              aria-disabled={busy || undefined}
              aria-describedby={unavailable ? noQuarterId : undefined}
              sx={{
                minHeight: 44,
                "&.Mui-focusVisible": { outline: "3px solid", outlineColor: "text.primary", outlineOffset: 2 },
                "&[aria-disabled='true']": { cursor: "progress", opacity: 0.75 },
              }}
            >
              {busy ? "Preparing file…" : LABEL[r]}
            </Button>
          );
        })}
      </Box>
      {!hasQuarterHour && (
        <Typography id={noQuarterId} variant="body2" sx={{ mt: 1 }}>
          This run has no 15-minute results, so there is no 15-minute file. The hourly file is available.
        </Typography>
      )}
      {resolutions.some((r) => state[r].kind === "busy") && <LinearProgress aria-label="Preparing file" sx={{ mt: 1.5 }} />}
      <Typography role="status" aria-live="polite" variant="body2" sx={{ mt: 1, minHeight: "1.5em" }}>
        {status}
      </Typography>
      {resolutions.map((r) => {
        const s = state[r];
        if (s.kind !== "error") return null;
        return (
          <Alert
            key={r}
            severity="error"
            sx={{ mt: 1 }}
            action={
              <Button
                color="inherit"
                onClick={() => {
                  // This alert disappears on retry; keep keyboard focus in the section, on this file's button.
                  buttons.current[r]?.focus();
                  void download(r);
                }}
                sx={{ minHeight: 44 }}
              >
                Try again
              </Button>
            }
          >
            {`The ${NAME[r]} file could not be downloaded: ${plainReason(s.message)}`}
          </Alert>
        );
      })}
      <Typography variant="body2" sx={{ mt: 1.5 }}>
        Each file starts with lines beginning with # that describe the run (seeds, building mix, data used, weather year,
        accuracy note). Spreadsheet programs show them as the first rows.
      </Typography>
      <Typography variant="body2" sx={{ mt: 1 }}>
        Then one row per time step: the time stamp, then the mean, P10, P50 and P90 in kW for total, residential and
        commercial load (P10 to P90 is the range across the simulated neighbourhoods), and the outdoor temperature when the
        run has it. The hourly file also has them for each building type.
      </Typography>
    </Paper>
  );
}
