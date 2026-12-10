import { useCallback, useState } from "react";
import { Alert, Box, Button, Chip, LinearProgress, List, ListItem, Paper, Typography } from "@mui/material";
import { useQuery } from "@tanstack/react-query";
import { Link as RouterLink } from "react-router-dom";
import { useApiClient } from "../../api/context";
import type { RunState, RunSummary, ScenarioConfig } from "../../api/types";
import { useAuth } from "../../auth/AuthContext";

const PAGE = 20;

const STATE_TEXT: Record<RunState, string> = { queued: "Queued", running: "Running", succeeded: "Finished", failed: "Failed", cancelled: "Cancelled" };

const isObj = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);

/** A short plain description of a stored run config: scenario name, building count and building types. */
export function describeConfig(config: ScenarioConfig | null, label: (id: string) => string): string {
  if (!config) return "No description recorded for this run";
  const sc = isObj(config.scenario) ? config.scenario.name : undefined;
  const name = typeof sc === "string" ? sc : Array.isArray(sc) ? sc.filter((x) => typeof x === "string").join(", ") : "";
  const comp = isObj(config.composition) ? config.composition : null;
  const total = comp && typeof comp.total_buildings === "number" ? comp.total_buildings : null;
  const cats = comp && isObj(comp.categories) ? Object.keys(comp.categories).map(label) : [];
  const detail = total !== null ? `${total} buildings${cats.length ? ` (${cats.join(", ")})` : ""}` : cats.join(", ");
  const text = [name, detail].filter(Boolean).join(": ");
  return text || "No description recorded for this run";
}

/** A server instant (RunSummary stamps always carry a zone; see api/mapping.ts utcStamp) in the browser's own time. */
function when(iso: string): string {
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
}

function RunRow({ run, label }: { run: RunSummary; label: (id: string) => string }) {
  const client = useApiClient();
  const { session } = useAuth();
  // The list (GET /runs) carries no description of the neighbourhood, so each row reads its run's stored config.
  const detail = useQuery({ queryKey: ["run", run.runId], queryFn: () => client.getRun(run.runId), staleTime: 30_000 });
  const description = detail.isPending ? "Loading description…" : detail.isError ? "Description not available" : describeConfig(detail.data.config, label);
  const done = run.state === "succeeded";
  return (
    <ListItem divider sx={{ display: "grid", gap: 0.5, justifyItems: "start", py: 1.5 }}>
      <Typography sx={{ fontWeight: 600, overflowWrap: "anywhere" }}>{description}</Typography>
      <Typography variant="body2">
        {/* created_at is when the run was requested; the list carries no separate start time, so the text says so. */}
        {`Started ${when(run.createdAt)} (the time it was requested; a run can wait in the queue first)`}
        {run.finishedAt ? ` · ended ${when(run.finishedAt)}` : ""}
        {session && run.owner && run.owner !== session.subject ? ` · by ${run.owner}` : ""}
      </Typography>
      <Box sx={{ display: "flex", gap: 1, alignItems: "center", flexWrap: "wrap" }}>
        <Chip size="small" variant="outlined" label={`State: ${STATE_TEXT[run.state]}`} />
        <Button
          component={RouterLink}
          to={done ? `/results/${encodeURIComponent(run.runId)}` : `/runs/${encodeURIComponent(run.runId)}`}
          variant={done ? "contained" : "outlined"}
          size="small"
          sx={{ minHeight: 44 }}
        >
          {done ? "View results" : run.state === "queued" || run.state === "running" ? "View progress" : "View details"}
        </Button>
      </Box>
      {run.errorMessage && <Typography variant="body2" sx={{ overflowWrap: "anywhere" }}>{`The server says: ${run.errorMessage}`}</Typography>}
      <Typography variant="caption" color="text.secondary" sx={{ overflowWrap: "anywhere" }}>Run {run.runId}</Typography>
    </ListItem>
  );
}

export function RunsPage() {
  const client = useApiClient();
  const [offset, setOffset] = useState(0);
  const q = useQuery({ queryKey: ["runs", offset], queryFn: () => client.listRuns({ limit: PAGE, offset }) });
  const types = useQuery({ queryKey: ["building-types"], queryFn: () => client.listBuildingTypes(), staleTime: Infinity });
  const catalogue = types.data;
  const label = useCallback((id: string) => catalogue?.find((t) => t.id === id)?.label ?? id, [catalogue]);
  const page = q.data;

  return (
    <Box>
      <Typography variant="h1" sx={{ fontSize: "1.75rem", mb: 2 }}>My runs</Typography>
      {q.isPending && <LinearProgress aria-label="Loading your runs" />}
      {q.isError && (
        <Alert severity="error" action={<Button color="inherit" onClick={() => void q.refetch()} sx={{ minHeight: 44 }}>Try again</Button>}>
          {`Your runs could not be loaded: ${q.error.message}`}
        </Alert>
      )}
      {page && page.total === 0 && (
        <Paper sx={{ p: 2 }}>
          <Typography sx={{ mb: 1 }}>You have not started any runs yet.</Typography>
          <Button component={RouterLink} to="/composition" variant="contained" sx={{ minHeight: 44 }}>Compose a neighbourhood</Button>
        </Paper>
      )}
      {page && page.items.length > 0 && (
        <Paper>
          <List aria-label="Runs, newest first" disablePadding>
            {page.items.map((r) => (
              <RunRow key={r.runId} run={r} label={label} />
            ))}
          </List>
          <Box sx={{ display: "flex", gap: 1, alignItems: "center", flexWrap: "wrap", p: 1.5 }}>
            <Typography variant="body2" sx={{ mr: "auto" }}>
              {`Runs ${page.offset + 1} to ${page.offset + page.items.length} of ${page.total}`}
            </Typography>
            <Button disabled={page.offset === 0} onClick={() => setOffset(Math.max(0, page.offset - PAGE))} sx={{ minHeight: 44 }}>Previous page</Button>
            <Button disabled={page.offset + page.items.length >= page.total} onClick={() => setOffset(page.offset + PAGE)} sx={{ minHeight: 44 }}>Next page</Button>
          </Box>
        </Paper>
      )}
    </Box>
  );
}
