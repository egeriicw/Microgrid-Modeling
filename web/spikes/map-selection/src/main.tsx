import {
  Alert, Box, Button, CssBaseline, LinearProgress, Stack, Table, TableBody, TableCell, TableHead, TableRow, TextField,
  ToggleButton, Typography,
} from "@mui/material";
import { useEffect, useMemo, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { areaM2 } from "./geo";
import { loadFootprints, type Loaded } from "./load";
import { FootprintMap } from "./map";

const TABLE_ROWS = 200;
const EMPTY: ReadonlySet<number> = new Set();

/** Read by scripts/measure.mjs. */
const probe: {
  map?: FootprintMap;
  data?: Loaded;
  selection: ReadonlySet<number>;
  load?: Record<string, number>;
  select?: { lookupMs: number; paintedMs: number };
  error?: string;
} = { selection: EMPTY };
Object.assign(window, { __spike: probe });

const show = (v: unknown) => (v == null ? "" : typeof v === "object" ? JSON.stringify(v) : String(v));

function App() {
  const host = useRef<HTMLDivElement>(null);
  const view = useRef<FootprintMap>(null);
  const dataRef = useRef<Loaded>(null);
  const [data, setData] = useState<Loaded | null>(null);
  const [selection, setSelection] = useState(EMPTY);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [boxMode, setBoxMode] = useState(false);
  const [baseUrl, setBaseUrl] = useState("");
  const [baseCredit, setBaseCredit] = useState("");

  const select = (next: ReadonlySet<number>, startedAt = performance.now()) => {
    const lookupMs = performance.now() - startedAt;
    probe.selection = next;
    probe.select = undefined;
    setSelection(next);
    void view.current?.highlight(next).then(() => {
      probe.select = { lookupMs, paintedMs: performance.now() - startedAt };
    });
  };

  useEffect(() => {
    const m = new FootprintMap(host.current!, {
      onClick(lng, lat, startedAt) {
        const id = dataRef.current?.index.at(lng, lat);
        if (id === undefined) return;
        const next = new Set(probe.selection);
        if (!next.delete(id)) next.add(id);
        select(next, startedAt);
      },
      onBox(rect, startedAt) {
        const ids = dataRef.current?.index.inRect(rect) ?? [];
        const next = new Set(probe.selection);
        for (const id of ids) next.add(id);
        select(next, startedAt);
      },
    });
    view.current = m;
    probe.map = m;
    return () => m.map.remove();
  }, []);

  async function open(file: File) {
    setBusy(true);
    setError("");
    probe.load = probe.error = undefined;
    const t0 = performance.now();
    try {
      const loaded = await loadFootprints(file);
      dataRef.current = loaded;
      probe.data = loaded;
      probe.selection = EMPTY;
      setSelection(EMPTY);
      setData(loaded);
      const t1 = performance.now();
      await view.current!.show(loaded);
      probe.load = { ...loaded.timing, draw: performance.now() - t1, total: performance.now() - t0 };
    } catch (e) {
      probe.error = String(e);
      setError(String(e));
    } finally {
      setBusy(false);
    }
  }

  const { rows, columns, area } = useMemo(() => {
    const ids = [...selection];
    const rows = ids.slice(0, TABLE_ROWS).map((i) => ({ id: i, props: data!.features[i].properties ?? {} }));
    return {
      rows,
      columns: [...new Set(rows.flatMap((r) => Object.keys(r.props)))],
      area: ids.reduce((sum, i) => sum + areaM2(data!.features[i]), 0),
    };
  }, [selection, data]);

  function download() {
    const buildings = [...selection].map((i) => {
      const f = data!.features[i];
      return { feature_index: i, footprint_area_m2: areaM2(f), attributes: f.properties, geometry: f.geometry };
    });
    const url = URL.createObjectURL(
      new Blob([JSON.stringify({ source_file: data!.name, count: buildings.length, buildings })], { type: "application/json" }),
    );
    const a = document.createElement("a");
    a.href = url;
    a.download = "selection.json";
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 10_000);
  }

  return (
    <Box sx={{ display: "flex", height: "100%" }}>
      <CssBaseline />
      <Box ref={host} data-testid="map" sx={{ flex: 1, minWidth: 0 }} />
      <Stack spacing={1} sx={{ width: 420, p: 2, overflow: "auto", borderLeft: 1, borderColor: "divider" }}>
        <Button component="label" variant="contained" disabled={busy}>
          Open footprints (GeoJSON or zipped shapefile)
          <input
            hidden
            type="file"
            accept=".geojson,.json,.zip"
            onChange={(e) => {
              const file = e.target.files?.[0];
              e.target.value = "";
              if (file) void open(file);
            }}
          />
        </Button>
        {busy && <LinearProgress aria-label="Loading footprints" />}
        {error && <Alert severity="error">{error}</Alert>}
        {data && (
          <Typography variant="body2">
            {data.name}: {data.features.length.toLocaleString()} footprints
            {data.skipped > 0 && ` (${data.skipped.toLocaleString()} features without a polygon left out)`}
          </Typography>
        )}
        <Stack direction="row" spacing={1}>
          <ToggleButton
            size="small"
            value="box"
            selected={boxMode}
            onChange={() => {
              view.current!.boxMode = !boxMode;
              setBoxMode(!boxMode);
            }}
          >
            Draw box (or shift-drag)
          </ToggleButton>
          <Button onClick={() => select(EMPTY)} disabled={!selection.size}>Clear</Button>
          <Button onClick={download} disabled={!selection.size}>Download JSON</Button>
        </Stack>
        <Typography data-testid="summary">
          {selection.size.toLocaleString()} selected, {Math.round(area).toLocaleString()} m² footprint area
        </Typography>
        {selection.size > TABLE_ROWS && (
          <Typography variant="caption">Table shows the first {TABLE_ROWS}; the download has all of them.</Typography>
        )}
        <Box sx={{ overflow: "auto", flex: 1, minHeight: 200 }}>
          <Table size="small" stickyHeader>
            <TableHead>
              <TableRow>{columns.map((c) => <TableCell key={c}>{c}</TableCell>)}</TableRow>
            </TableHead>
            <TableBody>
              {rows.map((r) => (
                <TableRow key={r.id}>{columns.map((c) => <TableCell key={c}>{show(r.props[c])}</TableCell>)}</TableRow>
              ))}
            </TableBody>
          </Table>
        </Box>
        <TextField size="small" label="Base map tile URL (optional, {z}/{x}/{y})" value={baseUrl} onChange={(e) => setBaseUrl(e.target.value)} />
        <TextField size="small" label="Base map credit" value={baseCredit} onChange={(e) => setBaseCredit(e.target.value)} />
        <Button onClick={() => view.current!.setBaseMap(baseUrl, baseCredit)}>Apply base map</Button>
      </Stack>
    </Box>
  );
}

createRoot(document.getElementById("root")!).render(<App />);
