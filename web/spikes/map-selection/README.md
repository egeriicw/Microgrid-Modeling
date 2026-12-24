# Map-selection spike

Throwaway code, not the product. Findings and recommendation: `docs/research/map-selection-spike.md`.

```bash
cd web/spikes/map-selection
npm ci
npm run dev                                  # open a .geojson or zipped shapefile; ?tolerance=0 draws every building
npm run generate -- /path/outside/the/repo   # synthetic footprints: 1,000 / 20,000 / 160,000 / 500,000
npm run build
npm run measure -- label=/path/file.geojson  # headless Chromium; writes results/ (TOLERANCE=0 to draw every building)
python scripts/fetch_overture.py <release> <out.geojson> <minLon,minLat,maxLon,maxLat>   # real footprints
```

`measure` needs a globally installed Playwright with Chromium, and Linux (it reads process memory from `/proc`).
`fetch_overture.py` needs `pyarrow fsspec aiohttp shapely`. Keep data files outside the repo.
