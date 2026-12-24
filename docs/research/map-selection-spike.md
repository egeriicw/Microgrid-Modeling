# Map-selection trial: can the web app show a city's buildings and let a user pick them?

Status: complete, 2026-12-24. Code: `web/spikes/map-selection/` (throwaway). How to run it: the README there.

## 1. Answer

**Works, with limits.** The existing web stack plus MapLibre GL JS showed 500,000 building footprints. In every case a
click or a box selection showed on screen in under 0.4 seconds, and the page handed back the selected buildings with all
their attributes. Loading is the slow part: 7 to 16 seconds for 352,355 real footprints, during which the page freezes.

**Recommendation for stage 2**

- **Library: MapLibre GL JS** (free, open source, no key). The GeoJSON support built into it was fast enough, so deck.gl
  was not tried.
- **Do the selecting ourselves, not with the map library.** The map leaves out buildings too small to see when zoomed out.
  Asked what was inside a box drawn over the real city, it returned 6,832 buildings; the correct answer was 35,335.
  The trial therefore selects from the loaded file, using a small spatial index (`flatbush`), and the map only draws.
- **Data path:** read the file in a background thread (a web worker), keep attributes on the page, and give the map only
  shapes and a row number. Up to a few hundred thousand buildings this needs no server-side map tiles.

## 2. Results

Production build, headless Chromium 159, cloud machine with 4 cores (Xeon 2.1 GHz), 1400 x 900 window. There is **no graphics
card**: drawing runs on the processor, which is slower than a normal laptop. Each load is a single run; box times are the
median of 3 and click times the median of 5. Loads of the same file varied by up to about 50% between runs, so read the
times as approximate.

"Real" is Overture Maps buildings for a rectangle around Washington, DC, which includes parts of Maryland and Virginia.

### Library default: tiny buildings are left out when zoomed out

| Footprints | File MB | Load to full draw, s | Box of ~10%: buildings, ms | Click, ms | Page heap MB | Page process MB, after load / peak | City pan, ms | City zoom, ms | Street pan, ms |
|---|---|---|---|---|---|---|---|---|---|
| 1,000 synthetic | 0.3 | 0.4 | 100 in 47 | 40 | 8 | 181 / 198 | 17 / 33 | 17 / 33 | 17 / 33 |
| 20,000 synthetic | 5.7 | 0.6 | 2,025 in 64 | 42 | 16 | 292 / 347 | 17 / 33 | 17 / 33 | 17 / 33 |
| 160,000 synthetic | 45.7 | 2.7 | 16,085 in 94 | 47 | 76 | 643 / 961 | 17 / 33 | 33 / 50 | 17 / 33 |
| 352,355 real, GeoJSON | 148.1 | 7.3 | 35,335 in 175 | 61 | 222 | 1,259 / 1,750 | 33 / 33 | 33 / 67 | 17 / 33 |
| 352,355 real, zipped shapefile | 44.3 | 16.1 | 35,335 in 193 | 65 | 263 | 1,550 / 2,177 | 33 / 33 | 33 / 67 | 17 / 33 |
| 500,000 synthetic | 143.1 | 9.0 | 50,103 in 201 | 72 | 223 | 1,635 / 2,142 | 33 / 50 | 50 / 100 | 17 / 33 |

### Every building drawn (simplification off, `?tolerance=0`)

| Footprints | Load to full draw, s | Box of ~10%, ms | Click, ms | Page process MB, after load / peak | City pan, ms | City zoom, ms | Street pan, ms |
|---|---|---|---|---|---|---|---|
| 20,000 synthetic | 1.5 | 82 | 46 | 360 / 404 | 33 / 33 | 33 / 50 | 17 / 33 |
| 160,000 synthetic | 5.8 | 149 | 51 | 1,258 / 1,500 | 50 / 67 | 50 / 167 | 17 / 33 |
| 352,355 real, GeoJSON | 16.2 | 361 | 79 | 2,573 / 2,991 | 133 / 200 | 117 / 300 | 17 / 33 |
| 500,000 synthetic | 18.6 | 303 | 67 | 3,457 / 3,871 | 83 / 100 | 67 / 167 | 17 / 33 |

How to read the columns:

- **Pan and zoom** are the gap between frames, median / 95th percentile, while real mouse events drag or wheel-zoom the
  map. 17 ms is perfectly smooth (60 frames a second); above about 100 ms feels jerky.
- **Box and click** run from releasing the mouse to the highlight being drawn, including the side panel.
- **Page heap** is the main thread's JavaScript memory only. **Page process** is the page's whole process, including the
  map's worker threads, and is the figure that matters for a laptop. The graphics process added roughly 130 to 200 MB.

### Checks on correctness

- A test box over the real file returned 23,761 buildings, exactly matching an independent calculation (Shapely). The
  shapefile version gave the same buildings.
- Total footprint area of the real file matched an independent calculation (pyproj) to within 0.0001%. The largest error on
  any building over 20 m² was 0.02%.
- Click on, click off, box by shift-drag, box by button, clear, and download were each exercised with real mouse events. The
  downloads contained the full selection. A base map layer was requested and placed under the buildings, using a fake tile
  server.

## 3. Limits found

- **Largest size that stayed usable: 500,000**, the largest tried. With every building drawn, moving around the whole city
  was jerky at 352,355 on this machine, while street-level panning stayed smooth. 160,000 was comfortable either way.
- **The default city view misleads.** Neighborhoods of small houses look nearly empty although the buildings are loaded
  and selectable (compare `real352k-box-selected.png` with `real352k-all-box-selected.png`). Drawing everything fixes the
  picture but roughly doubles page memory and load time.
- **The page freezes while loading.** For the real file the longest freeze was 4 seconds from GeoJSON and 11 seconds from
  the shapefile, in a separate single run. The trial shows a progress bar, but it cannot animate during the freeze.
- **Memory** peaked at 1.8 to 3 GB for the real file. That is acceptable on the owner's 24 GB machine and risky on an 8 GB
  one.
- **File size.** Chrome cannot hold a text file over about 512 MB as one string. The page has an error message for this,
  but the case was not tested.
- **Overlapping footprints:** a click picks the one drawn on top.

Shapefile caveats:

- **Projection:** coordinates in metres and in US feet were both converted correctly using the `.prj` file. Without a
  `.prj`, the page refuses the file with a clear message. Older NAD27 files were not tested.
- **Text encoding:** accented names were right when the zip had a `.cpg` file (which names the encoding). Without it, "Café"
  came out as "Caf�" with no warning. Stage 2 should let the user choose the encoding.
- **Blank numbers** arrive as "not a number" and are written to the download as `null`. Import must treat them as missing.
- **Field names** are limited to 10 characters by the format, so mapping profiles will see shortened names.
- A zip with several layers is refused. 3D "multipatch" building files were not tested; from reading its code, the parser
  does not handle them.

## 4. Not tested

A real graphics card or the owner's Mac; Safari and Firefox; phones and touch (box selection is mouse only); a real base
map; keyboard-only selection, which the project requires; opening many files in one session; more than 500,000 buildings.

## 5. What stage 2 would need to build

1. File reading and index building in a web worker, with real progress and a cancel button.
2. A decision on the zoomed-out view: draw every building, or show density. **Try the real file with `?tolerance=0` on the
   owner's Mac first**; if panning is smooth there, draw everything.
3. The link from the user's file to the ontology through a mapping profile. The trial shows fields as they come.
4. Rules for missing attributes. In the real file 55% of footprints had a height, 21% a number of floors and 55% a building
   type, so stage 2's gap-filling will do much of the work.
5. Keyboard and touch selection, removing a box from the selection, a paged table (the trial lists the first 200), an
   encoding choice, and tests.
6. If much larger areas or small laptops matter: map tiles prepared on the server, with selection done there too.

## 6. Data and dependencies

**Real footprints** came from Overture Maps release 2026-12-16.0 (public, no key) in about 20 seconds with
`scripts/fetch_overture.py`, which works for any rectangle. A sample of the data was mostly OpenStreetMap and Microsoft
footprints under the ODbL licence, with some Esri data under CC-BY. Both require credit, and ODbL has share-alike terms, so
**check the licence before redistributing footprints or data built from them**.

Data files are outside the repo in `/home/user/microgrid-data/footprints/`. They exist only in this cloud session; the
scripts recreate the Overture file and the synthetic files.

| Dependency (new to the project) | Version | Licence |
|---|---|---|
| maplibre-gl | 6.21.0 | BSD-3-Clause |
| shpjs (brings proj4 2.23.0, parsedbf 2.0.0, mgrs 1.0.0, wkt-parser 1.9.0, all MIT; but-unzip 0.1.10, Apache-2.0) | 6.2.0 | MIT |
| flatbush | 4.5.0 | ISC |
| @types/geojson (development only) | 7946.0.16 | MIT |

React, MUI, Emotion, TypeScript, Vite and the Vite React plugin are at the product app's versions. The page's JavaScript is
485 KB compressed including React and MUI, plus about 150 KB for the map's worker, so the map screen should load on demand.
`@types/shpjs` covers only version 3, so the trial declares the one function it uses. Vite needs the MapLibre worker's address
set explicitly (first lines of `src/map.ts`).

Raw results (`results-*.json`) and screenshots are in `web/spikes/map-selection/results/`. The PNGs are git-ignored.
