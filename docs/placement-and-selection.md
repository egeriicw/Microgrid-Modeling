# DER placement and neighborhood selection

## Selecting a neighborhood
```
python -m microgrid.cli select buildings.shp --boundary tract.geojson \
    --map id=BLDG_ID use=USE stories=STORIES units=UNITS --name my_block \
    --base-config configs/scenarios/dc_multifamily_baseline.yaml --out-overlay configs/scenarios/my_block.yaml
```
- **Criteria** (all given criteria must hold; centroid-based): `--boundary` polygon file (GeoJSON or `.shp`, reprojected from
  its `.prj`), `--bbox`, `--center LON LAT --radius-m`, `--ids`. In Python: `select_structures`, `make_neighborhood`, `read_boundary`.
- **Overlay.** The real structure counts become `fixed_count`s on the baseline. Baseline categories the neighborhood lacks are pinned to 0,
  because an overlay is merged onto the base and cannot delete keys.
- **Not silent.** Structures SNLG has no archetype for (single-family, industrial, ...) are listed as skipped, in the CLI output and in the
  overlay header. Their load is not in the study.
- The `--map` defaults are OpenStreetMap tag names; set them to your layer's column names (shapefile names are 10 characters at most).
- There is no interactive map. The boundary comes from a file you supply.

## Placing DER assets
`Placement(kind, structure_id | lonlat, kw, kwh)` ties an asset to a structure or a map point.
- **`RooftopPV`**: fixed tilt/azimuth (default 20 deg, south). A structure placement without `kw` is sized
  `footprint x roof_usable_fraction (0.25) x kw_per_m2 (0.20)`; both factors are assumptions. Weather comes from `der.weather.read_amy_weather`
  (ResStock AMY CSV; hour-ending stamps shifted to match the start-stamped load). Uses pvlib (Hay-Davies transposition, Faiman cell
  temperature, PVWatts DC, 14% system losses, 1.2 DC/AC ratio).
- **`Battery`**: a placeholder peak-shaving rule (see `economics.md` for the tariff-aware `OptimalBattery`) (lowest net-load ceiling it can hold all year; round-trip efficiency 0.90). Real dispatch
  optimisation belongs in `microgrid.dispatch`. **It sees the neighborhood's aggregate load**, so a battery "at building X" shaves the
  aggregate and the placement only records where it is; per-building load is not modelled.
- **`Study`** now runs DER models in order, each seeing the net load left by the ones before it (PV first, then a battery shaves the post-PV peak).

Check against real weather (DC AMY2018, one 1,000 m2 roof = 50 kW-DC): specific yield 1,103 / 1,240 / 1,268 kWh per kW at tilt 0 / 20 / 38 deg.
That is plausible for Washington DC but is not validated against a metered system or NREL's PVWatts.

## Limits
- One tilt and azimuth for every roof; no shading, no roof geometry, no panel-level detail. Sloped, shaded or obstructed roofs will differ.
- Eastern standard time (`Etc/GMT+5`) is assumed for the weather timestamps; change `tz` for other places.
- Exports to the grid are not limited or priced; there is no economics layer yet.
- The battery cannot see individual building load, and does not optimise (no tariff, no forecast).
