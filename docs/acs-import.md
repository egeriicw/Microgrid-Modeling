# ACS housing import

Brings American Community Survey (ACS) 5-year housing counts into a scenario.

- `microgrid.geo.acs`: reads Census API JSON (saved file or live query, cached on disk) into an
  `AcsHousingProfile`. Tables: B25024 (units in structure) and B25041 (bedrooms).
- `microgrid.community_load.acs_inputs`: converts a profile into a config overlay: each residential
  category's share +/- `spread` as min/max fractions, plus a `multifamily.unit_mix`.

```python
from microgrid.geo.acs import fetch_acs, read_acs_json
from microgrid.community_load.acs_inputs import write_overlay

# Live (set CENSUS_API_KEY for heavy use); the response is cached so reruns are identical and offline.
p = fetch_acs(2023, "tract:*", "state:11 county:001", select_geoids=["11001000100"], cache_dir="data/acs")
# or from a saved response:
p = read_acs_json("data/acs/acs5_2023_xxxx.json", 2023)

write_overlay("configs/scenarios/my_tract.yaml", p, extends="dc_multifamily_diverse.yaml",
              spread=0.10, total_buildings=50)
```
The overlay records the year, retrieval date, geography and source URL (never the API key) in its header.

## Assumptions to review
- **Height is a proxy.** ACS has units-in-structure, not stories. 2-19 units -> `mf_small`,
  20-49 -> `mf_mid`, 50+ -> `mf_large` (override with `structure_map`). Prefer stories from `microgrid.geo` footprints when available.
- **Bedroom mix covers all housing,** not only multifamily (Census has no such table in B25041), so it leans
  toward larger units. Studios are folded into 1-bedroom to match ResStock's `in.bedrooms`.
- **Mobile homes and "other" are reported, not modeled.**
- **Shares are of homes, not buildings.** A 100-unit tower is 100 homes but one building; the composition
  fractions in SNLG count buildings. Treat the generated bounds as a starting point.
- Estimates only; margins of error are not used.
- Unavailable estimates (null or Census sentinels like -666666666) raise an error rather than becoming zero.

Tests (`tests/test_acs.py`) use a fake fetcher. A live query to api.census.gov without a key returned a "Missing Key" HTML page, so a free key (https://api.census.gov/data/key_signup.html) in `CENSUS_API_KEY` is required; the live path has not yet succeeded here.

## Footprint layers: GeoJSON and Shapefile
`build_neighborhood(name, path, boundary, mapping, crs=None)` reads `.shp` as a Shapefile and anything else as GeoJSON.
A shapefile is reprojected to WGS84 from its `.prj`; with no `.prj` it is refused unless you pass `crs="EPSG:xxxx"`
(guessing would silently misplace every building). Only polygon shapefiles are accepted; null shapes are skipped; holes
are ignored (outer ring only), as in the GeoJSON reader. Shapefile attribute names are limited to 10 characters, so
set `AttributeMapping` to the truncated names. Not covered: file geodatabases, GeoPackage, and zipped shapefiles.
