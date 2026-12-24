# ACS housing import and footprint layers

Two ways to bring outside data about a place into a study. Neither holds anything specific to one city: the
geography is whatever Census query or footprint file you pass.

## ACS housing import

The American Community Survey (ACS) is the Census Bureau's yearly survey; its 5-year estimates give housing counts
down to census tract and block group.

- `microgrid.geo.acs`: reads Census API JSON (a saved file, or a live query cached on disk) into an
  `AcsHousingProfile`. Tables: B25024 (units in structure) and B25041 (bedrooms).
- `microgrid.community_load.acs_inputs`: converts a profile into a scenario overlay: each residential building
  type's share +/- `spread` as min/max fractions, plus a `multifamily.unit_mix`.

```python
from microgrid.geo.acs import fetch_acs, read_acs_json
from microgrid.community_load.acs_inputs import write_overlay

# Live (set CENSUS_API_KEY); the response is cached so reruns are identical and work offline.
p = fetch_acs(2023, "tract:*", "state:11 county:001", select_geoids=["11001000100"], cache_dir="<data root>/acs")
# or from a saved raw API response:
p = read_acs_json("saved_response.json", 2023)

write_overlay("my_tract.yaml", p, extends="<baseline scenario>.yaml", spread=0.10, total_buildings=50)
```

The overlay header records the year, retrieval date, geography and the query (never the API key).
`write_overlay` refuses to replace an existing file unless `overwrite=True`.

### Keys the overlay writes

```yaml
extends: <baseline scenario file>
composition:
  categories:
    <building type key>: {min_fraction: <0..1>, max_fraction: <0..1>, source: resstock}
  total_buildings: <int>        # only when passed
multifamily:
  unit_mix: {1: <share>, 2: <share>, 3: <share>, 4: <share>, 5: <share>}   # bedrooms; shares sum to 1
```

Building type keys are those in `src/microgrid/community_load/building_types.yaml` (`sf_detached`, `sf_attached`,
`mf_small`, `mf_mid`, `mf_large` by default); a structure map naming any other type is refused. The overlay only
loads once the scenario loader supports `extends` and the `multifamily` section (the engine work adding them is
being merged separately).

How the numbers are written:
- Shares are over the residential types the structure map covers only (mobile homes and "other" are left out).
- Each share is rounded to 4 decimal places by largest remainder, so the shares add to exactly 1. The minimum is
  then rounded down and the maximum up, and both are clamped to [0, 1]. So the minimums never add to more than 1
  and the maximums never to less than 1. `unit_mix` is rounded the same way and adds to exactly 1.
- A type with no homes in the area is written with `min_fraction: 0` and `max_fraction: 0`, so the baseline's share
  for it cannot survive the merge. `keep_empty=False` leaves it out instead.
- "5 or more bedrooms" becomes 5; studios become 1.
- `total_buildings` must be a positive int; `sources` may only name categories in the overlay, with the value
  `resstock` or `comstock`.
- Provenance in the header (geography, source, date) has line breaks and control characters replaced by spaces,
  so it stays a comment.

### Cache

`fetch_acs(..., cache_dir=...)` writes `acs5_<year>_<hash>.json` (to a temporary file, then renamed, so the
file is whole or absent), holding the key-free query, the year, the retrieval
date and the response rows. The name and the content are built from the query without the key. A later call reads
it back and keeps the original retrieval date. A cache file that is corrupt, or was saved for a different query, is
refused with a message; it is never refetched over or overwritten. Only a response that parsed and matched the
requested geography is cached.

### What is refused

- A response that is not a header plus rows (for example an error object), a missing or repeated column, a row of the
  wrong length, the same geography listed twice (it would be counted twice).
- Anything that is not a plain integer: a count must be a JSON integer or text of ASCII digits, so null, blank,
  decimals ("7.0"), exponents ("1e3"), digit separators ("1_000") and non-ASCII digits are refused, and large
  numbers are never rounded. Any negative value is refused too: Census writes "annotation" codes such as -666666666
  or -999999999 in place of an estimate; these are never treated as counts.
- A row whose stated total (B25024_001E, B25041_001E; both are requested) differs from the sum of its bins.
- Rows for a geography other than the one asked for (any single named value in the `for` or `in` clause).
  A row's id is built from every geography column the response carries (state, county, tract, block group first,
  then place, ZIP code tabulation area and so on), so the same area listed twice is refused for any geography.
- A response or saved file larger than 64 MB, and a year outside 2009 to 2100.
- The API key is never written into an exception message, the cache, the profile's `source`, or the overlay. Errors
  are raised with no exception chain, so the original error (which may hold the keyed URL) is not reachable through
  `__context__`. Text is redacted before it is shortened. A response that itself contains the key (8 characters or
  longer) is refused and not cached.

### Assumptions to review

- **Height is a proxy.** ACS has units in structure, not stories. 2 to 19 units -> `mf_small`, 20 to 49 -> `mf_mid`,
  50 or more -> `mf_large` (override with `structure_map`). Prefer stories from footprints when available.
- **Bedroom mix covers all housing,** not only multifamily (B25041 is not split by structure type), so it leans
  toward larger units. Studios are folded into 1-bedroom to match ResStock's `in.bedrooms` `[verify]`.
- **Mobile homes and "other" (boat, RV, van) are reported, not modeled,** unless `structure_map` maps them.
- **Shares are of homes, not buildings.** A 100-unit tower is 100 homes but one building; the composition fractions
  count buildings. Treat the generated bounds as a starting point.
- Estimates only; margins of error are not used.

Tests (`tests/test_acs.py`) use synthetic rows and a fake fetcher; no test calls the Census API. The live path has
not been exercised against api.census.gov from this branch. A key is free at
https://api.census.gov/data/key_signup.html `[verify]`; earlier work reported that an unkeyed query returned a
"Missing Key" page `[verify]`.

## Footprint layers: GeoJSON and Shapefile

`build_neighborhood(name, path, boundary, mapping, crs=None)` reads `.shp` (any case) as a Shapefile and anything
else as GeoJSON. `.zip`, `.gpkg` and `.gdb` are refused with a message (unzip, or export to Shapefile or GeoJSON).

- A shapefile is reprojected to lon/lat (WGS84) from its `.prj`. With no `.prj` it is refused unless you pass
  `crs="EPSG:xxxx"`: guessing would silently misplace every building. `crs` also overrides a `.prj`, with a warning
  naming both when they differ.
- A `.prj` (or `crs`) that pyproj cannot read, or a local site grid with no earth reference, is refused.
- A layer already in lon/lat is used as is. A coordinate that is not a number, or that lands outside lon/lat range
  after conversion (usually a `.prj` that does not match the coordinates), is refused.
- Only polygon layers are accepted; a record of another shape type in a polygon layer is refused.
- Null shapes and zero-area polygons are skipped with a warning that gives the count. A layer with no usable polygon
  is refused.
- Holes are ignored (outer ring only), and a multi-part polygon gives one structure per part, as in the GeoJSON reader.
  Outer rings and holes are told apart by containment (a ring inside an odd number of larger rings is a hole), not
  by winding, so files written with the reverse winding still read correctly.
- A footprint larger than 10 km2 is refused: no building is that big, and it usually means metres or feet under a
  `.prj` that says degrees.
- An `AttributeMapping` field you changed from its default must exist in the layer (names are case-sensitive);
  otherwise the reader refuses and lists the layer's fields. Fields left at their default (OpenStreetMap names)
  are treated as "not available" when absent.
- Shapefile attribute names are limited to 10 characters, so set `AttributeMapping` to the truncated names.

Not covered: file geodatabases, GeoPackage, zipped shapefiles, self-intersecting polygons (read as given), and a
size limit on the `.shp` itself. Tests (`tests/test_shapefile.py`) write synthetic squares with pyshp; no real
footprint file was used.
