# Reference data: home counts, places and data warnings

**What this is for:** a report on a city or county needs a few facts that NREL's building tables do not hold, or hold
badly. **ResStock** (homes) and **ComStock** (commercial buildings) are those tables. This part of the project, the
code package `microgrid.reference`, supplies four things:

| Piece | Question it answers | Where the facts live |
|---|---|---|
| Home counts | How many homes does this place have, by the census? | Census files under `outside/census/` |
| Places | Which counties or census tracts make up "Cleveland"? | `outside/places.yaml`, which you write |
| Tract check | Will joining on tract codes lose rows? | One census file |
| Warnings | Is a figure in this report known to be wrong? | `src/microgrid/reference/warnings.yaml` |

Paths starting with `outside/` are inside the **data root**, the folder that holds the project's data and is kept out of
the repository. Nothing here downloads anything. When a file is missing, the error names it and, for census files,
says where to get it.

The reasons behind each piece are in the [outside checks report](../validation/s1-6-outside-checks.md).

## Home counts

```python
from pathlib import Path
from microgrid.reference import housing_units

homes = housing_units("39035", Path("/path/to/data"), vintage=2019)
homes.total, homes.occupied        # all homes, and those with someone living in them
homes.year_built                   # {"Built 2014 or later": ..., ...}
homes.sources                      # every file used, with its SHA-256 checksum
homes.missing                      # what could not be given, and the file that would supply it
```

- **Place:** a state (`"OH"`), a county (five digits, `"39035"`), a city or town (seven digits, `"3916000"`), or a place
  from `places.yaml`. A place of several counties gives their sum.
- **Vintage:** the census's five-year survey (American Community Survey) is named by its last year: `2019` means
  2015-2019. You must choose it, because the answer depends on it: the District of Columbia has 315,176 homes in
  2015-2019 and 344,306 in 2017-2021.
- **Breakdowns:** `units_in_structure` and `year_built` split all homes. `heating_fuel` splits **occupied** homes only.
  The names are the census's own; `"2"` under `units_in_structure` means a building of two homes.
- **None means the file is not on disk**, never zero. `missing` says which file.
- The figures are survey estimates. The census publishes a margin of error with each; it is not returned here.

Use these counts for how many homes there are, and ResStock for the mix of homes and the energy each uses.

**Files it reads**, in `outside/census/`:

| File | Holds |
|---|---|
| `acsdt5y<vintage>-<table>.dat` | One table for the whole country. Used first |
| `seq<vintage>/<vintage>5<state><number>000.zip` and `g<vintage>5<state>.csv` | The census's older format, one state at a time. Used when the file above is missing |
| `acs<vintage>_5yr_seq_lookup.txt` | Where each table sits in the older format, and what each line of a table is called |

The tables are B25001 (all homes), B25002 (occupied or vacant), B25024 (homes in the building), B25034 (year built) and
B25040 (heating fuel). Line names change between surveys, so a breakdown is given only when that survey's own lookup file
is on disk.

## Places

A place is either **a set of counties** or **a census place** (a city or town) with a list of its census tracts. A
**census tract** is a small area of a few thousand people. ComStock gives a tract, not a city, so a city's commercial
buildings are found through its tracts.

Places are written in `outside/places.yaml`. To add one, add an entry:

```yaml
# outside/places.yaml
version: 1
places:
  - {key: dc, name: District of Columbia, counties: ["11001"]}
  - {key: philadelphia, name: "Philadelphia, PA", counties: ["42101"]}
  - {key: richmond, name: "Richmond, VA", counties: ["51760"]}
  - {key: alexandria, name: "Alexandria, VA", counties: ["51510"]}
  - {key: cuyahoga, name: "Cuyahoga County, OH", counties: ["39035"]}
  - {key: cleveland, name: "Cleveland, OH", census_place: "3916000", tract_file: outside/cleveland_tracts.csv}
```

| Key | Meaning |
|---|---|
| `key` | Short name used in code: lower-case letters, digits, `-` and `_` |
| `name` | Name shown in reports |
| `counties` | Five-digit county codes, **in quotes** |
| `census_place` | Seven-digit city or town code, in quotes (two for the state, five for the place) |
| `tract_file` | The city's tract list, as a path inside the data root. Required with `census_place` |

Give `counties` or `census_place`, not both. A county's tracts are looked up, so it needs no list. Philadelphia, Richmond,
Alexandria and DC are each a county of their own in census terms. Unknown keys, repeated names and codes in the wrong form
are refused.

**The tract list** is a CSV file with one row per tract code. Other columns are allowed and not used.

| Column | Meaning |
|---|---|
| `tract_geoid` | Tract code, eleven digits |
| `land_share_2010` | Share of the tract's land inside the city, 0 to 1, as drawn in the 2010 census. Blank if that census has no such tract |
| `land_share_2020` | The same for the 2020 census |

A tract counts as part of the city when at least half its land is inside. `cleveland_tracts.csv` was made by
`scripts/outside_checks.py --write-tracts` (section 6 of the report). That option makes Cleveland's list only.

```python
from microgrid.reference import load_places, match_tracts, tracts_for

place = load_places(data_root)["cleveland"]
tracts = tracts_for(place, data_root)                  # tracts.in_2010, tracts.in_2020
rows = table[table["location_tract"].isin(tracts.either)]
match_tracts(table["location_tract"], tracts)          # rows in both lists, one only, or neither
```

**Always use `tracts.either`.** ComStock mixes the tract codes of both censuses, in every state checked. A list from one
census alone loses buildings without any sign that it did.

Tract codes are eleven digits, the form of the concept `location_tract` after import. NREL's raw files write the same tract
with extra characters (`G3900350107701` for `39035107701`); `gisjoin_tract_to_geoid` converts it. A code in the raw form
is refused, because it would match nothing.

## Tract check

`label_tracts(codes, data_root)` labels each code `both`, `2010 only`, `2020 only` or `neither`. Use it before joining to
any table of tracts: against a 2020 table, every `2010 only` row would be dropped. A code in `neither` needs looking into.
One is known, `51019050100` in Bedford County, Virginia.

It reads `outside/census/tab20_tract20_tract10_natl.txt`, the census's file relating the two sets of tracts, from
<https://www2.census.gov/geo/docs/maps-data/data/rel2020/tract/tab20_tract20_tract10_natl.txt>.

## Warnings

```python
from microgrid.reference import warnings_for

for w in warnings_for("comstock", "VA", county="51760"):
    print(w.text)
```

Anything you leave out is treated as "all of it", so a report on the whole of Virginia also gets the Richmond warning. A
misspelt state, county, use or measure is an error, not an empty answer.

To add a warning, add an entry to `src/microgrid/reference/warnings.yaml`:

```yaml
  - id: comstock-va-richmond-building-count
    scope: {product: comstock, state: VA, county: "51760", measure: weight}
    text: >-
      What is wrong, in words a non-expert can follow.
    evidence: {document: docs/validation/s1-6-outside-checks.md, section: 8. What ComStock covers}
    added: 2026-12-24
```

| Key | Meaning |
|---|---|
| `id` | A name no other warning has |
| `scope` | What the warning applies to. `product` (`resstock` or `comstock`) and `state` (two letters) are required |
| `scope: county` | Optional. Five digits, in quotes |
| `scope: building_use` | Optional. A value of `building_use` in the [ontology](./ontology.md), such as `health_care` |
| `scope: measure` | Optional. The figure affected: `weight` (the count of buildings or homes), `floor_area`, `annual_energy`, or one energy figure such as `annual_energy.electricity.total` |
| `text` | The warning shown to the reader. Say only what the evidence supports |
| `evidence` | The document in this repository, and the heading of the section that shows it |
| `added` | The date |

The tests in `tests/reference/test_data_warnings.py` list the shipped warnings and check that each evidence section exists,
so update them too. `health_care` covers outpatient clinics as well as hospitals, so the Pennsylvania hospital warning also
appears on figures for clinics.
