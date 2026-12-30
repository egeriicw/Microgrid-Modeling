# Reference data: home counts, utility sales, places and data warnings

**What this is for:** a report on a city or county needs a few facts that NREL's building tables do not hold, or hold
badly. **ResStock** (homes) and **ComStock** (commercial buildings) are those tables. This part of the project, the
code package `microgrid.reference`, supplies six things:

| Piece | Question it answers | Where the facts live |
|---|---|---|
| Home counts | How many homes does this place have, by the census? | Census files under `outside/census/` |
| Utility sales | How much electricity and gas was sold in this state? | EIA files under `outside/eia/` |
| Coverage benchmark | How much of those sales should ComStock reach? | `src/microgrid/reference/coverage.yaml` |
| Places | Which counties or census tracts make up "Cleveland"? | `outside/places.yaml`, which you write |
| Tract check | Will joining on tract codes lose rows? | One census file |
| Warnings | Is a figure in this report known to be wrong? | `src/microgrid/reference/warnings.yaml` |

Paths starting with `outside/` are inside the **data root**, the folder that holds the project's data and is kept out of
the repository. Nothing here downloads anything. When a file is missing, the error names it and, for census and EIA
files, says where to get it.

`state_name("MD")` gives a state's full name, "Maryland", from `src/microgrid/reference/state_names.yaml`.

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

## Utility sales

What utilities sold to homes and to commercial customers in a state, from the US Energy Information Administration (EIA).
Setting NREL's totals beside it shows how far the models are off. The files have no figures for a city or county.

```python
from microgrid.reference import utility_sales

sales = utility_sales("MD", 2018, Path("/path/to/data"))
sales.kwh("residential", "electricity")    # or "commercial", and "natural_gas"
for s in sales.sales:                      # all four
    s.published, s.published_unit          # EIA's own figure: MWh, or million cubic feet
    s.source                               # the file, the table or series in it, and its SHA-256 checksum
```

| File in `outside/eia/` | Holds | From |
|---|---|---|
| `sales_annual_a.xlsx` | Electricity sold, by state and year, all kinds of seller together | <https://www.eia.gov/electricity/data/state/sales_annual_a.xlsx> |
| `Complete_SEDS.csv` | EIA's State Energy Data System. Used for gas: volume (series `NGRCP` for homes, `NGCCP` for commercial) and heat content (`NGTXK`) | <https://www.eia.gov/state/seds/> |

- **Both files are needed.** If one is missing, or does not hold the state and year asked for, the error names it.
- **Gas is converted** from cubic feet to kWh with EIA's heat content for that state and year, and 3,412.14 Btu to the
  kWh. The result is checked against EIA's own figure in Btu, and a difference over 0.5% is an error.
- **"Commercial" is EIA's word.** It includes things that are not buildings, such as street lighting.

## Coverage benchmark

ComStock leaves out some kinds of building, so its totals should fall short of commercial sales. The benchmark says by how
much, if the model were exact for the kinds it has: it would reach about 68% for electricity and 48% for gas.

```python
from microgrid.reference import commercial_coverage

electricity = commercial_coverage()["electricity"]    # or "natural_gas"
electricity.expected_share                            # 0.68
electricity.noise                                     # 0.15
electricity.evidence                                  # where it was worked out
```

It is a national average. `noise` is how loosely to read it: a state whose share is within 15% of the expected share (for
electricity, about 58% to 78% of sales) cannot be told from an exact model.

The figures are in `src/microgrid/reference/coverage.yaml`, one entry per fuel. `id`, `text`, `evidence` and `added` are as
for [warnings](#warnings); `text` says how the figure was worked out. Change a figure only when its evidence changes. A
test checks that the document still says the same.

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
| `whole_counties` | Optional, only with `counties`, and only `true`. States that the place is all of its counties, although its name reads like that of a city |

Give `counties` or `census_place`, not both. A county's tracts are looked up, so it needs no list. Philadelphia, Richmond,
Alexandria and DC are each a county of their own in census terms. Unknown keys, repeated names and codes in the wrong form
are refused.

**A city's name** is also how its homes are found, because ResStock gives a city by name: `Cleveland, OH`.
`find_place_name(name, state, known)` finds the name among those NREL has. It forgives differences in form only:

- capitals, accents, full stops, apostrophes, hyphens and extra spaces
- the state left out, spelled out (`Cleveland, Ohio`) or put first (`OH, Cleveland`)
- `City of`, `Town of` or `Village of` before the name, and `city`, `town`, `village` or `CDP` after it. The name is tried
  with these words first, so `Grove City` stays Grove City

Anything else, such as a misspelling, is no match (`None`). `close_place_names` then lists names that look alike, for a
message. If the county was written too (`Cleveland, Cuyahoga County, OH`), the city beside it comes first in that list. A
name that fits two of NREL's is an error.

**The name and the area must belong together.** The stock report refuses a place in these cases:

- The name gives another state than the codes: `Cleveland, OH` with county 42101.
- None of the homes NREL has under the city's name are in the counties of its tract list, or under half are in the `counties`
  given. If you mean a county that shares its name with a city elsewhere, write `Cumberland County, MD`, not `Cumberland, MD`.
- The name reads like a city's, NREL has no such city, and the area is one whole county: `Fairfax, VA` with 51059. Write
  `Fairfax County, VA`. If the name must stay, state that the county is meant, and the report has a CAUTION instead:

```yaml
  - {key: fairfax, name: "Fairfax, VA", counties: ["51059"], whole_counties: true}
```

`whole_counties` does not lift the first two. All cases: [report guide](../runbooks/make-a-stock-report.md#how-a-place-is-found-in-the-tables).

**Not caught:** two cities in the same county, and the name of one county with the code of another in the same state.

**The tract list** is a CSV file with one row per tract code. Other columns are allowed and not used.

| Column | Meaning |
|---|---|
| `tract_geoid` | Tract code, eleven digits |
| `land_share_2010` | Share of the tract's land inside the city, 0 to 1, as drawn in the 2010 census. Blank if that census has no such tract |
| `land_share_2020` | The same for the 2020 census |

A tract counts as part of the city when at least half its land is inside.

**To make the list for a city,** give its seven-digit census code, the same as `census_place`. For Columbus, Ohio:

```bash
uv run --extra dev python scripts/outside_checks.py --data-root ~/microgrid-data \
    --write-tracts ~/microgrid-data/outside/columbus_tracts.csv --census-place 3918000
```

If the file exists already, add `--force` to replace it. It works from three census files per state, which you download once into `outside/census/`. If one is missing, the error
names it and gives its address. For Ohio (state number 39):

| Save as | From |
|---|---|
| `TAB2010_TAB2020_ST39.zip` | <https://www2.census.gov/geo/docs/maps-data/data/rel2020/t10t20/TAB2010_TAB2020_ST39.zip> |
| `baf2010_BlockAssign_ST39_OH.zip` | <https://www2.census.gov/geo/docs/maps-data/data/baf/BlockAssign_ST39_OH.zip> |
| `baf2020_BlockAssign_ST39_OH.zip` | <https://www2.census.gov/geo/docs/maps-data/data/baf2020/BlockAssign_ST39_OH.zip> |

The last two have the same name at the census, so rename them as shown. For other states the addresses follow the same
pattern; they have not been tried `[verify]`. The list has every tract that touches the city, in all its counties. Its
column `in_place` says which are mostly inside; `cleveland_tracts.csv`, made earlier, calls it `in_cleveland`.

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
    scope:
      product: comstock
      state: VA
      county: "51760"
      measure: [weight, floor_area, annual_energy]
      ratios: [per_building]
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
| `scope: measure` | Optional. The figure affected: `weight` (the count of buildings or homes), `floor_area`, `annual_energy`, or one energy figure such as `annual_energy.electricity.total`. One of these, or a list of them |
| `scope: ratios` | Optional. Whether ratios are doubtful too, or totals only. See [below](#totals-only-or-ratios-too) |
| `scope: normal_ratios` | Optional. Ratios that are normal for the measures named, though doubtful for others. See [below](#totals-only-or-ratios-too) |
| `text` | The warning shown to the reader. Say only what the evidence supports |
| `evidence` | The document in this repository, and the heading of the section that shows it |
| `added` | The date |

**A warning on one county, seen from elsewhere in the state.** The stock report sets NREL's totals for the whole state beside
utility sales, and these include the county. In the county's own report and the state's they have the number of the
warning. In every other place's report they have `[state warning]`. The note under the table is the same: it names the county and the
evidence. So Virginia's totals are marked in every Virginia report, because of Richmond. Pennsylvania's and Maryland's warnings are on the whole
state, so every place there has them with a number already.

The tests in `tests/reference/test_data_warnings.py` list the shipped warnings and check that each evidence section exists,
so update them too.

**The scope decides which figures a report marks**, and nothing else does. A figure is marked if the warning is about
any part of what it covers or is worked out from:

- energy per ft2 is worked out from floor area too, and energy per home from the count of homes
- a share is also worked out from the total of all groups
- a total, or a group in a table by something else than building use, can include the building use the warning names

`python -m microgrid.stock` marks its figures by the same rules (the code is shared: `src/microgrid/stock/marks.py`). It
can also split a state by county or tract. A warning about one county then marks that county's figures, every share, and
the totals of all counties, but not the other counties' own figures.

A warning without `measure` marks every figure of the product, unless `ratios` limits it.
`warning.touches(building_use, measure, ratio)` answers this for one measure. `health_care` covers outpatient clinics as
well as hospitals, so the Pennsylvania hospital warning also appears on figures for clinics.

### Totals only, or ratios too

A total can be wrong while a ratio is right. If a place has twice the floor area it should have, its energy is twice too
high as well, but energy per square foot is normal. So a warning says which it is about:

| `ratios` | What is marked |
|---|---|
| `none` | Totals only: counts, totals, and shares of them |
| `[per_floor_area]` | Totals, and energy per square foot |
| `[per_building]` | Totals, and averages per building or per home |
| `[per_floor_area, per_building]`, or left out | Totals and both |

**One exception, for a warning with a `building_use`.** If there is too much of one kind of building, the ratio of a group
that mixes it with others is shifted, even where the ratio of that kind is right. So such a ratio is marked whatever `ratios`
says.

**If only some fuels were compared,** leave `ratios` as doubtful and name what was found normal in `normal_ratios`. Each entry is a
kind of ratio with a list of measures:

```yaml
      normal_ratios: {per_floor_area: [annual_energy.electricity.total]}    # gas per ft2 stays marked
```

**ComStock's floor area and energy go together.** Its energy is floor area times energy per square foot. A warning that
doubts floor area should name `annual_energy` too, unless the evidence says that the energy is right.

What the shipped warnings say, and why (sections are those of the outside checks report):

| Warning | `ratios` | Evidence |
|---|---|---|
| Richmond | `[per_building]` | Floor area per resident is the highest of 148 counties. Energy per square foot is normal: 14.3 kWh, against 14.9 in Virginia (sections 6 and 7). The building count is distorted, so averages per building are doubtful |
| Pennsylvania hospitals | left out | There is too much hospital floor area (section 8). The health care row mixes hospitals with clinics, so its energy per square foot is shifted too: if there are 2.5 to 3 times too many hospitals, gas is about 18 to 23% too high and electricity 5 to 6% ([final review](../validation/s1-final-round-review.md), section 5). Until 28 December 2026 the row was not marked |
| Maryland | left out, with `normal_ratios` for electricity per square foot | "Maryland's low commercial total does not come from low energy per square foot" (section 7). That was compared for electricity only, so gas per square foot is marked |

**When you add a warning, decide this from the evidence.** Leave `ratios` out only if the evidence doubts the ratios, or does
not say.
