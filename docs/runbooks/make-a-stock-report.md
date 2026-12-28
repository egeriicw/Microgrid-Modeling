# Runbook: make a building stock report

This makes one readable report on the buildings of a city, a county or a state: how many homes there are, how much
commercial floor area, what kinds of building, and how much electricity and gas they use in a year. The energy figures
come from **NREL**'s computer models of buildings (NREL is a US national laboratory), not from meters. The report says
so, and lists the known problems with its own figures.

It reads your data folder and changes nothing in it.

## Before you start

1. The NREL tables for the state, for **both** homes (ResStock) and commercial buildings (ComStock):
   [`download-nrel-data.md`](./download-nrel-data.md).
2. The census count of homes, in `outside/census/` under the data folder. If a file is missing, the error names it.
3. For a city or county, an entry in `outside/places.yaml`: [`reference-data.md`](../reference/reference-data.md),
   section "Places". A whole state needs no entry. A city that is not a county of its own also needs a list of its census
   tracts; the same section has the command that makes it.
4. To see NREL's totals beside what utilities sold: two EIA files in `outside/eia/`, listed in
   [`reference-data.md`](../reference/reference-data.md), section "Utility sales". Without them the report is still made,
   and section 2 says that the figures are unavailable.

## The command

From the repository folder, for a place:

```bash
uv run --extra dev python -m microgrid.reports stock --place cleveland \
    --census-vintage 2015-2019 --data-root ~/microgrid-data --out ~/cleveland.md
```

For a whole state, use `--state MD` in place of `--place cleveland`.

It writes two files and prints their names: `cleveland.md`, the report, and `cleveland.json`, the same content for
programs, with every figure unrounded and the checksums of the data files. A report takes from a quarter of a
minute to about a minute and a half, longer on a slow machine.

| Option | Meaning |
|---|---|
| `--place` | Key of a place in `outside/places.yaml` |
| `--state` | Two-letter code, for a whole state. Give this or `--place` |
| `--census-vintage` | The five years of the census survey that homes are counted by, such as `2015-2019`. There is no default, because the answer depends on it |
| `--out` | The report to write, ending in `.md`. It cannot be inside the data folder, nor in a git repository such as this project's |
| `--allow-in-repository` | Let `--out` be in a git repository after all. Use the folder `private/` there: git ignores what is in it |
| `--data-root` | The data folder. You can set `MICROGRID_DATA_DIR` instead |
| `--seed` | The starting number for the random draws behind the ranges. The same seed gives the same report |
| `--scale-homes-to-census` | See below. Off unless you ask |
| `--force` | Replace an earlier report of the same name. It never replaces a file that is not a stock report |

It ends with code 0 when the report is written. If anything is wrong, it prints one line that starts with `error:`,
writes nothing and ends with code 2.

## Reading the report

Read section 2 first. It says what the figures are, what a range means, and gives every warning on file for the place.
It also has a table that sets NREL's totals for the state beside what utilities sold there in 2018.

- **NREL's total as a share of sales**: 100% is a match, 122% is 22% too high.
- **Share expected of ComStock**: commercial totals should fall short, because NREL leaves out some kinds of building.
  Compare the commercial share with this one, not with 100%. A difference of less than about 15% of it means nothing.
- For a city or county the table is still the **whole state's**. The project has no sales figures for a place, so do
  not apply the state's shares to it.
- The table always shows NREL's own totals, also with `--scale-homes-to-census`.

The marks in the other tables:

- **1,960 (1,910 to 2,020)**: the figure and its range. The range shows only how far the figure could move if NREL had
  simulated other buildings. It is not the accuracy of the figure.
- **(no range)**, **(fixed)**, **[few models]**, **[too narrow]**: explained in section 2 and listed in section 6.
- **[warning 1]**: the figure has a known problem, or part of what it covers has. The warning of that number is in
  section 2, and again at the top of the section on homes or commercial buildings. Which figures are marked follows from
  the scope of the warning in `warnings.yaml` ([`reference-data.md`](../reference/reference-data.md), section "Warnings").
  Energy per ft2 is often not marked where the totals are, because it can be normal while the totals are not.
- **Energy** is electricity and gas only, except in the tables "energy by fuel" in sections 3 and 4. They give the total
  of every fuel NREL has, and NREL's own total of them all. NREL gives no energy for homes heated with wood.
- **Homes** are counted by the census. The energy totals are for NREL's own count, which can differ by a few percent,
  so do not divide them by the census count. The summary shows both counts, and NREL's electricity per home.
  With `--scale-homes-to-census`, the energy totals of homes and their ranges are multiplied by the census count divided
  by NREL's. Every table this changes is marked SCALED. In the JSON file, `summaries` still holds NREL's own figures.
- **Commercial buildings** lead with floor area, because the building count is less reliable. Where a warning is about
  floor area, as in Richmond, the report says so. Only some kinds of building
  are in NREL's table.

## How a place is found in the tables

| Place | Homes | Commercial buildings |
|---|---|---|
| State | Every row | Every row |
| County or counties | County code | County code |
| City or town with a tract list | The city's name | The tracts in the list, with the codes of both censuses |

For a city, write `name` in `places.yaml` as NREL writes it: `Cleveland, OH`. What happens with another name:

- **It differs only in form** (`City of Cleveland`, `cleveland, ohio`, no state): the city is found, and the report says
  under which name. [`reference-data.md`](../reference/reference-data.md), section "Places", lists the differences that
  are forgiven.
- **It fits two names NREL has:** the report is refused, and the error lists them.
- **NREL has no such name.** Either it does not name your city, because it names only larger places, or the name is
  misspelt. The homes section then covers the whole county, and the census count is the county's too, so that like is
  compared with like. The report says so, and lists the closest names NREL has in the state. If one of them is your
  city, correct `places.yaml` and run the report again.
- **The city's homes are in other counties than its tract list:** the name and the list belong to different cities. The
  report is refused, and the error names the counties of both. The same goes for a place of counties that has the name of
  a city elsewhere. A city that spans two counties is fine; if the list has tracts in only one of them, there is a
  CAUTION that names the other. Two cities in the *same* county are not told apart, so check the list yourself.

Every CAUTION is in sections 1, 2, 3 and 5.

## For programmers

```python
from microgrid.reports import build_stock_report

report = build_stock_report("/path/to/data", place="cleveland", census_vintage=2019)  # 2019 means 2015-2019
report.markdown                  # the report
report.data["sections"]          # the same, as titled sections of text, list and table blocks
report.data["summaries"]         # every summary it is made from, unrounded
report.data["utility_sales"]     # the state's totals, sales and shares; "unavailable" says why there are none
report.data["withheld"]          # figures without a range, and marked figures
report.data["warnings"]          # the data warnings; warning 1 is the first
```

A figure in a table is a dictionary: `text` as shown, `value`, `low` and `high` unrounded, and `source`, which names the
summary it comes from. `data_warnings` holds the numbers of the warnings about it, if any. The package `microgrid.reports` works out no figure of its own except the ratio of the two home
counts, the scaling by it, and the state's totals divided by utility sales.
