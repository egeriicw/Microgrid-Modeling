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
   section "Places". A whole state needs no entry.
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
| `--out` | The report to write, ending in `.md`. It cannot be inside the data folder |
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
- **Homes** are counted by the census. The energy totals are for NREL's own count, which can differ by a few percent.
  With `--scale-homes-to-census`, the energy totals of homes and their ranges are multiplied by the census count divided
  by NREL's. Every table this changes is marked SCALED. In the JSON file, `summaries` still holds NREL's own figures.
- **Commercial buildings** lead with floor area, because the building count is less reliable. Only some kinds of building
  are in NREL's table.

## How a place is found in the tables

| Place | Homes | Commercial buildings |
|---|---|---|
| State | Every row | Every row |
| County or counties | County code | County code |
| City or town with a tract list | The city's name | The tracts in the list, with the codes of both censuses |

For a city, `name` in `places.yaml` must be written as `Cleveland, OH`. NREL names only larger places. If it does not name
yours, the homes section covers the whole county, and the report says so with the word CAUTION in sections 1, 2, 3 and 5.
The census count is then the county's too, so that like is compared with like.

## For programmers

```python
from microgrid.reports import build_stock_report

report = build_stock_report("/path/to/data", place="cleveland", census_vintage=2019)  # 2019 means 2015-2019
report.markdown                  # the report
report.data["sections"]          # the same, as titled sections of text, list and table blocks
report.data["summaries"]         # every summary it is made from, unrounded
report.data["utility_sales"]     # the state's totals, sales and shares; "unavailable" says why there are none
report.data["withheld"]          # figures without a range, and marked figures
```

A figure in a table is a dictionary: `text` as shown, `value`, `low` and `high` unrounded, and `source`, which names the
summary it comes from. The package `microgrid.reports` works out no figure of its own except the ratio of the two home
counts, the scaling by it, and the state's totals divided by utility sales.
