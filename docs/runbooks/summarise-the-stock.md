# Runbook: summarise the building stock

**What this is for:** getting figures on a state's homes or commercial buildings from the command line: how many there
are, their floor area, and the electricity and gas they use in a year, split any way you like, each with a range.

**Which tool?** For one readable report on a place, use [`make-a-stock-report.md`](./make-a-stock-report.md). Use this
command for a breakdown the report does not have, such as every county of a state, or for a table in a spreadsheet.

## Before you start

Download the state's tables: [`download-nrel-data.md`](./download-nrel-data.md). Each command below covers **one product
and one state**: `resstock` with `2025_release_1` (homes), or `comstock` with `2025_release_3` (commercial buildings).

Name the data folder once, or add `--data-root ~/microgrid-data` to every command:

```bash
export MICROGRID_DATA_DIR=~/microgrid-data
```

## 1. A whole state, by kind of building

```bash
uv run --extra dev python -m microgrid.stock \
    --product comstock --release 2025_release_3 --weather amy2018 --state DC --by building_use
```

It first prints the known problems with the data, if any are on file ([more](#reading-the-figures)). Then comes one block
per figure: the count, floor area, electricity and gas, as totals, shares, averages per building or
home, and energy per square foot. The last row, `(all)`, is everything together.

## 2. One county

```bash
uv run --extra dev python -m microgrid.stock \
    --product resstock --release 2025_release_1 --weather amy2018 --state OH --county 39035 --by heating_fuel
```

`--county` takes the five-digit census code (39035 is Cuyahoga County). Repeat it to put several counties together.

## 3. Every county side by side

```bash
uv run --extra dev python -m microgrid.stock \
    --product resstock --release 2025_release_1 --weather amy2018 --state OH --by location_county --out ohio.csv
```

| Location for `--by` | Meaning | Homes | Commercial |
|---|---|---|---|
| `location_county` | County, by its code | yes | yes |
| `location_puma` | Census microdata area (a census area of at least 100,000 people) | yes | yes |
| `location_place` | City or town, by name | yes | no |
| `location_tract` | Census tract (a few thousand people) | no | yes |

Repeat `--by` to cross two things: `--by location_county --by building_use`. Small groups then often have "no range:
fewer than 30 models".

**A county's figures are the same here as with `--county`. Its range can differ**, and for homes it is wider here. For
Cuyahoga County's home electricity, 5,673 GWh:

| Command | Range |
|---|---|
| `--county 39035` | 5,526 to 5,827 (about 2.6% either way) |
| `--by location_county` | 5,443 to 5,906 (about 4.1% either way) |

**For a county's count or total, use the narrower range, from `--county`.** The wider one also lets the number of homes in
the county vary, and NREL did not leave that number to chance: over Ohio's 88 counties it varies 0.03 times as much as chance
would make it ([review](../validation/s1-final-round-review.md), section 1). The command prints a note that says so. For
averages, such as electricity per home, the two ranges are nearly the same. More in
[`stock-ranges.md`](../reference/stock-ranges.md#a-breakdown-by-place).

**Commercial shares by county:** for a county with a large part of the state's total, the range of its share can be up to about
twice too wide (same review). It errs on the cautious side. The command prints a note.

## 4. Keep the table and use it again

Reading a large state takes a while. `--save-table` keeps all its rows in one file, and `--table` summarises that file
without the downloads:

```bash
uv run --extra dev python -m microgrid.stock \
    --product comstock --release 2025_release_3 --weather amy2018 --state OH --save-table ~/ohio-commercial.parquet

uv run --extra dev python -m microgrid.stock --table ~/ohio-commercial.parquet --county 39035 --by building_use
```

- With the same options, the figures and ranges are exactly those of the table it was made from.
- With `--county`, only that part is saved. Leave it out if you may want other counties later.
- **A loaded table is not compared with the downloads again.** The output says so. If you download the state anew, build the
  table again.
- **A table that was changed after it was saved is refused.** That covers its rows and the texts beside them: the state, the
  product and release, the names of categories, and what was selected. It finds accidents and careless edits. It does not
  stop a determined forger, so use only tables whose origin you know.
- **A table from another version** of the ontology or the mapping profile is refused, because its columns may mean something else.
  With `--accept-other-versions` it is read, and the output starts with a CAUTION that says exactly what differs. A
  mapping profile that this program does not have is refused in any case.
- A file over 1 GB, over 5 million rows, or over 4 GB when unpacked is refused before it is read. Ohio's commercial buildings
  have 310,594 rows in 27 MB.
- A table saved before 28 December 2026 has nothing to check its rows against, and is refused. Build it again, or add
  `--accept-other-versions`.
- More on what the file holds and when it is refused: [`download-nrel-data.md`](./download-nrel-data.md), section 5.

## Options

| Option | Meaning |
|---|---|
| `--by` | What to split by. Can be repeated |
| `--measure` | A number to add up, such as `annual_energy.propane.total`. Can be repeated. Default: floor area, electricity and gas. The names are in the [ontology](../reference/ontology.md) |
| `--county` | Only this county. Can be repeated |
| `--out` | Also write the figures to a `.csv` or `.json` file, unrounded. It cannot be inside the data folder, nor in a git repository such as this project's |
| `--save-table`, `--table` | See step 4 |
| `--force` | Replace the `--out` or `--save-table` file if it exists, whatever it is. A file that git tracks is never replaced |
| `--allow-in-repository` | Let `--out` and `--save-table` be in a git repository after all. Use the folder `private/` there: git ignores what is in it |
| `--accept-other-versions` | Read a `--table` made with another version of the ontology or the mapping profile, or before its rows could be checked |
| `--seed`, `--resamples` | The random draws behind the ranges. The same seed gives the same ranges |
| `--min-models` | Fewer models than this give no range (default 30) |
| `--max-single-model-share` | When a range is marked "too narrow" (default 0.1); see [`stock-ranges.md`](../reference/stock-ranges.md) |

It ends with code 0 when it worked. If anything is refused, it prints one line that starts with `error:` and ends with
code 2.

## Reading the figures

- **They are modelled, not metered.** The range says only how far a figure could move if NREL had simulated other
  buildings. It is not the accuracy of the figure.
- **"Buildings" and "dwelling units" are different things.** Never add the homes of one product to the buildings of the
  other.
- **Known problems are printed first,** as `WARNING 1`, `WARNING 2` and so on, for example that Richmond's commercial
  floor area is not believable. A figure followed by `[warning 1]` has that problem, or part of what it covers has. Only
  warnings about something shown are printed. The rules are the stock report's:
  [`reference-data.md`](../reference/reference-data.md#warnings).
- **"No warning is on file" does not mean that the data is sound.** Only DC, Maryland, Ohio, Pennsylvania and Virginia
  were compared with outside figures.
- **In a `.csv` file, a name that starts with `=`, `+`, `-` or `@` has a `'` before it,** so that a spreadsheet does not run
  it as a formula. Numbers are as they are.
- **The `--out` file does not have the warnings.** Copy them from the screen if you pass the file on.
- **The number of homes** is NREL's own, which can be several percent off for a place. For a count, use the census.
