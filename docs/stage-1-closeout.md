# Stage 1 close-out: the building stock layer

Written 2026-12-28, against commit `2d6fd5e`. Plain summary; the detail is in the linked files and in
[`stage-1-design.md`](./stage-1-design.md) section 13.

## What stage 1 delivers

It loads building data into one common vocabulary and describes the buildings of a state, county or city: how many
homes, how much commercial floor area, what kinds, how much energy a year, and (for some places) how much in each hour of
2018. The building figures are **computer models** from NREL (a US national laboratory), not meter readings. **ResStock**
is NREL's table of homes, **ComStock** its table of commercial buildings. A **model** is one simulated building; its
**weight** is how many real ones it stands for.

Places covered: DC, Maryland, Philadelphia, Richmond, Alexandria, Cuyahoga County and Cleveland. Hourly figures: DC,
Philadelphia, Richmond, Alexandria and Cuyahoga County only.

## How to use it

Run from the repository folder. `DATA` is the **data root**, the folder outside the repository that holds the downloads
(`/home/user/microgrid-data` in the cloud session; it is lost when that machine is reclaimed).

| You want | Command (add `uv run --extra dev` before `python`) | Guide |
|---|---|---|
| Get a state's tables | `python -m microgrid.datasets.oedi --product resstock --release 2025_release_1 --weather amy2018 --state DC --data-root DATA` (again with `comstock`, `2025_release_3`; `--list` shows sizes only) | [download](./runbooks/download-nrel-data.md) |
| A readable report | `python -m microgrid.reports stock --place cleveland --census-vintage 2015-2019 --data-root DATA --out cleveland.md` (or `--state MD`) | [report](./runbooks/make-a-stock-report.md) |
| Tables of figures | `python -m microgrid.stock --product comstock --release 2025_release_3 --weather amy2018 --state DC --data-root DATA --by building_use` | [ranges](./reference/stock-ranges.md) |
| Hourly figures | `python -m microgrid.profiles --product resstock --release 2025_release_1 --weather amy2018 --state DC --data-root DATA` | [hourly](./runbooks/download-hourly-profiles.md) |
| Check the imports | `python scripts/check_nrel_profiles.py --data-root DATA --state DC` | download guide, step 4 |
| Check the hourly figures | `python scripts/check_hourly_profiles.py --data-root DATA --state DC` | hourly guide, step 3 |

A report needs census files (and, for the sales comparison, two federal files) under `DATA/outside/`:
[reference data](./reference/reference-data.md). Loading a data source of your own is done from Python:
[mapping profiles](./reference/mapping-profiles.md).

## What was checked, and by whom

"Independent review" means a second agent that did not build the work. No human expert has reviewed any of it.

| Part | Checked by |
|---|---|
| Vocabulary, import, downloader, NREL mappings | Independent reviews (import twice, the others once) |
| Summaries and ranges | A code review, a statistical review, and a [review of the commercial method](./validation/s1-5b-strata-review.md) |
| Totals against outside figures | [Outside checks](./validation/s1-6-outside-checks.md): utility sales, census, federal building survey. The checks themselves had no independent review |
| Report and reference data | [One review](./validation/s1-7-report-review.md): 3,237 figures recomputed and matched |
| Hourly figures | [One review](./validation/s1-8-hourly-review.md): all 2,921 DC files reduced again and matched |
| **Not independently reviewed** | The city field, the utility-sales table, and the fixes made after the last review of each part |

Run again on 2026-12-28: 3,284 tests passed, 29 skipped, 4 marked as expected to fail; lint, format and type checks
clean. The DC, Philadelphia, Richmond/Alexandria and Cuyahoga hourly checks passed (Cuyahoga with three homes left out).

## Limits you must know before using a figure

| Limit | Evidence |
|---|---|
| **Home electricity runs 12 to 22% above what utilities sold** in 2018 (DC 14%, Maryland 22%, PA, VA, OH 12%). Only partly explained. Home gas is 29% low to 13% high | [outside checks](./validation/s1-6-outside-checks.md) §3, §4 |
| **ComStock leaves out some kinds of building.** Commercial totals are 54 to 80% of sales for electricity, 26 to 53% for gas (about 68% and 48% expected). Commercial oil and propane are far too low to use | same, §4, §8 |
| **Warnings:** Richmond commercial building counts are not believable; Pennsylvania hospital floor area is not believable; Maryland commercial totals are low for unknown reasons | same, §8; `src/microgrid/reference/warnings.yaml` |
| **A range covers sampling only:** how far a figure could move if NREL had simulated other buildings. It is not the accuracy | [ranges](./reference/stock-ranges.md) |
| **Commercial ranges by heating fuel or system are too wide** (often 1.5 to 3 times). Ranges on counts of buildings can be too narrow, above all retail and lodging | [commercial method review](./validation/s1-5b-strata-review.md) §3, §4 |
| **Commercial load peaks too early in the day** (NREL's own meter comparison: 2.5 hours early on the hottest days, on an earlier release `[verify]` for this one) | [hourly review](./validation/s1-8-hourly-review.md) §5 |
| **Borrowed weather.** Many commercial models were simulated elsewhere: only 9% (Richmond) to 46% (DC) of commercial electricity comes from a local weather station. In Ohio some were simulated in Central time | same, §3, §6 |
| **Hourly stamps are Eastern Standard Time all year**, labelled by the start of the hour. In summer add one hour for clock time | [hourly profiles](./reference/hourly-profiles.md#the-clock) |
| **Three Cuyahoga homes have no hourly figures** (130280, 250234, 516610): their refrigerators dip below zero by more than the 1 kWh limit. 0.03% of the county's home electricity | [hourly guide](./runbooks/download-hourly-profiles.md) |
| **Two census years of tract codes** are mixed in ComStock. Any join to census tracts must use both | [outside checks](./validation/s1-6-outside-checks.md) §6 |
| **City home counts:** NREL spreads homes using a 2012-2016 survey. Reports count homes from the census; the `microgrid.stock` command still prints NREL's counts | same, §5 |
| Only electricity and gas appear in most report tables; homes heated with wood have no energy | [report guide](./runbooks/make-a-stock-report.md) |

## Still open

**Your decisions**

1. Raise the hourly limit to 2 kWh so the three Cuyahoga homes are included?
2. Publish the commercial hourly shape as NREL gives it, with a warning (current), or correct it towards metered data?
3. Accept and state borrowed weather and time zones (current), or move the Central-time models by an hour?
4. Narrow the commercial ranges by heating fuel? It changes the numbers and may need NREL tables we do not have.
5. Add hourly energy to the common vocabulary (it is not in it yet).

**Reviews pending:** a second review of the fix passes (stock table, ranges, report, hourly figures, and the second
import fix), and a first review of the city field, utility-sales table and outside checks. No report of such a review is
in the repository at this commit.

## Not in stage 1

No map or building selection, no shapefile loading, no neighborhood-scale answers, no calibration to your own meters or
counts, no upgrade scenarios (electrification, solar, EVs), no microgrid sizing, no web screen, no weather adjustment, no
hourly figures for whole states other than DC. The stage 2 design ([`stage-2-design.md`](./stage-2-design.md)) is a
draft; you asked for stage 1 to be finished before any of it is built.

The end-of-interval time-stamp error in the **older sampling engine** (launch plan item D1) was fixed, as recorded, by
another session on branch `claude/nice-cori-evszjp`, not here. The copy of that branch on this machine does not contain
the fix, so it is not verified here. The hourly figures above do not use that engine.
