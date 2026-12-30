# Stage 1 close-out: the building stock layer

Written 2026-12-28, brought up to date the same day after stories S1-9 to S1-16. Plain summary; the detail is in the linked files and in
[`stage-1-design.md`](./stage-1-design.md) section 13.

## What stage 1 delivers

It loads building data into one common vocabulary and describes the buildings of a state, county or city: how many
homes, how much commercial floor area, what kinds, how much energy a year, and (for some places) how much in each hour of
2018. The building figures are **computer models** from NREL (a US national laboratory), not meter readings. **ResStock**
is NREL's table of homes, **ComStock** its table of commercial buildings. A **model** is one simulated building; its
**weight** is how many real ones it stands for.

Places covered: DC, Maryland, Philadelphia, Richmond, Alexandria, Cuyahoga County and Cleveland. Hourly figures: DC,
Philadelphia, Richmond, Alexandria and Cuyahoga County only. All of it can be read in a browser, as a page per place.

## How to use it

Run from the repository folder. `DATA` is the **data root**, the folder outside the repository that holds the downloads
(`/home/user/microgrid-data` in the cloud session; it is lost when that machine is reclaimed).

| You want | Command (add `uv run --extra dev` before `python`) | Guide |
|---|---|---|
| Get a state's tables | `python -m microgrid.datasets.oedi --product resstock --release 2025_release_1 --weather amy2018 --state DC --data-root DATA` (again with `comstock`, `2025_release_3`; `--list` shows sizes only) | [download](./runbooks/download-nrel-data.md) |
| A readable report | `python -m microgrid.reports stock --place cleveland --census-vintage 2015-2019 --data-root DATA --out cleveland.md` (or `--state MD`) | [report](./runbooks/make-a-stock-report.md) |
| Tables of figures | `python -m microgrid.stock --product comstock --release 2025_release_3 --weather amy2018 --state DC --data-root DATA --by building_use` | [summaries](./runbooks/summarise-the-stock.md) |
| Pages with charts | `python -m microgrid.reports site --all-places --census-vintage 2015-2019 --data-root DATA --out ~/stage-1-site`, then `python -m microgrid.reports serve --dir ~/stage-1-site` | [viewer](./runbooks/view-stage-1-results.md) |
| Hourly figures | `python -m microgrid.profiles --product resstock --release 2025_release_1 --weather amy2018 --state DC --data-root DATA` | [hourly](./runbooks/download-hourly-profiles.md) |
| Check the imports | `python scripts/check_nrel_profiles.py --data-root DATA --state DC` | download guide, step 4 |
| Check the hourly figures | `python scripts/check_hourly_profiles.py --data-root DATA --state DC` | hourly guide, step 3 |

A report needs census files (and, for the sales comparison, two federal files) under `DATA/outside/`:
[reference data](./reference/reference-data.md). Loading a data source of your own is done from Python:
[mapping profiles](./reference/mapping-profiles.md). Results are not written into a git repository unless you add
`--allow-in-repository`.

## What was built after the first close-out

| Story | What it added |
|---|---|
| S1-9 | Hourly energy in the common vocabulary; saved tables; summaries by county, city or tract |
| S1-10 | The pages for a browser |
| S1-11 | Fixes from the second review: which ratios a warning marks, city and tract list that do not fit are refused, tighter clock test |
| S1-12 | A killed download leaves the state usable; the import check refuses damaged data |
| S1-13 | A sound large building is no longer refused for rounding; warnings in the summary command; tract lists for any city |
| S1-14 | Fixes to the pages: warnings and cautions on the hourly tab |
| S1-15 | Security: nothing written into a repository by accident, size limits, links and redirects refused, a digest on saved tables |
| S1-16 | Fixes from the final review: see the last row of the next table |

## What was checked, and by whom

"Independent review" means a second agent that did not build the work. No human expert has reviewed any of it.

| Part | Checked by |
|---|---|
| Vocabulary, import, downloader, NREL mappings | Independent reviews (import twice, the others once) |
| Summaries and ranges | A code review, a statistical review, and a [review of the commercial method](./validation/s1-5b-strata-review.md) |
| Totals against outside figures | [Outside checks](./validation/s1-6-outside-checks.md): utility sales, census, federal building survey. The checks themselves had no independent review |
| Report and reference data | [First review](./validation/s1-7-report-review.md): 3,237 figures recomputed and matched. Then the second review below |
| Hourly figures | [First review](./validation/s1-8-hourly-review.md): all 2,921 DC files reduced again and matched. Then the second review below |
| **Not independently reviewed** | The outside checks themselves, and the last two stories, S1-15 (security fixes) and S1-16 |

The later reviews, all of 2026-12-28. None found a wrong figure in a report or a page.

| Review | What it found | Fixed | Still open |
|---|---|---|---|
| [Second review](./validation/s1-fix-passes-review-2.md) of the report and hourly fixes | 7 defects, in marks, explanations and one test limit | S1-11 | Nothing |
| [End-to-end check](./validation/s1-end-to-end-qc.md): a clean copy, on Delaware | 10 findings. The arithmetic is right (1,092 figures recomputed). Delaware's commercial figures are not believable and the report does not say so | S1-11, S1-12, S1-13 | Delaware (decision 1 below). The repository's `README.md` does not mention stage 1 |
| [Viewer review](./validation/s1-10-viewer-review.md) | 13 defects, the worst: warnings missing on the hourly tab | S1-14 | Ranges for peaks (decision 5). Not tried: a screen reader, Safari, Firefox |
| [Security review](./security/s1-security-review.md) | No blocker for use on your own computer; 11 findings, 2 medium | S1-15, S1-16 | A saved table can still be forged on purpose. About half of the hourly source files could be checked by size only. Its list for stage 2 |
| [Final review](./validation/s1-final-round-review.md) of S1-9 and S1-11 to S1-14 | 8 defects, 1 high: "Cleveland, OH" with Philadelphia's county gave a full report | S1-16 | Homes by county (decision 6). Two cities in one county are not told apart |

Run again on 2026-12-28, after S1-16: 3,894 tests passed, none failed, 29 skipped, 4 expected failures. Lint, format and type checks
clean. The seven reports have the same figures and ranges as before S1-16. At the first close-out the DC, Philadelphia, Richmond/Alexandria and Cuyahoga hourly checks passed (Cuyahoga with three homes left out).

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

1. **An automatic warning when a state's commercial total is far below utility sales?** Warnings are written by hand, for
   Maryland, Pennsylvania and Virginia. Delaware shows the gap: ComStock covers 26% of commercial electricity sales
   against 68% expected, and its report has no warning.
2. **Raise the negative-trace limit from 1 to 2 kWh a year, and fetch the three Cuyahoga homes** it now refuses?
3. **Commit the seven stock reports** to the repository?
4. **Update `CLAUDE.md`:** public data may be downloaded in cloud sessions, and the stage 1 packages listed. A proposed text
   is ready; it has not been applied.
5. **Ranges for the hourly peaks: now, or in stage 2?** The pages say that there are none.
6. **Homes by county: print the narrower range in a breakdown?** That changes the method. For now a note points to `--county`.

**Settled for now, unless you say otherwise:** the commercial hourly shape is published as NREL gives it, with a warning.
Borrowed weather and the Central-time models are stated, not corrected. Commercial ranges by heating fuel stay too wide,
with a note.

**Reviews pending:** none is planned. S1-15 and S1-16 have only their own tests.

## Not in stage 1

No map or building selection, no shapefile loading, no neighborhood-scale answers, no calibration to your own meters or
counts, no upgrade scenarios (electrification, solar, EVs), no microgrid sizing, no web app (the pages are read-only and local), no weather adjustment, no
hourly figures for whole states other than DC. The stage 2 design ([`stage-2-design.md`](./stage-2-design.md)) is a
draft; you asked for stage 1 to be finished before any of it is built.

The end-of-interval time-stamp error in the **older sampling engine** (launch plan item D1) was fixed, as recorded, by
another session on branch `claude/nice-cori-evszjp`, not here. The copy of that branch on this machine does not contain
the fix, so it is not verified here. The hourly figures above do not use that engine.
