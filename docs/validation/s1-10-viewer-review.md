# Review of the stage 1 results viewer (S1-10)

Independent review, 2026-12-28, of commit `fb93a01`. The reviewer did not see it built and changed no product code.

**Verdict: pass with conditions.** Every figure checked is right and every chart draws what its table says. The
conditions are on the hourly tab, which states its figures with less caution than the report does. Mend H1, M1 and M3
before the pages are shown to anyone.

## Defects

| No. | Severity | Defect | Test that fails until it is mended |
|---|---|---|---|
| H1 | High | **Philadelphia, hourly tab:** the report marks commercial electricity `5,180 (4,980 to 5,380) [warning 1]` (hospital area "not believable"). The same electricity by the hour has no mark: peak table (commercial 1,510 MW, together 2,580 MW), headline, all seven charts. The warning is only at the top of the page. **Richmond, hourly tab:** "1,410 commercial models for about 14,000 buildings", unmarked; warning 1 on that page calls that count not believable | `test_qa_site.py::test_hourly_figures_carry_the_warning_...` (does not cover the Richmond count) |
| M1 | Medium | **The hourly headline reads as the measured peak of the place.** "Homes and commercial buildings together use the most electricity on Tuesday 3 July 2018, ... 2,150 MW" (DC) does not say modelled. Nowhere does the tab say that ComStock leaves out some kinds of building, or that homes are too high and commercial buildings too low against utility sales. The caution that commercial load peaks about 2.5 hours too early, which bears on the hour in bold, is far down the side box. On a phone the headline, the table and a note come before all cautions | `..._says_that_it_is_modelled`, `..._some_kinds_of_building_are_missing`, `..._cautions_come_before_...` |
| M2 | Medium | **The limit of 500 home models has no source and warns in the wrong places** (see "Judgements") | none: owner or lead to decide |
| M3 | Medium | **`--force` on a site that git tracks replaces the pages, then stops with an error**, so new pages lie beside old data files. `build_site` promises that nothing is written unless all can be. A new, untracked folder inside the repository is accepted without a word | `..._git_tracks_is_refused_before_anything_is_replaced` (tracked case only) |
| M4 | Medium | **The builder's tests do not look at what the hourly charts draw.** Lines 20% too low, axis labels doubled or swapped legend colours pass (see "Planted faults") | `test_qa_site_charts.py` now covers these; it passes |
| L1 | Low | "[verify for this one]", a note of the project to itself, is shown on all five hourly tabs and looks like a mark | `..._editors_note_...` |
| L2 | Low | The peak table does not say why Together is not the sum (DC: 829 and 1,560, but 2,150). The reason, different hours, is given only under the load-duration curve | `..._why_together_is_not_the_sum` |
| L3 | Low | If a census file is missing, the JSON beside the pages names its full path, with the user's folder in it. This comes from the stock report. The present site has none | `..._data_file_names_no_folder_...` |
| L4 | Low | What the marks mean is open text in the report; here it is in a closed box. The marks explain themselves on hover, focus or tap in tables, but not in the drawn charts | none |
| L5 | Low | One unfinished or damaged hourly store stops the whole site, also for the other places. Loud and safe, but the brief's "says so on the page" holds only where nothing was downloaded | none |
| L6 | Low | An explanation closes when the pointer moves onto it (WCAG 1.4.13). At 320 px some names and figures in bar charts overlap; at 390 px none do | none |
| L7 | Low | A peak in March or November would show no wall-clock time and not say why. None of the 15 peaks is in those months | none |
| L8 | Low | `serve` prints a Python traceback when a browser breaks off. `style.css` names a test file that does not exist (`test_site_pages.py`) | none |

## Figures

Own code read the pages through a browser, NREL's raw annual tables for the weights, and the hourly store. It uses none
of the builder's code or test helpers, nor the profile reader.

| What | Checked | Result |
|---|---|---|
| Table cells against the JSON, 7 places | 5,586 (2,714 with a figure) | all the same, character by character |
| Figures on the home page's cards | 42 | all the same |
| Report texts, notes and list items | 511 | all there, except three introductory lines that headings replace |
| Bars, and ends of ranges | 383 and 558 | right within 0.7 pixel; axes start at zero; sorted; no range line without a range |
| Hourly figures in tables, 5 places | 2,220 | all the same after rounding |
| Points of the hourly lines | 8,385 | right within 0.01% of the axis |

The largest difference between a shown hourly figure and the unrounded one is 0.48%, which is rounding to three digits.

- Peaks, dates, weekdays and hours are right for all 15. The wall-clock time was checked against the time zone database:
  12:00 for 11:00 in July is right, and January has nothing added.
- Weekdays include holidays (1 January, 4 July), as the page says. Months are cut on standard time.
- Cuyahoga: 3 of 2,537 home models are left out, with 0.0283% of home electricity. The page says 0.028%.
- The hours add up to the annual tables of the same models within about 0.5 parts in a million, in every place.
- A second build gave the same files, except for the code version. A run with another seed differs, as it should.

## Judgements that the viewer adds

None is in the decision log or in `docs/`, apart from the runbook's statement of the 1% limit.

- **500 home models.** To test it, the reviewer drew each place's models again 400 times, with replacement. This is a
  rough check: it ignores ComStock's allocation groups, so the commercial spread is probably too wide.

| Place | Home models | Told not to rely on the peak? | Home peak, MW (5% to 95%) | Same peak hour | Commercial peak, MW (5% to 95%) |
|---|---|---|---|---|---|
| Alexandria | 308 | yes | 216 (197 to 247) | 22% | 419 (379 to 458) |
| Richmond | 410 | yes | 633 (565 to 696) | 100% | 713 (657 to 776) |
| DC | 1,259 | no | 829 (781 to 890) | 67% | 1,560 (1,370 to 1,730) |
| Cuyahoga | 2,534 | no | 1,450 (1,420 to 1,490) | 48% | 1,510 (1,420 to 1,610) |
| Philadelphia | 2,754 | no | 1,380 (1,330 to 1,440) | 92% | 1,510 (1,360 to 1,690) |

  Richmond is told not to rely on an hour that hardly moves; Cuyahoga gets no caution on one that does. The commercial
  peaks of DC and Philadelphia move by about 11% and get no caution at all: a few large models carry them.
- **"The real peak of homes is probably lower."** Likely in direction, but no source is given. Halving the number of
  models raised the home peak by only 0.1% to 1.1%, so the number of models is not a large cause.
- **1% of electricity may be missing.** Reasonable, and the page states the share. No source.

## Access, safety and robustness

- **Keyboard:** all tabs work with arrows, Home and End. All 39 and 217 marks of Philadelphia's two table tabs explain
  themselves on focus. No heading level is skipped; all table headings have a scope; every chart has a name.
- **Contrast:** text 6.3 to 1 or better; bars and lines 5.2 or better. The range line on a blue bar is 2.99, a hair
  under 3. The blue and orange of the month columns differ little in grey (1.1), so a grey print relies on their order.
- **Without JavaScript** all parts show. At 200% zoom and at 390 px nothing overflows. There is no motion to reduce.
- **Server:** listens on 127.0.0.1 only. Traversal (plain, encoded, doubly encoded), folders, `site.json`, unlisted files
  and links out of the folder give 404; a very long address 404 or 414; other methods 501; a foreign or missing host name
  403. No page loads anything from outside.
- **Output folder:** the data root (also through a link), a file, and a folder with other files are refused.
  `--force` leaves files alone that are not the site's own.
- **Hostile place name** with `<script>` and quotes: shown as text everywhere. A hostile warning text was not tried; it
  goes through the same escaping.
- **Personal details:** none in the real site.
- Unknown place, port in use and a folder without a site each give one clear line and code 2.

## Code

- **Private names used from other modules:** `output._write`, `figures._SHOWN`, `stock_report._select`, `wording._GAP`. A
  change there can break the site, or change its units (`_SHOWN`), without notice. Make them public.
- **Arithmetic outside `hourly.py`:** only unit division for bar lengths, the percent of missing electricity, and one
  point in 20 of the load-duration curve. No figure is made there.

## Planted faults

29 faults, one at a time, each restored. The builder's tests caught 7 and missed 22. The new tests catch 13 of the 22.

- **Now caught:** clock text reversed; shared axis too short; load-duration curve squeezed; month columns 20% short;
  lines 20% low; labels of line axes doubled; labels of bar axes doubled; legend colours swapped; wrong unit on floor
  area; wrong unit on months; pointer to the warnings dropped; card says "No problems with the data"; pages written into
  the data root before the refusal.
- **Still not caught:** peak day taken from commercial buildings only (in the made-up data both fall on one day); missing
  electricity allowed up to 10%; sum check nine times looser; March and November called daylight time; limit of 500 set to
  100; reason of a mark dropped from its explanation; tabs show the wrong parts; range lines made invisible by the style;
  warning boxes hidden by the style. The last three need a browser test.

## Checks run

`ruff check`, `ruff format --check` and `mypy` pass. All tests: 3,510 passed, 13 failed. Eight failures are the defects
above; five are open defects of earlier reviews (`test_qa2_*`).

## Not checked

- The hourly figures against metered load. No such data is here.
- Whether the hourly store and NREL's raw 15-minute files agree (done in S1-8).
- A screen reader, Safari, Firefox, macOS, and printing.
- The decision for the owner on M2: which caution, if any, belongs on each peak.
