# Second review of two stage 1 fix passes: stock report (S1-7, S1-7b) and hourly profiles (S1-8)

Independent review, 2026-12-28, of commit `2d6fd5e`. The reviewer changed no code. The data folder was only read. Raw
files were fetched from NREL's public store, compared and deleted.

## 1. Verdicts

| Part | Verdict | Can it be called finished? |
|---|---|---|
| A. Stock reports | **Pass with conditions** | Yes for the numbers. Settle A1 (one mark) before the Richmond report is handed on; A2 before a new city is added |
| B. Hourly store, DC and four places | **Pass** | Yes. It is right as stored. Three Cuyahoga homes are missing, by rule; B1 matters only for Texas |

No wrong number was found in either part. The defects are about marks, explanations and one test limit.

| No. | Severity | Defect | Test that fails until it is mended |
|---|---|---|---|
| A1 | Medium | Richmond's floor area carries a warning, its energy does not, although the energy is that floor area times a normal use per square foot (section 2) | `tests/reference/test_qa2_reference.py::test_a_doubt_about_comstocks_floor_area_is_also_one_about_its_energy` |
| A2 | Medium | A city's name with another city's tract list gives a report that mixes the two, explained as "two places in a state can share a name" (section 4) | `tests/reports/test_qa2_stock_report.py::test_the_name_of_one_city_with_the_tracts_of_another_...` |
| A3 | Low | Maryland's energy per square foot is marked as doubtful; the evidence says it is normal (section 2) | `tests/reports/test_qa2_stock_report.py::test_marylands_energy_per_square_foot_...` |
| A4 | Low | For "Cleveland, Cuyahoga County, OH" the report offers only Cleveland Heights as the closest name, not Cleveland | `tests/reference/test_qa2_reference.py::test_the_closest_names_have_the_city_itself_...` |
| B1 | Low | The clock test allows 35 minutes. In the far west of Texas the sun is 27.8 minutes later than in the middle of the state, so a clock one hour early shows as 32.2 and passes. 30 would do for every state. No stored file is affected | `tests/profiles/test_qa2_profiles.py::test_a_clock_wrong_by_one_hour_...[TX]` |
| B2 | Low, text | The reference page's recipe for a place's load stops with an error for Cuyahoga's homes, and the error says to download them, which will be refused again. Only the runbook names the three homes | none |
| B3 | Low, text | For Cuyahoga the reader's caution says 893 of 1,655 models are from "a state that is not wholly on Eastern time". True, but only 59 were simulated on Central time | none |

## 2. Reports: the first review's defects and the warning marks

**D1 to D6 are mended** in all seven reports (DC, Philadelphia, Richmond, Alexandria, Cleveland, Cuyahoga, Maryland).

| No. | Seen in the reports |
|---|---|
| D1 | Marks beside the figures, a notice under the headline table, the full text in sections 2 and 4 |
| D2 | Energy by fuel in sections 3 and 4; the text says what the other tables leave out, and that wood is missing |
| D3 | NREL's count and its electricity per home are in the headline table, with "do not divide" |
| D4 | See section 4 |
| D5, D6 | The note is under the table by building use; the two stray notes are gone. (The floor area note stays in the section on commercial buildings, where it belongs) |

**Marks.** The reviewer worked out from each warning's scope, by hand-written rules, which cells must be marked, and
compared all 2,714 figure cells: Maryland 212, Philadelphia 148, Richmond 141, the other four none. No cell differs.

So the marks follow the register. Whether the register follows the evidence (`s1-6-outside-checks.md`) is another matter:

| Scope | Evidence | Supported? |
|---|---|---|
| Richmond, floor area (added) | Section 8, table 7d: 815 square feet a resident, middle value 185; "ranks first ... for commercial floor area per person" | Yes |
| Richmond, energy (left out) | "The small warehouses distort the building count much more than the energy." But 2,650 GWh for 226,622 people is 11,700 kWh each; Virginia has 4,605 and the US 2,880 (table 7b). Energy per square foot is normal (14.3) | **Leaving it out is not supported (A1)** |
| Pennsylvania, hospital energy (added) | Section 8, table 7e: "Hospitals are 17% of Pennsylvania's modelled commercial electricity, 3-4% elsewhere. This probably accounts for Pennsylvania's commercial total being on the high side" | Yes for energy. Not for energy per square foot in the health care row, which the evidence does not doubt |
| Maryland, all commercial figures (not changed by the fix; it now drives 212 marks) | Table 7b supports electricity and gas totals. Section 7: "Maryland's low commercial total does not come from low energy per square foot. Either the model has too little floor area there, or EIA's Maryland figure holds more that is not buildings" | Totals yes; floor area and count possibly; **energy per square foot no (A3)** |

Mending A3 needs a decision, because a mark on energy per square foot now follows from a warning on energy or on area.

## 3. Reports: the new figures

Recomputed with the reviewer's own code from NREL's raw files and EIA's two files, for all seven reports, not only the
three asked for: energy by fuel, the tables of all buildings together, the headline, and the sales table.

- **Largest relative difference: 6 in 10^14,** which is computer rounding.
- **"All fuels" is NREL's own total** (`out.site_energy.total`). For homes it equals the sum of the fuels shown in every row.
  For commercial buildings it is within 2.8 kWh in any row (NREL's rounding) and 7 MWh of 23,544 GWh for Maryland. So nothing
  is missing from the sum. What NREL does not model at all (wood) is stated.
- **Sales:** the shares are those of the outside checks report, for example Maryland 122%, 89%, 54%, 26%; DC 114%, 71%, 75%,
  35%; Pennsylvania 112%, 104%, 80%, 40%. The expected shares, 68% and 48%, are those of table 7a. State names are full.
- **Rounding:** 2,518 cells follow the rule as stated. **JSON and Markdown** have the same text in every cell.
- **Section 6** lists every mark in the tables. It has more, on purpose: "few models" where a cell shows only "(no range)".
- **Same seed, same report:** two runs of all seven are the same byte for byte, both files.

## 4. Reports: place names

67 names were tried against NREL's real lists for Ohio, Pennsylvania, Virginia and Maryland, and eight went through a full
report. Another form of the name is found; a misspelling, another state's city ("Cleveland, TN"), "East Cleveland", "Union
City" and a county's name are not matched. Every fallback to the county has the CAUTION in sections 1, 2, 3 and 5.

- **City in two counties:** Bethlehem, PA with tracts of both counties gives no caution; with those of one, the other county
  is named. That is right.
- **A2:** name Columbus, tract list of Cleveland. The report gives 1,569 models of Columbus homes, Cleveland's shops and
  Cleveland's 212,161 census homes. The caution names the three counties but calls it a shared name. None of the homes is in
  a county of the tract list, so it should be refused.
- Names that fit two of NREL's do not occur in these four states. The made-up test covers it.

## 5. Hourly store: values

| Place | Homes: models, largest miss | Commercial: models, largest miss | Raw files compared |
|---|---|---|---|
| DC | 1,259, 0.284 kWh | 1,662, 2.303 kWh | 54 + 54 |
| Philadelphia | 2,754, 0.262 | 1,753, 2.347 | 14 + 14 |
| Richmond | 410 | 1,410 | 14 + 14 |
| Alexandria | 308; both: 0.264 | 1,101; both: 2.017 | 14 + 14 |
| Cuyahoga | 2,534, 0.258 | 1,655, 2.206 | 14 + 27 |

- **Every stored model** was compared with the annual table, every kept column, after what was zeroed and after the known
  0.067% on ComStock's other fuels. "Largest miss" is in kWh a year and is rounding. No file is damaged, no hour is negative
  or missing, and the end uses add up to the total.
- **233 raw files** (231 different models) were reduced by the reviewer's own code and compared in every column and hour: at most 0.00025 kWh,
  the rounding of a 32-bit number. They include all four models with zeroed hours and 14 simulated in Central time.
- The project's own check script passes for the four places and DC.

**Traces.** Outside DC, 55 homes and 2 commercial buildings have some negative use. Zeros changed only four of them: 0.12 kWh
a year (home 493271), 0.66 (home 201866) and 0.02 or less (two commercial). Weighted: 31 kWh in Philadelphia, 169 in
Cuyahoga, under 0.1 elsewhere.

**The new sums do not weaken the check.** End uses and net are compared with the total as NREL publishes it, within
rounding. A total that was clipped, or a net that is 0.04 kWh off in one hour, is refused (tests). One small gap is in the check
script: a model's whole yearly zeroed amount is allowed in each of its hours. It is at most 0.66 kWh, for four models.

**The three refused homes** are sound but for the refrigerator, in a freezing home (indoors -8 °C) in winter:

| Home | Steps below zero | Dips, kWh a year | If stored at a limit of 2 kWh, the year is higher by |
|---|---|---|---|
| 130280 (vacant) | 895 of 35,040 | 1.41 | 1.41 (total and other uses) |
| 250234 | 630 | 1.05 | 1.05 (other uses only) |
| 516610 | 783 | 1.42 | 0 |

They are 0.12% of the county's homes and 0.03% of their electricity. Storing them at 2 kWh would complete the place at a cost
of at most 1.4 kWh per home. Recommended.

## 6. Hourly store: clock and places of simulation

**The daylight test is sound for whole hours.** On 140 real files:

| File moved by | nothing | 15 min | 30 min | 1 hour | 5 hours |
|---|---|---|---|---|---|
| Files that pass | 140 | 140 | 114 to 134 | **0** | **0** |

- **DC,** stored before the test existed: 108 files tested, all pass (homes 0.2 minutes off, commercial -10 to 13).
- **Can a right file fail?** None of the 10,984 did; the largest is 18.6 minutes, for a state's middle against the real
  spot. No county of the 48 states is more than 27.8 from its state's middle.
- **15 minutes is not seen,** so the test does not settle whether stamps mark the end or the start of a step. The code checks the
  stamps themselves, and the first review settled their meaning. For homes the result is within 0.6 minutes in every place, so a limit of 5 there
  would also catch 15 minutes. Worth doing.
- **State longitudes** agree with the area-weighted middle of the counties (census gazetteer, 2020) within 0.8 minutes,
  Michigan 2.9. The Eastern flags agree with the time zone map.
- **Files that show no daylight** are stored untested and counted. There are none in the four places.

**Central time, now with a source:** county midpoints of the census gazetteer placed on the OpenStreetMap time zone map
(package `timezonefinder` 9.2.0) give **536 of Ohio's 3,571** models (6.08% of electricity) and **59 of Cuyahoga's 1,655**
(3.46%). Both counts in the reference page are right, and its `[verify]` can go.

**Local weather shares** recomputed: DC 46.1%, Philadelphia 42.9%, Alexandria 28.6%, Richmond 8.5%, Cuyahoga 10.8%. All as
printed. The records match the annual table for every model. The choice of stations is defensible and strict: Fort Belvoir (6.8% for DC, 4.7% for
Alexandria) and Akron (6.9% for Cuyahoga) are close by and not counted. Say "in the city or at its airport".

## 7. Peaks

Weighted electricity, hour beginning, Eastern Standard Time. Own code; the project's check script gives the same for all five.

| Place | Homes | Commercial | Together |
|---|---|---|---|
| DC | 829 MW, 4 Jan 20:00 | 1,555 MW, 3 Jul 10:00 | 2,151 MW, 3 Jul 11:00 |
| Philadelphia | 1,383 MW, 5 Jan 19:00 | 1,514 MW, 29 Aug 11:00 | 2,580 MW, 29 Aug 13:00 |
| Richmond | 632.5 MW, 7 Jan 07:00 | 713 MW, 3 Jul 11:00 | 1,137 MW, 7 Jan 07:00 |
| Alexandria | 215.5 MW, 7 Jan 07:00 | 419 MW, 3 Jul 11:00 | 558 MW, 3 Jul 11:00 |
| Cuyahoga | 1,452 MW, 1 Jul 19:00 | 1,512 MW, 5 Sep 12:00 | 2,727 MW, 5 Sep 12:00 |

Cuyahoga is without the three refused homes. No table of these peaks for the four places was found in the repository, so there was
nothing printed to compare with.

## 8. Downloader and weighted totals

- **Lost connections** of five kinds, on opening and while reading: five attempts, then the run ends early, lists the models
  that failed and counts those not tried. What had arrived is kept; the next run fetches the rest. A batch that fails for
  other reasons does not stop the run.
- **`load_weighted_total`** equals the reviewer's own sums for all ten place and product pairs, every column and hour, within
  1 part in 10^14. It adds in 64 bits. A missing model is an error that names it, never left out.

## 9. For the owner or the lead

1. A1: put Richmond's energy under the warning? Recommended: yes.
2. Store the three Cuyahoga homes at a limit of 2 kWh? Recommended: yes, for that place.

## 10. Not verified

- Whether the ranges are right. Only their rounding and the values were checked here.
- NREL's figures against meters.
- That EIA's files are the current edition.
