# Review of the last round of stage 1 changes (S1-9, S1-11 to S1-14)

Independent review, 2026-12-28, of commit `ae6060c` against `a773f33`. The reviewer did not see it built and changed no
product code. Tests: `tests/stock/test_qa3_stock.py`, `tests/reports/test_qa3_places.py`, `tests/reports/test_qa3_site.py`.

**Verdict: pass with conditions.** No figure or range in the seven reports is wrong or has changed. Mend D1 before a new
place is added. D2 to D4 concern what a reader is told, not the arithmetic.

## Defects

| No. | Severity | Defect | How to see it |
|---|---|---|---|
| D1 | High | **A place named "Cleveland, OH" with Philadelphia's county code gives a full report titled Cleveland, OH:** 5,450 GWh for homes and 5,180 for commercial buildings, all Philadelphia's, with no caution. The name is looked for only among the cities of the county's own state; not found, nothing is said. The same silence covers a city that NREL does not name: "Fairfax, VA" with 51059 is a report on Fairfax County (1,686 home models) | `places.yaml`: `{key: x, name: "Cleveland, OH", counties: ["42101"]}`; two failing tests |
| D2 | Medium | **Ranges by county that are too wide are printed without a note.** Homes: the number of homes and all totals. Commercial: shares of a total, for large counties. See section 1 | `--by location_county`; one failing test (homes) |
| D3 | Medium | **Pennsylvania's health care row: energy per ft2 is not marked, and the warning says it "is not in doubt". The evidence does not support that.** The row mixes hospitals (17.3 kWh of gas per ft2) with clinics (6.1), and hospitals are what there is too much of. See section 5 | `warnings.yaml`, `comstock-pa-hospital-floor-area` |
| D4 | Medium | **Maryland's gas per ft2 is not marked, though it was never compared.** Only electricity was. Gas is the fuel that is 45% low. `reference-data.md` says to mark ratios if the evidence "does not say" | `warnings.yaml`, `comstock-md-totals` |
| D5 | Medium | **A saved table with one changed byte in its description can load with other figures or without its warnings.** See section 3 | two failing tests |
| D6 | Low | With `--accept-other-versions` the output gives the file's version but not that it is another one. A profile that this program does not have is accepted too | one failing test |
| D7 | Low | That a loaded table is not compared again with the downloads is said in one runbook (`download-nrel-data.md`), not in the output, the option's help or `summarise-the-stock.md` | `--table` |
| D8 | Low | Virginia's state totals in the sales table are marked in Richmond's report and not in Alexandria's (39,200 GWh and 75% in both) | the two reports |

## 1. Ranges by place: commercial sound with conditions, homes right but misleading

**The code does what the document says.** The method was written again from the owner's decision, in other code. For eight
Ohio counties of 113 to 1,718 models (39035, 39115, 39107, 39081, 39159, 39023, 39113, 39049) and four figures each, the
width of the range is 0.95 to 1.06 times that of the re-implementation, which is the noise of 2,000 draws. The ranges
with `--county` agree in the same way.

**Coverage, truth known.** Real allocations of floor area; invented pools, as many models as the real ones have; three
hundred samples for Ohio by county, two hundred for DC by tract. A range should hold the truth 90% of the time.

| Figure | Holds the truth | Width against the true spread |
|---|---|---|
| Ohio, a county's electricity | 86% on average; 3 of 88 counties below 80%, the lowest 58% | 0.91: about 9% too narrow |
| Ohio, a county's share of the state's electricity | 91% on average | 1.09 on average |
| the same, the five largest counties | 95 to 100% | **1.25 to 1.9 times too wide** |
| Ohio, all counties | 87% | 0.91 |
| DC, a tract's electricity, not marked | 83%; about 9% of tracts below 80% | 0.8 to 0.9 |
| DC, a tract's electricity, marked too narrow | 74% | |

- **Drawing a shared model separately in each county** does not harm a county's own total. It does widen shares and
  comparisons. In the simulation, large counties rise and fall together (correlations up to 0.78), because they share
  models. Separate draws miss that, so a large county's share looks up to 1.9 times less certain than it is.
  The error is on the cautious side.
- Totals being about 9% too narrow is the known limit of the approved method, the same with `--county`. It is not new.
- The worst county (39053) was marked too narrow in 69% of the samples. The next two were hardly ever marked.
- The simulation ignores that NREL steers heating fuel and HVAC system, and assumes one spread of energy use per pool.

**Homes.** Own resampling gives -3.9/+4.2% for Cuyahoga in a breakdown and -2.5/+2.7% alone, as documented. But the wider
range answers a question that does not arise: NREL does not leave the number of homes in a county to chance. Over Ohio's 88
counties, the number of models differs from the census's share of homes only 0.03 times as much as chance would make it.
`stock-ranges.md` says this correctly. `summarise-the-stock.md` says "Neither is wrong", which is too kind: the narrower
one is right for a county's total. The output says nothing.

## 2. Rounding allowance: sound

267 ComStock models from NREL's store (131 of Delaware, 136 of DC, its largest users among them), 1,869 series by fuel.

| Observed difference, as a share of what is allowed | Median | 99% | Highest |
|---|---|---|---|
| Old allowance, electricity / gas | 0.04 / 0 | 0.38 / 0.53 | 0.41 / **1.03** |
| New allowance, electricity / gas | 0.03 / 0 | 0.11 / 0.32 | 0.12 / 0.69 |

- One series was over the old allowance: gas of model 89792. None is over the new one. 89792 is accepted, and every
  stored hour equals an own reduction within the precision of a 32-bit number (6 parts in 100 million).
- **That NREL adds up in 32-bit numbers stays an inference.** The files are 32-bit. In 89792 the difference is at most
  0.000016 kWh in steps below 128 kWh and 0.00016 above, so it does grow with size as such rounding would. An own 32-bit
  sum fits no better than an exact one, so the order of NREL's sums is not known.
- **What could now slip through:** at most 0.0045 kWh in an hour of 5,900 kWh, under 1 part in a million. No series lies
  between the old and the new rule except 89792.
- Net equals total plus solar exactly in every hour tested. In the check script the limit grows from 4 to 6 roundings.
  Neither has a side effect that matters.

## 3. Saved table: sound with conditions

- Saved, loaded and summarised: identical tables, provenance, notes, figures and ranges. 116 summaries, DC and Ohio, both
  products, whole, by county, by vintage, by county and vintage, by fuel and county.
- **Tampering:** 4,000 single-bit changes in a file for Kent County, Delaware. The rows are safe: every change to them was
  refused or had no effect (pages have checksums). The description at the end of the file has none:

| Where | Refused | No effect | Another column's name changed | Figures changed |
|---|---|---|---|---|
| Rows (1,500) | 1,469 | 31 | 0 | 0 |
| Description (2,500) | 1,018 | 1,474 | 7 | **1** |

- The one was a category's name. In the real DC table a single byte turns "lodging" into another word, and 60 million ft2
  of lodging become "(missing)". A byte in the state's code ("DC" to "DE") relabels the table and decides which data
  warnings are printed; Maryland's would vanish. A checksum over the description, checked on loading, ends all of it.
- What a loaded table trusts: that the rows are NREL's, that they are of the state named, and that nothing failed on import.
- A file of another version or format is refused, with the remedy. A file of another state than asked for is refused.

## 4. Killed downloads: sound

- 40 rounds of five processes at once against a made-up store, 76 killed at random, half the rounds with a pause put
  between creating a file and locking it. All 120 survivors finished with a good result. No live file was removed, and no
  dead one was left after the next run.
- NREL's store, Delaware: killed in the first file, run again, `--verify` OK, and a summary at once.
- Assumption: the disk supports `flock`. On some network drives a lock on a file open for reading is refused, and the run would
  stop with an error. Not tried.

## 5. Warnings and marks: counts right, two judgements not supported

- Marks counted again from the rules: Maryland 154, Philadelphia 146, Richmond 154, the other four 0. As reported. Four of
  each are in the sales table.
- The summary command marks what the report marks: 1,010 figures in five places, no difference.
- **Pennsylvania health care.** `s1-6-outside-checks.md` compares hospitals' energy per ft2 only for five states together
  and finds electricity 18% *low* (table 6c). It has nothing on gas or on Pennsylvania alone. If Pennsylvania had 2.5 to 3 times fewer
  hospitals, the row's gas would be 12.0 to 12.5 kWh per ft2 instead of 14.7 (the figure is 18 to 23% higher), and its electricity 21.7
  to 21.9 instead of 22.9 (5 to 6%). The register's own rule, that too much of one kind shifts a group that mixes it
  with others, applies inside this row.
- **Richmond's mark on Virginia's totals** follows the rule, but puzzles: the warning speaks only of Richmond, which is 7%
  of the state's commercial electricity. Say so beside the table, and treat Alexandria's report the same way.

## 6. Places: sound with one defect (D1)

45 definitions. Refused as they should be: Philadelphia, Pittsburgh, Richmond, Roanoke, Alexandria, Baltimore and
Cleveland with another county of the same state; Columbus and Dayton with another county's tracts; a Pennsylvania place with
Ohio tracts; an unknown county. Accepted as they should be: independent cities, counties named as such, Columbus over
several counties, free names.

The stated limit is confirmed: Lakewood or Cleveland Heights with Cleveland's tract list is accepted without a word, as is
Cleveland with Lakewood's. Accepted although wrong, and not stated: a city of another state (D1), a city NREL does not name, and part of a
city's counties (Columbus with only Fairfield County).

## 7. Clock limits: sound

- Stored files are far inside: homes at most 0.6 minutes off (limit 5), commercial at most 18.6 (limit 30). DC's 2,921 files were stored
  before this was tested and carry no result.
- Central time: 48 counties of the five states agree with the reviewer's knowledge of the federal zones. This is not a
  document; no map was at hand offline.
- The models of DC, MD, OH, PA and VA were simulated in 12 places: these, and GA, IL, IN, KY, MI, NC and NJ. Of the five
  states in the table only IN, KY and MI occur. FL and TN are not needed yet.

## 8. Viewer: sound

- 260 sampled annual figures recomputed: largest relative difference 5e-14; all are on their page as text. 2,220 hourly
  figures, with all 15 peaks, their days and hours, computed from the stored hours: no difference after rounding.
- All seven hourly charts of Philadelphia and of Richmond carry the warning; the other three places have none to carry.
- The browser check: 9 pages, 3 widths, 138 views, 0 problems.
- Over-confidence: none found in the headline. On Richmond's winter peak, the first caution is about summer days.

**Layout: put the headline first.** On a phone the headline of DC's tab now starts 1,730 pixels below its title, and Richmond's 2,390. A
reader who scrolls that far has passed general notes on clocks and gas before knowing what they are about. The headline
says "In NREL's models", carries its warning mark, and three cautions follow at once. That meets the first reviewer's
complaint, which was a bare headline with all cautions after the table and a note.

The proposed last line is not enough alone: it would pass with the box of cautions after all charts, or with something
between headline and cautions. `test_qa3_site.py` holds both, and passes with either layout. Use the two together. The three
cautions take 1,040 pixels themselves; the second could be cut to two sentences.

## 9. Whole suite

- 3,701 passed, 29 skipped, 4 expected failures (before the new tests). `ruff` and both `mypy` runs pass.
- The seven reports made twice are the same, byte for byte.
- Against `s1-7/final2`: 2,714 figures shown and 5,141 rows behind them, **0 differ** in value, range or text apart from marks.
  Marks went from 212 to 154 (Maryland), 148 to 146 (Philadelphia) and 141 to 154 (Richmond).
- New tests: 9, of which 6 fail for D1, D2, D5 and D6. D3, D4 and D8 have none, because existing tests assert the opposite of
  D3 and D4 and all three are judgements.

## Not checked

macOS; network drives; the hourly check script on a whole new state; other weather years; whether the invented spread of
energy use in the simulation is that of NREL's full pool; time zones against an official document.

## For the owner or lead to decide

1. Mark energy per ft2 in Pennsylvania's health care row (at least gas), and Maryland's gas per ft2? Recommended: yes.
2. For homes by county, print the narrower range or only a note? Recommended: a note now. Changing the range is a change of method.
3. For commercial shares by county, a note that ranges of large counties are up to about twice too wide. Recommended: yes.
4. Headline first on the phone. Recommended: yes, with both tests.
