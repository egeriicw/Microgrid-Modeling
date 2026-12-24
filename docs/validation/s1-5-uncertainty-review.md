# S1-5 review: do the stock summary ranges mean what a reader will think?

Independent statistical review, 2026-12-24, of the code at `82335c2`. Data: the real ResStock 2025 release 1 and ComStock
2025 release 3 tables for DC, MD, PA, VA and OH. This review reports; it changes no method and no engine code.

**Terms.** *Half-width*: half the distance from the 5th to the 95th percentile, as a share of the figure (so "12%" reads
as "plus or minus 12%"). *Coverage*: how often a range that claims 90% holds the true value. *Effective models*: how many
equally large contributions would be as concentrated as the actual ones. *Size bin*: NREL's `in.size_bin_id`.
**[M]** is measured on the files. **[I]** is inferred. `[verify]` could not be settled from files on disk.

## Verdict

**ResStock ranges can be published**, with wording changes. **ComStock ranges for energy totals, floor area and building
counts should not be published as "the sampling range".** The code does what the owner decided, but the method treats
ComStock's floor area as a matter of chance, and the files show that it is set in advance. Energy totals come out about 2 to
5 times too wide. ComStock energy per floor area **by building use** is sound and can be published.

## 1. Are counts and floor area random? (question 3; the main finding)

**ResStock [M].** Every row in all five states has the same weight, 253.9036727, which is also the only value NREL's
dictionary lists. A state's unit total is that constant times its number of rows. The method keeps it fixed, correctly.

**ComStock [M].** Rows were grouped by tract, NREL building type and size bin (91,095 cells).

- The commonest cell has exactly 3 models (24,821 cells).
- In the 20,328 of these whose models differ in floor area, `weight x floor area` is identical for all three models in
  **98.9%**. The weight itself is identical in **0%**.
- Larger cells look like several such sets of three added together.

**What this means [I, high confidence].** Floor area is allocated to each tract, type and size bin first, and shared equally
among the models chosen for it. The weight is that area divided by the model's own floor area. So floor area is fixed and
the building count is a by-product of which models were chosen. Whether the areas equal an outside source, and how the
three models are picked, is `[verify]`: the dictionaries describe `weight`, `in.sampling_region_id` and `in.size_bin_id` in
one line each and say nothing about calibration.

**Effect on the ranges [M, given that reading].** "Now" is the method as decided. "Area held" resamples models within
sampling region, type and size bin, then scales each such stratum back to its own floor area. Half-widths in %, all buildings:

| Place | Count now / held | Floor area now / held | Electricity now / held | Gas now / held |
|---|---|---|---|---|
| DC | 15.5 / 11.3 | 11.9 / 0 | **11.9 / 3.4** | 14.0 / 7.3 |
| PA | 9.4 / 6.8 | 4.5 / 0 | **5.1 / 1.9** | 8.1 / 4.4 |
| OH | 14.3 / 10.4 | 7.4 / 0 | **6.5 / 2.5** | 8.6 / 3.7 |
| Philadelphia | 20.4 / 15.3 | 9.0 / 0 | **12.6 / 3.8** | 15.8 / 6.9 |
| Richmond | 23.2 / 17.1 | 7.9 / 0 | **7.6 / 2.6** | 11.0 / 6.1 |
| Alexandria | 14.9 / 10.8 | 9.3 / 0 | **10.9 / 2.8** | 18.8 / 7.2 |
| Cuyahoga | 18.6 / 14.3 | 8.0 / 0 | **6.6 / 2.6** | 8.7 / 4.1 |

DC electricity by use, now / held: office 17.6 / 5.0, retail 24.5 / 11.7, warehouse 26.3 / 8.3, health care 38.8 / 6.0.

**Independent check by simulation [M].** Each model's allocated floor area was kept and the model filling it was redrawn
from the region's pool of that type and size bin (400 redraws; DC, PA and the four cities; 48 use groups and 6 totals).
This assumes the choice within a bin does not depend on energy use.

| Figure, by building use | Coverage of the published range (median, by number of models) | Published width / true spread |
|---|---|---|
| Electricity total | 100% | 1.7 to 6.2, typically 3 to 5 |
| Floor area | 100% (true spread is zero) | cannot be stated |
| Building count | 94 to 100% (lowest single group 84%) | 1.0 to 2.9 |
| Gas total | 88 to 99% (lowest 81%) | 0.9 to 2.8 |
| Electricity per ft2 | 83 to 92% (lowest 76%) | about 1 |
| Gas per ft2 | 81 to 90% (lowest 78%) | about 1 |

- **By building use, energy per floor area already gives the right answer.** Its half-width (DC office 5.2%) is nearly
  that of the area-held total (5.0%).
- For **all buildings together** it is still too wide (PA 3.7% against 1.9%), because the mix of types also moves.
- For groups by **heating fuel**, holding area changes less (PA gas-heated electricity 8 / 5, DC propane 55 / 59): fuel
  belongs to the model, so the area of a fuel does vary.
- The decision log says resampling rows understates DC electricity (4.5% against 11.8%). Its reason, that rows are not
  independent, is right. But with floor area held, the correct figure is about 3.4%.

## 2. Coverage if models and weights were independent draws (question 1)

This is the assumption behind the published method. Each real state table served as the population: models were summed over
their rows, n were drawn with replacement, and the method applied (1,000 samples per case, 500 resamples each). Section 1
shows that the assumption is wrong for ComStock totals, so read this as a test of the arithmetic, not of ComStock's design.

Coverage in % of a nominal 90% range, whole-stock figures. ComStock is the span over DC, OH and PA; ResStock over OH and PA.

| Models | ComStock count | ComStock floor area | ComStock electricity | ComStock gas | ComStock mean electricity per building | ComStock electricity per ft2 | ResStock electricity | ResStock gas | ResStock electricity per ft2 |
|---|---|---|---|---|---|---|---|---|---|
| 30 | 55-72 | 72-79 | 73-78 | 68-75 | 60-83 | 78-84 | 85 | 87-88 | 86-87 |
| 50 | 65-73 | 77-82 | 78-80 | 73-79 | 65-83 | 79-86 | 86-87 | 86-90 | 87-88 |
| 100 | 68-78 | 82-85 | 80-86 | 79-83 | 68-86 | 81-85 | 86-89 | 88-89 | 87-88 |
| 300 | 80-81 | 86-88 | 85-87 | 85-87 | 80-87 | 87-89 | 88 | 90-91 | 89-90 |
| 1,000 | 86 | 88-89 | 86-89 | 87-89 | 87-89 | 89-91 | 90 | 90-91 | 88-89 |

- **Shares** (within groups of 50 / 100 / 300 models): ComStock 77-88 / 80-89 / 86-89; ResStock 88-91 / 88-90 / 90-91.
- **ResStock is sound from 30 models**, apart from rare-fuel gas: 79-83% for gas totals at 50 models among fuel-oil, propane and electric homes.
- **Why ComStock falls short:** a few models carry very large weights. A small sample usually misses them, so the figure is
  too low and the range too narrow. At 30 models the range lay below the truth in 36% of samples for counts, above it in 1%.
- The comment in `summary.py` (76 to 87% at 30 models) covers electricity totals and means only. Counts are worse.

## 3. Unequal weights and the threshold (question 2)

Models and effective models, ComStock [M]:

| Place | Models | Effective: count | Floor area | Electricity | Gas |
|---|---|---|---|---|---|
| DC | 1,662 | 111 | 165 | 177 | 128 |
| MD | 1,839 | 131 | 535 | 803 | 380 |
| PA | 4,276 | 288 | 967 | 818 | 383 |
| VA | 2,176 | 108 | 786 | 819 | 390 |
| OH | 3,571 | 119 | 438 | 562 | 335 |
| Philadelphia | 1,753 | 65 | 287 | 153 | 103 |
| Richmond | 1,410 | 50 | 337 | 347 | 194 |
| Alexandria | 1,101 | 104 | 237 | 198 | 71 |
| Cuyahoga | 1,655 | 68 | 328 | 438 | 296 |

Warehouse counts are the worst: 7 effective of 125 models in DC, 9 of 155 in Richmond, 12 of 196 in Philadelphia. One
model is 29% of all DC warehouses. DC retail: 14 of 252.

**Should the threshold use effective models?** The evidence is mixed:

- **Across** sampling situations it predicts well. ComStock cases with typically 5 or fewer effective models covered 74% on
  average, 10 to 15 covered 83%, over 30 covered 87 to 89%.
- **Within** one sample, which is all a user has, it hardly does: 84.6% coverage at 15 or more against 82.5% below. A sample
  that has caught the heavy model shows few effective models *and* a suitably wide range; one that missed it looks fine.
- With floor area fixed (section 1), low effective numbers do not make count and total ranges too narrow.

**Recommended rule**

1. Withhold below **30 distinct models**, as now, for both products.
2. From 30 models, **show the range but mark it** when effective models are **below 15** for the top *or* the bottom of
   the figure's division: "carried by few models".

If the owner prefers to withhold in case 2, this is the share of figures by building use and heating fuel without a range:

| ComStock | Under 30 models (now) | Added by effective < 10 | < 15 | < 20 | < 30 |
|---|---|---|---|---|---|
| DC | 0% | 15% | **26%** | 30% | 47% |
| MD | 0% | 5% | **7%** | 14% | 27% |
| Philadelphia | 0% | 7% | **20%** | 26% | 48% |
| Richmond | 0% | 11% | **20%** | 26% | 50% |
| Alexandria | 31% | 6% | **10%** | 13% | 23% |
| Cuyahoga | 15% | 2% | **6%** | 17% | 33% |

At 15 it catches these (in the places below, ResStock adds only gas figures: MD mobile homes, propane, wood and other; Richmond attached homes):

| Place | Count, share and per-building means | Gas figures | Nearly everything |
|---|---|---|---|
| DC | warehouse, retail, fuel oil | grocery, health care, district heating, fuel oil | propane |
| MD | none | grocery, propane, district heating | none |
| Philadelphia | warehouse, fuel oil | health care, district heating, fuel oil | propane |
| Richmond | warehouse, lodging, fuel oil | grocery, propane, district heating, fuel oil | none |
| Alexandria | warehouse | school, warehouse, district heating | none |
| Cuyahoga | warehouse | district heating | none |

**Defect.** `effective_models` for a mean or a figure per floor area looks only at the top of the division. DC warehouse
electricity per building is reported as 37 effective models; the count it is divided by has 7. Pinned by a failing test.

## 4. What the repeats mean (question 4)

- **Within one state, resampling whole models handles the repeats [M].** No model appears twice in a tract, and its simulated
  result, floor area and type are the same in every row (0 of 11,872 models differ).
- **DC and Virginia share their models [M].** 1,652 of DC's 1,662 models are also Virginia's: both are sampling region 9.
  MD (25), PA (29, 30) and OH (17, 19) share none of theirs with the other states on disk.
- **Comparisons between places that share models are not independent [M].** Resampled together, DC and VA correlate 0.86 for
  counts and 0.46 for electricity per ft2. Treating two published ranges as independent overstates the uncertainty of the
  DC-VA difference in electricity per ft2 by about a third (0.70 against 0.52). Richmond and Alexandria share 941 models.
- **Adding states works only if tables are joined before summarising,** so that a shared `bldg_id` is drawn once. The command
  handles one state at a time. Adding two states' printed ranges is wrong in either direction.
- **ResStock:** no `bldg_id` recurs in the five states (69,391 rows). No sign of units sharing a building was found, but no
  field identifies the physical building. Whether NREL fixes shares by quota is `[verify]`; if so, ResStock ranges for
  shares and group counts are somewhat too wide.

## 5. Small areas (question 5)

Half-widths in % from `summarize` on the county's rows. "--" is withheld.

| Place, product | Models | Count | Electricity | Gas | Electricity per ft2 |
|---|---|---|---|---|---|
| Philadelphia, ComStock | 1,753 | 21 | 12 | 16 | 8 |
| Richmond, ComStock | 1,410 | 22 | 8 | 11 | 5 |
| Alexandria, ComStock | 1,101 | 15 | 10 | 19 | 5 |
| Cuyahoga, ComStock | 1,655 | 20 | 7 | 9 | 5 |
| Philadelphia, ResStock | 2,754 | 0 | 2 | 3 | 3 |
| Richmond, ResStock | 410 | 0 | 6 | 14 | 6 |
| Alexandria, ResStock | 308 | 0 | 6 | 15 | 8 |
| Cuyahoga, ResStock | 2,537 | 0 | 3 | 3 | 3 |

ComStock electricity totals by group:

| Group | Philadelphia | Richmond | Alexandria | Cuyahoga |
|---|---|---|---|---|
| office | 14 | 14 | 13 | 11 |
| retail | 20 | 19 | 19 | 20 |
| grocery | 30 | 31 | -- | 36 |
| school | 16 | 18 | 26 | 15 |
| warehouse | 23 | 22 | 29 | 24 |
| health_care | 37 | 38 | -- | 26 |
| lodging | 22 | 24 | 26 | 18 |
| food_service | 23 | 19 | 20 | 27 |
| heated by electricity | 11 | 13 | 15 | 12 |
| heated by natural gas | 17 | 11 | 16 | 8 |
| district heating | 34 | 33 | 35 | 33 |
| fuel oil | 24 | 34 | -- | -- |
| propane | 47 | 34 | -- | -- |

ResStock electricity totals by group (models in brackets):

| Group | Philadelphia | Richmond | Alexandria | Cuyahoga |
|---|---|---|---|---|
| single_family_detached | 13 (220) | 11 (201) | 26 (41) | 4 (1,494) |
| single_family_attached | 4 (1,610) | 34 (30) | 22 (65) | 16 (132) |
| multifamily_2_to_4 | 10 (394) | 30 (45) | -- (13) | 11 (317) |
| multifamily_5_plus | 8 (522) | 14 (131) | 9 (189) | 8 (580) |
| mobile_home | -- (8) | -- (3) | none | -- (14) |
| heated by electricity | 8 (567) | 11 (224) | 13 (150) | 11 (370) |
| heated by natural gas | 3 (2,050) | 13 (159) | 12 (154) | 2 (2,133) |
| fuel_oil | 17 (113) | -- (24) | -- (1) | none |

All other ResStock heating fuels in the four places are withheld.

**Is a county subset a valid sample of the place?**

- **ComStock [M]: it is the region's models given the city's floor area.** The share of floor area simulated in the county
  itself is 30% in Philadelphia, 11% in Cuyahoga, 4% in Richmond and 2% in Alexandria. Richmond's comes 46% from Virginia, 32%
  from North Carolina, 16% from DC and 6% from Georgia. The dictionary says the weather file is "based on where the model
  was simulated". City differences therefore reflect building mix, not local construction or weather. No range shows this.
- **ResStock [M]: rows carry a county tag and are counted at a fixed 253.9 units each.** A city's unit total is just its
  number of rows. The tool prints a range of no width, yet if row counts were random draws within the state, sampling alone
  would move them by 2.9% (Philadelphia), 8.0% (Richmond), 9.3% (Alexandria) and 3.1% (Cuyahoga). If NREL fixes counts by
  county the error is only rounding `[verify]`. Until settled, take city unit counts from the census.
- **Boundaries [M]:** `in.city` gives Cleveland 868 rows (220,388 units) against 2,537 for Cuyahoga County. NREL's
  ComStock dictionary lists no city field, so the two products do not describe the same Cleveland unless tracts are selected.

## 6. Reading the printed output (question 6)

| What is printed | How it will be misread | Exact replacement |
|---|---|---|
| Column "5th to 95th" | Not understood; explained only at the bottom | "range (sampling only)" |
| "They cover sampling only: not errors in the models, in the weights or in the data behind them." | As "the uncertainty" | "These ranges answer one question: how much could the figure move if NREL had happened to draw other models? They leave out errors in the models, the weights and the source data, which may be larger. Do not read them as the accuracy of the figure." |
| Nothing said for ComStock totals | 12% taken as real sampling error | "ComStock: NREL's files show floor area set by tract, building type and size, not left to chance. Ranges for floor area and energy totals are therefore too wide, often by 2 to 5 times. Use energy per ft2 by building use for the sampling range." |
| `319,665 to 319,665 (+0.0%/+0.0%)` | "Known exactly" | "fixed by NREL's weights (no sampling range)" |
| Note: "Its range has no width by construction; that does not mean the count is certain." | Misses that a city's row count may itself be chance | Add: "For part of a state, the number of models that fall in it may also vary; this is not shown." |
| Share of all: "1 to 1" | Noise | leave empty |
| "too few models" | "Bad data", or few buildings | "no range: fewer than 30 models" |
| "effective models" | Unexplained, and shown for the total only while means and ft2 figures stand beside it | "models carrying the total", plus the note "If this is far below models, a few models carry the figure." |
| "rows" before "models" | 19,216 rows read as sample size | drop from print, keep in the file |
| "estimated rows 0" beside "floor_area is a representative value" | Contradiction | "rows with filled-in values" |

## 7. Percentile ranges against alternatives (question 7)

Coverage in %, averaged over all figures and populations of section 2 [M]:

| Models | ComStock percentile | basic | BCa | t on log scale | ResStock percentile | basic | BCa | t on log scale |
|---|---|---|---|---|---|---|---|---|
| 30 | 75.2 | 68.8 | 74.5 | 73.0 | 86.2 | 85.5 | 86.3 | 88.7 |
| 50 | 80.9 | 77.4 | 81.2 | 80.5 | 86.6 | 85.8 | 87.0 | 88.3 |
| 100 | 83.6 | 81.6 | 83.7 | 83.7 | 87.8 | 87.1 | 88.2 | 89.1 |
| 300 | 87.0 | 85.9 | 87.0 | 87.4 | 89.5 | 89.2 | 89.5 | 90.1 |
| 1,000 | 88.4 | 87.6 | 88.2 | 88.7 | 89.8 | 89.7 | 89.6 | 90.2 |

For totals alone the best alternative gains up to 3 points at 30 models and 1.4 at 100. **Not material; keep percentiles.**
What is resampled matters far more than how the range is read off.

## Recommendations, ranked by effect on published numbers

1. **Changes the numbers (needs the owner).** For ComStock, resample within sampling region, building type and size bin, and
   hold each stratum's floor area. Electricity ranges shrink about 2.5 to 4 times; floor area gets no sampling range. The
   stock table lacks the three NREL fields this needs. Settle the `[verify]` on NREL's weighting first. Narrower ranges raise
   the risk of being read as accuracy, so change them together with recommendation 3.
2. **Changes which ranges are shown.** Until then, show no range on ComStock floor-area and energy totals.
   Show the range on energy per floor area by building use, and the note in section 6.
3. **Wording only.** The replacements in section 6, first the sampling-only note and the zero-width count.
4. **Changes which ranges are shown.** Keep 30 models; mark figures below 15 effective models, top or bottom (section 3).
5. **Wording only.** On any county or city ComStock report: "Regional models weighted to this place's floor area; not
   simulated for local weather or construction."
6. **Changes the numbers (needs the owner).** Take city dwelling-unit totals from the census, not from ResStock row counts.
7. **No change.** Keep the percentile range and whole-model draws; both are right for ResStock.

## Not verified

- NREL's method: whether ComStock floor areas match an outside source, how the three models per allocation are chosen, and
  whether ResStock uses quotas by county or housing characteristic.
- Section 1's widths depend on models within a bin being chosen without regard to energy use.
- Nothing here tests accuracy against measured energy or outside totals (S1-6).

## How the numbers were produced

`uv run python -m microgrid.stock --product comstock --release 2025_release_3 --weather amy2018 --state DC --data-root
/home/user/microgrid-data --by building_use`, and the same for ResStock with `--by heating_fuel`, gave the printed output.
Stock tables came from `build_stock_table`; section 5 from `summarize(table[table.location_county == code], ...)`. The NREL
fields not in the ontology were read directly from the Parquet files. The other scripts were scratch and are not in the
repository. The two that carry the main finding, for one state's raw ComStock rows `d`:

```python
# Is floor area the allocated quantity?
d["area"] = (d["weight"] * d["in.sqft..ft2"]).map(lambda x: float(f"{x:.8g}"))
cell = d.groupby(["in.nhgis_tract_gisjoin", "in.comstock_building_type", "in.size_bin_id"])
c = cell.agg(n=("area", "size"), areas=("area", "nunique"), sizes=("in.sqft..ft2", "nunique"))
c = c[(c.n == 3) & (c.sizes > 1)]
print(len(c), (c.areas == 1).mean())  # five states together: 20328, 0.9892

# One stratum (region, type, size bin): S holds per-model sums of weight, area, electricity, gas.
draws = S[rng.integers(0, len(S), (2000, len(S)))].sum(axis=1)
held = draws * (S[:, 1].sum() / draws[:, 1])[:, None]  # add these up over all strata
```

Tests: `tests/stock/test_qa_stat_ranges.py` has 3 tests; 2 pass and 1 fails on the `effective_models` defect.
