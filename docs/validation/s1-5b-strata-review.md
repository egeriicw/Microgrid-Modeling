# S1-5b review: ComStock ranges within NREL's allocation

Independent review, 2026-12-24, of merge `c17fd0b`. Data: ComStock 2025 release 3 and ResStock 2025 release 1 for DC, MD,
PA, VA and OH. It reports; it changes no method and no engine code. **[M]** measured on the files, **[S]** simulated,
**[N]** read in NREL's published code, **[I]** inferred.

**Terms.** *Half-width*: half the distance from the 5th to the 95th percentile, in % of the figure. *Coverage*: how often a
range that claims 90% holds the true value. *Pool*: the models that could have been drawn for the same place in the stock.

## Verdict: pass with conditions

The code does exactly what the owner decided, and the ranges are no longer grossly too wide. They err on the wide side.

| Figure | Publish the range? |
|---|---|
| Electricity and gas totals and per ft2, all buildings and by building use | **Yes** (coverage 81 to 100%) |
| Number of buildings, kWh per building, share of buildings | **Yes, except retail and lodging**, which need a "too narrow" mark (coverage down to 66%) |
| Anything by heating fuel or heating system | **Only with a printed "too wide" note** (defect 3). Totals and floor area are typically 1.3 to 3 times too wide |
| A subset by a property of the model (vintage, fuel, heating system) | **No**, until defect 1 is fixed |
| ResStock | **Yes**, unchanged |

## Defects

| # | Severity | Defect | Test (fails now) |
|---|---|---|---|
| 1 | **High** | `StockTable.subset` by a property of the model forms strata after the other models are gone, then holds that property's floor area and prints "fixed by NREL's allocation". False: a vintage comes with the drawn model. DC buildings from before 1960, electricity: 24% with `by=["vintage"]`, 7% as a subset; PA 7% and 3%. The docstring of `subset` uses a vintage as its example. Python only: the command filters by county, which is safe | `test_a_subset_by_a_property_of_the_model_does_not_claim_a_fixed_floor_area`, `test_a_group_has_the_same_range_as_a_subset_and_in_a_breakdown` |
| 2 | Medium | The note that models are regional is printed for a county only. Share of floor area simulated in the state itself: DC 41%, VA 48%, OH 49%, PA 69%, MD 100% | `test_a_whole_state_also_says_that_models_are_regional` |
| 3 | Medium | A breakdown by heating fuel does not say that its ranges are too wide; only the reference page does | `test_a_breakdown_by_heating_fuel_warns_that_its_ranges_are_too_wide` |

All are in `tests/stock/test_qa_strata_defects.py`. `test_qa_strata_coverage.py` adds passing tests for behaviour not yet pinned.

## 1. Does the code do what the method says? Yes

- **Literal version [M].** Written from the description: draw models by name within a pool, then fill each tract, type and
  size with its own floor area. DC and Philadelphia, by building use and by heating fuel; all eight figures checked. With the same
  seed the ends agree to 2 parts in 10^15. With other seeds they differ by at most 2% of the figure by use, and 10% for rare fuels.
- **Floor area** is constant in every resample for all buildings and all 8 uses (spread 2 in 10^15). By fuel it varies, as decided.
- **Point figures** equal the plain weighted sum (2 in 10^15).
- **ResStock**, DC: equal to a literal whole-model resampling (7 in 10^16).
- **Strata never exchange models**: follows from the match, and is pinned by an existing test.

## 2. Is the allocation real? Yes, and NREL's code explains it

**The claim as documented is true of small cells only [M].** One constant `weight x floor area` per tract, type and size:

| | DC | MD | PA | VA | OH |
|---|---|---|---|---|---|
| Cells with exactly 3 models | 99.4% | 98.3% | 98.8% | 99.5% | 99.0% |
| All cells | 33% | 30% | 33% | 33% | 26% |
| Floor area in such cells | 7% | 13% | 22% | 19% | 16% |

**Why [N].** NREL's `comstock_apportionment.py` and `comstock.py` (github.com/NREL/ComStock, `main`, read 2026-12-24):

1. The stock is a list of **buildings**, each with a tract, type, size bin and floor area.
2. Each building is copied three times. Each copy draws a **heating fuel** (chances by county and building type), then an
   **HVAC system** (chances by type, size bin, fuel and census division).
3. Each copy draws one model at random from those with the same region, type, size bin, **fuel and HVAC system**.
4. The weight is the building's floor area, divided by the model's floor area and by 3. A national factor per type follows.

So a cell with several buildings holds several sets of three, and a model drawn twice carries a sum. **The files agree [M]:** cells
of 4 to 6 models split into one or two sets of three, repeats included, in 71 to 96% of cases (DC, PA, OH). With random
areas: 0%.

**Does this bias the range? No.** A cell's floor area is still set in advance, and the code uses each model's summed area.

## 3. Coverage [S]

**Simulation.** I followed steps 1 to 4. For every pool of region, type, size, fuel and HVAC system, as many new models as NREL has
were drawn with replacement from the real ones. Each row was then given a model at random, and the shipped method applied (1,000
repeats, 500 resamples). Two versions: **A** keeps each row's fuel and system; **B** draws them again, with chances
estimated from the files. Assumptions: the real models are the whole population; a row is one copy of a building (halving every row changes
whole-place coverage by at most 3 points in version A); failed models and the national factor are ignored. Simulation error is about 1 point.

Coverage in %, nominal 90, **all buildings**, versions A / B:

| Place | Electricity total and per ft2 | Gas total and per ft2 | Count | kWh per building | Electricity half-width: printed / true (B) |
|---|---|---|---|---|---|
| DC | 94 / 93 | 98 / 97 | 88 / 88 | 88 / 88 | 3.3 / 3.0 |
| MD | 95 / 96 | 98 / 98 | 89 / 88 | 88 / 89 | 1.6 / 1.3 |
| PA | 91 / 90 | 94 / 92 | 90 / 90 | 90 / 91 | 1.7 / 1.7 |
| VA | 93 / 94 | 98 / 98 | 88 / 89 | 88 / 88 | 1.6 / 1.3 |
| OH | 91 / 91 | 93 / 95 | 89 / 89 | 89 / 89 | 2.1 / 2.1 |
| Philadelphia | 90 / 90 | 91 / 90 | 90 / 88 | 88 / 88 | 4.0 / 4.0 |
| Richmond | 91 / 92 | 96 / 93 | 86 / 87 | 86 / 87 | 2.3 / 2.2 |
| Alexandria | 93 / 89 | 92 / 87 | 87 / 86 | 87 / 88 | 2.7 / 2.7 |
| Cuyahoga | 93 / 93 | 92 / 92 | 88 / 87 | 90 / 87 | 2.4 / 2.2 |

**By group** (at least 30 models), median and lowest single group:

| Figure | By use, A and B together | By fuel, A | By fuel, B | By fuel: printed / true width, A and B |
|---|---|---|---|---|
| Electricity total | 93, lowest 81 | 100, 92 | 99, 84 | 3.2 and 1.7 |
| Gas total | 94, lowest 83 | 99, 73 | 95, 59 | 1.6 and 1.2 |
| Electricity per ft2 | 93, lowest 81 | 97, 88 | 94, 86 | 1.4 and 1.2 |
| Gas per ft2 | 94, lowest 83 | 98, 73 | 95, 64 | 1.5 and 1.1 |
| Count | 88, lowest **66** | 98, 87 | 96, 87 | 1.5 and 1.3 |
| kWh per building | 89, lowest **70** | 96, 87 | 94, 85 | 1.4 and 1.2 |
| Floor area | fixed | true spread zero | 100, 83 | A: cannot be stated; B: 2.5 |

- **Materially below 90%:** counts of retail (DC 66, Alexandria 75, Richmond 77) and lodging (Alexandria 77, OH 78). The range lies too low:
  a few small models stand for very many buildings and are easily missed. Also gas use of buildings heated by propane or district
  heat (Richmond 59, VA 71, DC 76).
- **Materially above:** everything by fuel, and gas for DC, MD and VA.

## 4. Heating fuel

**The claim is right, but fuel is only half of it [M].** How unevenly the models of a pool are used, in rows (1 = chance):

| Pool | DC | MD | PA | VA | OH |
|---|---|---|---|---|---|
| Region, type, size (now) | 5.4 | 38 | 49 | 42 | 115 |
| + heating fuel | 2.8 | 18 | 17 | 22 | 24 |
| + heating fuel + HVAC system | **0.6** | **0.8** | **0.8** | **0.8** | **0.8** |
| Now + vintage (a control) | 5.3 | 39 | 48 | 43 | 113 |

Fuel removes half to four fifths. Fuel and system together remove all of it, and 832 of the 1,064 such pools hold exactly 12
models. That is NREL's real pool, as its code says.

**Half-widths in %, printed method / with fuel in the strata / with fuel and HVAC system [M]:**

| Group | DC electricity | DC floor area | PA electricity | PA floor area | Philadelphia electricity | Philadelphia floor area |
|---|---|---|---|---|---|---|
| All buildings | 3.5 / 3.1 / 3.0 | 0 / 0 / 0 | 1.9 / 1.7 / 1.6 | 0 / 0 / 0 | 3.8 / 3.8 / 3.7 | 0 / 0 / 0 |
| Fuel: electricity | 17 / 5 / 5 | 17 / 0 / 0 | 6 / 2 / 1 | 7 / 0 / 0 | 12 / 2 / 2 | 14 / 0 / 0 |
| natural gas | 12 / 4 / 3 | 13 / 0 / 0 | 5 / 3 / 2 | 4 / 0 / 0 | 7 / 5 / 5 | 4 / 0 / 0 |
| district heating | 29 / 10 / 9 | 27 / 0 / 0 | 24 / 11 / 11 | 18 / 0 / 0 | 33 / 11 / 11 | 24 / 0 / 0 |
| fuel oil | 36 / 15 / 15 | 34 / 0 / 0 | 13 / 3 / 3 | 12 / 0 / 0 | 28 / 5 / 4 | 26 / 0 / 0 |
| propane | 61 / 11 / 10 | 55 / 0 / 0 | 18 / 5 / 5 | 17 / 0 / 0 | 50 / 6 / 6 | 50 / 0 / 0 |
| System: boiler | 17 / 6 / 4 | 18 / 5 / 0 | 7 / 4 / 4 | 5 / 4 / 0 | 13 / 8 / 8 | 9 / 5 / 0 |
| electric resistance | 17 / 6 / 6 | 18 / 1 / 0 | 7 / 3 / 2 | 8 / 2 / 0 | 13 / 3 / 3 | 15 / 2 / 0 |
| furnace | 9 / 7 / 7 | 6 / 5 / 0 | 4 / 3 / 2 | 4 / 3 / 0 | 6 / 6 / 5 | 6 / 4 / 0 |
| heat pump | 22 / 23 / 5 | 27 / 27 / 0 | 10 / 10 / 3 | 10 / 9 / 0 | 21 / 20 / 4 | 28 / 27 / 0 |

**Would adding fuel understate? Yes, for the fuel breakdown itself.** It fixes a fuel's floor area exactly, but NREL drew each
building's fuel by chance. If that draw is repeated (B), the area of a fuel moves by about 6% (states) and 11% (cities), and
electricity totals by fuel are covered in only:

| Strata | States, median (lowest) | Cities, median (lowest) |
|---|---|---|
| Now | 100% (92) | 97% (84) |
| + fuel | **75% (23)** | **51% (15)** |
| + fuel + HVAC system | 72% (24) | 47% (14) |

If NREL's draw of fuels counts as given (A; its code uses a fixed seed), adding fuel is right: 88 and 86%. For everything
else the gain is small: electricity of all buildings is 3 to 17% narrower and gas 7 to 37%, and coverage falls to 76 to 92%.

**Recommendation**

1. **Wording only.** Do not add `in.heating_fuel` to the strata now. Keep the wide ranges and print the note of section 7.
   Too wide is the safer error, and one breakdown would otherwise claim certainty that is not there.
2. **Changes the numbers (needs the owner).** To narrow them properly, copy NREL: draw each row's fuel and HVAC system again from
   chances per county and type, and models from the full pool. NREL's own tables of chances would be needed `[verify: public?]`.
   Adding fuel without HVAC system is a half measure: heat pumps stay as they are.

## 5. Small strata

**With the strata as they are, almost nothing rests on them [M].** Share of floor area / electricity / gas in %:

| | 1 model | 2 models | 3 models |
|---|---|---|---|
| All five states, Philadelphia, Richmond, Cuyahoga | 0.0 | 0.0 | 0.0 |
| Alexandria | 0.0 | 0.0 | **4.5 / 8.1 / 15.4** |

PA and OH have one single-model stratum each, of negligible size. So counting single models is enough today, except in small places.
With fuel in the strata it would not be: single models would carry 24% of propane floor area in Philadelphia, and up to 58% of
propane gas in Richmond.

**Proposed rule (changes which ranges are shown).** A stratum of n models shows only (n - 1)/n of its variation: a range of
nothing, 71% and 82% of the right width for 1, 2 and 3. So add up

> S = share on strata of 1 + 1/2 of the share on strata of 2 + 1/3 of the share on strata of 3

and mark a figure "too narrow" when **S exceeds 10%**. The range is then about 1 - sqrt(1 - S) too narrow: 5% at the limit, as now.

- Today it marks **none** of 111 groups (nine places, by use and by fuel, at least 30 models). The nearest is gas in Alexandria's
  gas-heated buildings, at 6%.
- With fuel in the strata it would mark 12 of the 111 groups for some figure, all of them propane, fuel oil or district heating.
- The rule does not catch retail and lodging counts, whose strata are large. **Mark those by name, or mark a count when it has fewer
  than 30 effective models** (changes which ranges are shown; that limit was not tuned here).

## 6. Subsets

- **County [M].** Strata form correctly: the literal version matches for Philadelphia. The regional note appears.
- **Is a county's range meaningful? Yes, for one narrow question:** how far would the figure move with other regional models? Coverage
  for the four cities is 86 to 96% for all buildings. It cannot show that the models are not local: the share simulated in the county
  itself is 29% (Philadelphia), 11% (Cuyahoga), 4% (Richmond) and 2% (Alexandria).
- **Property of the model:** defect 1. Either form the strata from the whole table and treat the subset as a group, or refuse a range.

## 7. Presentation: exact replacements (wording only)

| Now | Problem | Replacement |
|---|---|---|
| "ComStock: NREL's files show floor area set in advance ... only through the mix of model sizes." | "Stratum" and "mix of model sizes" are not plain. A count with a range beside a fixed floor area looks like a contradiction | "ComStock: NREL starts from the floor area of the buildings in each census tract and fills it with models of the same region, building type and size. So floor area does not depend on which models were drawn and has no sampling range; it can still be wrong. The number of buildings does depend on it: the same floor area is many small buildings or a few large ones." |
| "0% of floor area rests on strata with one model; its sampling variation is not captured. The same holds for 0% of annual_energy.electricity.total." | Reads like a fault when nothing is wrong | At 0%, print nothing. Otherwise: "x% of floor area and y% of electricity comes from groups with a single model. The ranges leave out its variation, so they are somewhat too narrow." |
| Nothing, by heating fuel or system | Defect 3 | "Ranges by heating fuel or heating system are too wide, often by 1.5 to 3 times: NREL set the chance of each fuel by county, and this method does not know that." |
| "Regional models weighted to this place's floor area; not simulated for local weather or construction." (county only) | Defect 2 | For every ComStock summary: "Models come from a region that can be larger than this place, and many were simulated elsewhere. They are weighted to this place's floor area, not simulated for local weather or construction." |
| "no range: floor_area or NREL's allocation is not in the table" | Also shown when one row has a gap | "no range: floor area or NREL's sampling fields are missing in some rows" |
| "undefined in some resamples" | Not understood | "no range: it cannot be worked out in every repeat" |

In `docs/reference/stock-ranges.md`:

- Replace "It then chose models to fill that floor area, usually three, which share it equally" with "It then filled each building's
  floor area with three models, a third each, drawn from a pool. An allocation with several buildings holds several such sets."
- Under "Known limits", replace "NREL's method is read from its files, not from its documentation" with "NREL's method is read from its
  published code and agrees with its files. NREL's pool also separates heating fuel and HVAC system; this method does not."

## 8. Robustness

| Case | Result |
|---|---|
| Gap in `floor_area` | Figures without ranges, and a note. Right |
| Missing NREL field | Same. A gap in a present field is refused. Right |
| Model in two strata | Refused. Right |
| Zero floor area with buildings | No range for any figure its stratum touches, all buildings included; value kept. Right |
| Infinite or negative floor area | Refused. Right |
| Stratum with one model | Adds no variation, share reported. Right |
| Allocation with one model in a larger stratum | Varies. Right |
| Row order (all of Virginia) | Same to 1 in 10^11 |
| Threads, seed | Existing tests pass. The electricity ends move by 0.03% between seeds (Virginia) |
| Speed, Virginia, 188,132 rows | 0.6 s to summarise; 29 s for the whole command, nearly all of it reading files |
| Region given as both `9` and `9.0` in one object column | Splits a stratum silently. Not possible from NREL's files; ignore |

## Not verified

- That release 3 was made with the code now on NREL's `main`. The files agree with it in every respect tested.
- NREL's real chances for fuel and system: version B estimates them from the files, which is least certain for rare fuels in cities.
- The number of building copies behind each row. With every row halved, version B gave 78% (DC and MD) and 58% (cities) in place of 72% and
  51% for strata with fuel. The conclusion stands.
- Models that NREL never drew for these five states are unknown, so some pools may be larger than counted.
- Accuracy against measured energy. Nothing here tests it.
