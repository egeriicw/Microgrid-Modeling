# Independent review of the stage 2 design

Reviewed: `docs/stage-2-design.md` at commit `d13052e` (draft for owner approval), with the trial scripts in
`docs/validation/s2-design-trials/`. Reviewer: validation-scientist, 2026-12-27/28. The design was not edited.

**How it was checked.** The stock tables were rebuilt from the data root. The matching trial, the weights, the peak
trial and the vacancy figures were then written again from the design's text. The author's scripts were read only for
errors. Homes and commercial, Washington and Philadelphia throughout; Richmond, Alexandria, Cuyahoga County and Maryland
where named. Everything below compares models with models: **nothing here says how close stage 2 is to real buildings.**

## 1. Verdict

**Approve with named changes.** The method is sound and the main tables reproduce. Four things must be corrected before
the owner decides, because the owner would otherwise decide on a wrong statement (H1 to H4). The rest can be settled in
the builders' briefs.

## 2. Findings

### High: correct before the owner decides

**H1. The vacancy rule does not remove any of the gap to utility sales** (9.4, risk table 16.1, S2-8). The design says
the rule "already removes part of it". Stage 1's totals already contain the empty homes at their low use. Matching to
lived-in models and then applying the factor only gets back to the same total:

| | Stage 1 total | Lived-in models x factor | Lived-in models, no factor |
|---|---|---|---|
| DC homes, electricity | 2.943 TWh | 2.943 TWh | +7.7% |
| Philadelphia | 5.448 | 5.448 | +9.6% |
| Cuyahoga County | 5.673 | 5.673 | +9.4% |
| Maryland | 34.324 | 34.324 | +7.6% |

So the 1.12 to 1.22 ratio stands in full after rule 8.3. There is no double counting with decision 11, but also no
relief from it. Decision 8 is still right: without it stage 2 would be 8 to 10% above stage 1.

**H2. The range for described communities and census-tract communities is far too narrow when they are small** (7.1, 7.4
step 5). These always use the group method, whatever their size, and its range leaves out the chance element of
single buildings. Test: 100 buildings taken from one random half of a place's models, matched to the other half, parcel
details, 60 repeats.

| 100 buildings | Building by building: range held the truth | By group, as designed |
|---|---|---|
| DC homes | 87% (plus or minus 9%) | **50%** (4%) |
| Philadelphia homes | 92% (9%) | **53%** (3%) |
| DC commercial | 85% (11%) | **50%** (5%) |
| Philadelphia commercial | 85% (17%) | **38%** (7%) |

The design's own example, 300 rowhouses and 40 shops, falls here. Remedy: always add the per-building part. It needs no
draw per building: it is the sum of each building's variance over its candidates. This also removes the step in the range
at the switch.

**H3. "Which figure" is not consistent for one building or an apartment building** (7.3, 8.1, 10.1, decisions 6 and 17).
- The annual figure is the expected value over the candidates. The hourly profile is the one drawn model's. The hours
  will not add up to the annual figure on the same screen.
- For an apartment building, an expected value over 20 unit models is already a mix. Decision 6(a) therefore replaces
  "one unit model times the count" for annual energy, which the owner approved. Decision 17(b) says annual energy stays
  "as approved". The two cannot both hold. The owner should be told.
- The accuracy tables (5.6) describe the drawn model. The figure to be shown, the expected value, is nearer: 22% against
  29 to 31% typical for homes with all details, 21 to 22% against 27 to 28% for commercial.

**H4. The count adjustment does not add up when there are uploads** (9.2 step 2). a = N / modelled count is applied only
to buildings without uploads. With 100 modelled, 20 uploaded and a known count of 120, a = 1.2 gives 20 + 96 = 116. It
must be (N - uploaded) / (modelled - uploaded) = 1.25. Also undefined: uploads that add up to more than the known total
(k is then negative: 1,000 known, 1,100 uploaded, 500 modelled gives -0.2). Refuse with a message.

### Medium

**M1. Gas accuracy is missing, and it is much worse.** The design reports electricity and all fuels only, yet decision 10
calibrates gas and results show it.

| 20 candidates | One gas-using building, typical | Total of 100, typical | 9 in 10 within |
|---|---|---|---|
| DC homes: all details / parcel record | 46% / 85% | 6% / 9% | 16% / 23% |
| Philadelphia homes | 36% / 50% | 5% / 7% | 12% / 18% |
| DC commercial | 49% / 85% | 14% / 13% | 32% / 32% |
| Philadelphia commercial | 55% / 77% | **27% / 30%** | **60% / 70%** |

A parcel record gives a gas user a model without gas, or the reverse, in 23 to 40% of cases. The finding "a hundred
buildings are within 4 to 7%, whatever is known" is not true for gas.

**M2. For commercial buildings, "4 to 7% for a hundred" depends on how the hundred is picked.** The trial picks models with
equal chance, but one model can stand for many real buildings. Picked by weight, as a real place would be:
6 to 7% typical in DC (9 in 10 within 15 to 17%) and 8 to 9% in Philadelphia (22 to 25%). The "use only, 33 to 57%"
rows are mostly this effect: the signed error is -33% and -58% with equal chance, but +9% and +2% by weight (typical error
23% and 28%). Homes do not change.

**M3. The "places not used to set the lines" are not independent for commercial buildings.** 1,256 of Richmond's 1,410
ComStock models and 1,052 of Alexandria's 1,101 are DC's own models. Only Cuyahoga County (and Maryland, which I added) is
an independent check. Both agree with the design, so the conclusion stands, but on two places and not three. The weights
and blank costs also come from all five states; since they barely move by state (section 4), this matters little.

**M4. Three labels are not honest for commercial buildings.** Close and fair are 27 to 30% and 28 to 30% in the DC
region and Philadelphia; the widest gap is Cuyahoga County, 26% and 32%. Loose is 73 to 77%. Use two: "use and size known"
and "loose". Homes do separate in all six places (23 to 31%, 32 to 36%, 40 to 47%).

**M5. The trial did not use the distance rule the design states.** Section 5.1 and 16.3 say differences are divided by the
five-state spread. `loo.py`, `loo3.py`, `loo5.py` and `peak.py` use the place's own spread (`dist_fns(df, ...)`). Errors
hardly change, but labels do: 66% of fully described DC homes are close under the stated rule, not 77%; Alexandria 23%,
not 32%. S2-5's acceptance would fail on this. State one rule and rerun.

**M6. An acceptance check contradicts decision 8.** S2-9 asks that all of DC by group equal stage 1's weighted total "hour
for hour" when details are blank. With lived-in models times a factor the annual total agrees, but single hours differ by
-3.5% to +2.4% (average 1.3%). Give a tolerance, or compare with lived-in models only.

**M7. Work packages.**
- S2-7 needs S2-10 (`Community.edit` writes the log and reuses stored matches), but both are in wave 3 and the need is not
  listed.
- S2-12's acceptance needs the trial from S2-5; listed as "none". It works only because of the wave order.
- S2-12 is rated standard but sets numbers (vacancy by tract, census prior, home counts). Rate it critical.
- S2-7 is too large for one story: selection, two methods, homes rules, ranges, described communities, performance. Split
  it at least into building-by-building and by-group.
- S2-8 and S2-9 run together but share the calibrated hourly values and peaks. Name which one applies the factor.
- `tests/test_architecture.py` lists packages by hand and only S2-7 may edit it. `buildings`, `matching` and `metered` are
  built in waves 1 and 2 with no layering check. Add the rows in wave 1.
- S2-15 is in wave 5, after the API starts. A first check of annual energy needs only S2-3 and S2-5 plus one
  benchmarking file. Do it after wave 2, while weights, labels and wording are cheap to change.

### Low

- L1. 16.3 says the scripts are outside the repository. They are now in it, but still read from and write to `/tmp`.
- L2. "13,524 commercial models" counts models once per state; there are 11,872 different ones.
- L3. Decision 7's "2,000" is right as a chance element: plus or minus 1.5 to 2.1% for homes and 2.3 to 2.5% for commercial.
- L4. The 0.85 share matters moderately: a home's area misjudged by 15% moves apartments' electricity by about 3 to 7%.
- L5. Vacancy differs by fuel in places (Alexandria: an empty home uses 31% of the electricity but 16% of the gas). Use
  one share per fuel.

## 3. The trial, side by side

Electricity, 20 candidates. "Mine" is the average of five random seeds.

| | Known | One building, typical: design / mine | Total of 100, typical: design / mine | 9 in 10 within: design / mine |
|---|---|---|---|---|
| DC homes | All | 31 / 29% | 4 / 4% | 9 / 9% |
| | Parcel and heating fuel | 33 / 31% | 4 / 5% | 10 / 11% |
| | Parcel | 41 / 40% | 5 / 6% | 14 / 14% |
| | Use only | 42 / 43% | 6 / 6% | 14 / 14% |
| | Nothing | 48 / 49% | 7 / 7% | 15 / 16% |
| Philadelphia homes | All | 31 / 31% | 4 / 4% | 9 / 9% |
| | Parcel | 42 / 41% | 5 / 5% | 13 / 13% |
| | Use only | 44 / 45% | 6 / 5% | 14 / 14% |
| DC commercial | All | 27 / 27% | 4 / 4% | 12 / 10% |
| | Parcel | 30 / 30% | 5 / 5% | 13 / 12% |
| | Use only | 85 / 85% | 33 / 33% | 51 / 51% |
| | Footprint, no use | 44 / 45% | 8 / 7% | 18 / 16% |
| Philadelphia commercial | All | 27 / 28% | 7 / 6% | 21 / 15% |
| | Parcel | 30 / 30% | 5 / 6% | 13 / 13% |
| | Use only | 86 / 87% | 57 / 58% | 70 / 71% |

**Reading the scripts for errors.** No model matches itself: the diagonal is excluded, and ComStock's repeated rows are
merged to one per model with weights added. Real duplicates are negligible (6 of 1,134 DC homes share all energy
figures; removing the repeats changes nothing). Sample weights are used in the draw and in the total of all, but not in
picking groups (M2). Hidden details add a constant and so cannot change the ranking: correct. The lines for DC and
Philadelphia were set and tested on the same data (M3). The medians do hide a tail: the design prints it ("9 in 10
within" 82 to 136% for homes), but its summary sentences quote mainly the medians.

## 4. Weights

Mine equal the design's to three decimals. Resampling the models moves them by about 0.002 or less (homes) and 0.02 or less (commercial).

| Weight | Design | Range by state | Electricity only | Gas only | DC peak |
|---|---|---|---|---|---|
| Homes: floor area | 0.24 | 0.22 to 0.28 | 0.20 | 0.09 | 0.18 |
| Homes: heating fuel | 0.15 | 0.08 to 0.18 | 0.17 | **0.32** | 0.14 |
| Homes: heating system | 0.12 | 0.10 to 0.13 | 0.18 | 0.19 | 0.16 |
| Commercial: building use | 0.80 | 0.74 to 0.80 | 0.80 | 0.61 | 0.53 (whole-building kW, not per ft2) |
| Commercial: floor area | 0.10 | 0.07 to 0.11 | 0.08 | 0.16 | 0.12 |

- **Is explained variation a sound basis?** Reasonable and repeatable, but it answers "what explains energy", not "what
  gives the best match". For homes it buys nothing: equal weights give 31% / 4% in DC and 31% / 4% in Philadelphia, against
  30% / 4% and 30% / 4%.
- **Is 0.80 an artefact?** Not of use and size overlapping. It follows from measuring energy per ft2; for a building's
  total kWh, floor area takes 0.59 and use 0.24. Since size is scaled afterwards (decision 4), per ft2 is the right
  measure. In effect 0.80 means "same use always wins", because all the other weights together are 0.20.
- **Would a simpler rule do?** "Same use, then nearest floor area" gives, one building / total of 100: DC 30% / 5%,
  Philadelphia 32% / 6%, Cuyahoga County 32% / 5%, against the design's 27% / 4%, 28% / 7%, 27% / 4%. Nearly as good, and
  equal once only a parcel record is known. The design's comparison with all-equal weights is a weak opponent. The
  proposed weights are fine; they should not be presented as finely tuned.

## 5. Ranges

One building, 5th to 95th percentile of 20 candidates: 82 to 86% for homes and 77 to 82% for commercial held the true
value (design: 80 to 83%). "About 8 in 10" is an honest description. **A free improvement:** the lowest to the highest of
the 20 candidates held it 91 to 94% of the time in every case. Use that and say "about 9 in 10".

Totals of 100, with the design's full repeat (models resampled and a draw), which the design had not tested: 86 to 94%
for homes; 75 to 91% for commercial, lowest in Philadelphia and Cuyahoga County. Joining both chance elements inside each
repeat is right. Resampling adds little at 100 buildings (0.1 to 0.5 points) and dominates at 2,000.
(I resampled whole models. ComStock's method of resampling within NREL's groups was not reproduced.)

## 6. Peaks, apartments and decision 17

| DC apartments, 50 homes each | Design | Mine | Mine, against homes alike on paper |
|---|---|---|---|
| 1 building | 2.6 (0.7 to 7.3) | 2.4 (0.7 to 6.5) | 2.0 (0.6 to 6.0) |
| 5 buildings | 1.8 | 1.8 | 1.7 |
| 20 buildings | 1.2 | 1.25 | 1.2 |
| 100 buildings | 1.05 | 1.05 | 1.05 |

**Blend against repeated draws** (DC homes, all details): the blend's peak is 25% too low for 10 homes and 5% for 100;
the middle of draws is -3% for both. For **one** home the blend is 46% too low; the middle of draws is +2% at the median
with a typical error of 31%. For 10 commercial buildings the blend is 2 to 4% low. Decision 6 is confirmed.

**Decision 17(b).** It keeps annual energy exactly only if the mixed shape is rescaled to the drawn model's annual energy,
separately for each fuel; the design does not say so. Peak of one building against 50 homes alike on paper:

| | Typical | 5th to 95th |
|---|---|---|
| (a) one model | 2.0 | 0.6 to 6.0 |
| (b) mixed shape, annual energy of the drawn model | 0.85 | 0.45 to 1.5 |
| Mixed shape and mixed annual energy | **0.93** | **0.74 to 1.15** |

The third is best and is what decision 6(a) implies. It understates the peak by about 7%, because 20 averaged shapes are
smoother than 50 homes.

## 7. Vacancy and calibration

Vacancy figures reproduce: 9.9%, 12.3% and 12.4% empty; an empty home uses 28 to 31% of the electricity of a lived-in one.
The effect is 7 to 9% as claimed (factors 0.929, 0.913, 0.914). See H1 for what it does not do.

Calibration is one pass (uploads, counts, energy), so it cannot oscillate, and apart from H4 the arithmetic closes. Not
defined, and each changes numbers:
- a community total and a sector total for the same fuel that disagree;
- the state-sales switch together with a user's own total (which wins?);
- counts given both by use and by tract;
- a known total that includes buildings listed as "not modelled";
- whether the calibrated peak is the middle peak times k, or the middle of peaks each times its own k;
- what the 0.5 to 2.0 limit tests, when the factor is worked out again in each of 200 repeats.

## 8. The switch at 2,000

Annual energy: continuous by construction, apart from the 10% bands. Range: continuous only with the remedy of H2. At
2,000 the two ranges are already close (DC homes plus or minus 4.3 against 4.0%; commercial 5.3 against 4.6%). Peak:
plausible, since the blend is only 5% low at 100 homes and the gap shrinks, but **not demonstrated**. Before trusting it,
measure on one community at 500, 1,000, 2,000 and 5,000: annual energy, the range's width, the peak and its hour, with
one version that contains a few very large buildings and one that is mostly apartment buildings. By-group treats an
apartment building as a mix, by-building as one model, so such a community is where a jump would show.

## 9. What is missing

**Decisions that change numbers but are not on the owner's list:** the census prior (5.3, untested); the vacancy share
of 0.30 per place and per fuel; the 3.3 m per story; the 30-model limit that widens a pool (in Alexandria grocery and
health care have 14 models each); the share of a tract taken by footprint area (4.4); matching mixed-use buildings on
the main use only (4.1).

**What a builder would have to guess:** H3, H4 and the list in section 7; how a described community is refused when
edited shares conflict; the range of one apartment building (the range of one home times 200 is far too wide if homes
differ, and right only if they are all alike).

**What to expect from real buildings.** The trial's errors are a floor. For homes this is measured: the models are 12 to
22% above utility sales, and that part does not cancel in a group. A hundred uncalibrated homes should therefore be
expected 10 to 25% off, not 4 to 7%. For one real building, expect 40 to 60%. Both of these ranges are my judgement, not
measurements. Say
both to the owner beside the trial's tables.

**S2-15 is necessary but not sufficient.** Benchmarking files cover large buildings only, so houses, small shops, peaks
and hourly shape stay untested. It has no pass mark: agree beforehand what result would change the labels, the wording
or the method. The files, years and columns are still unconfirmed.

## 10. The 17 decisions

| # | Recommendation | Review |
|---|---|---|
| 1 | Weights from data | Agree. No gain for homes; modest for commercial (section 4) |
| 2 | Labels, option A | Agree for homes. **Disagree for commercial:** two labels (M4). Fix M5 first |
| 3 | 20 candidates | Agree. Show lowest to highest (section 5) |
| 4 | Scale commercial, not homes | Agree with the reasoning; my trial used this rule and shows no large bias (-2.3 to +2.7%). The alternatives were not rerun |
| 5 | Own place first | Agree with the principle. The drift figures were not rerun |
| 6 | Expected value; middle peak | Agree. Settle H3 |
| 7 | Switch at 2,000 | Agree for annual energy. Cannot tell for peaks |
| 8 | Vacancy factor | Agree. Correct the claim in H1 |
| 9 | 0.85 share | Cannot tell: no evidence for 0.85. Effect is moderate (L4) |
| 10 | Limits 0.5 to 2.0 | Agree, with H4 and section 7 settled |
| 11 | State sales, off by default | Agree. After H1 the case for showing the caution is stronger |
| 12 | Gaps and years | Agree by reasoning; nothing tested |
| 13 | No figure without a use | Agree (44 to 51% off confirmed: 45 and 51%) |
| 14 | Allow public files | Agree. Needed by wave 2, not wave 5 |
| 15 | No background map | Agree |
| 16 | Old engine not used | Agree |
| 17 | Mixed hourly shape | Agree with (b), and recommend mixing annual energy too (section 6) |

## 11. Not verified

Real-building accuracy; the census prior; the peak at the switch; the 5-candidate tables (5.3, 5.5) and the alternatives in
them; ComStock's within-group resampling; performance targets; peaks outside DC; SEED, Green Button and benchmarking file
contents; the other session's `geo` branch. The half-and-half test of H2 at 2,000 buildings gave 67 to 80%, but it is too
harsh at that size (the "real" half is itself a small sample), so no conclusion is drawn from it.
