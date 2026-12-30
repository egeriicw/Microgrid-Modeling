# Second independent review of the stage 2 design

Reviewed: `docs/stage-2-design.md`, second draft, at commit `e0e7cb4`. Reviewer: validation-scientist, 2026-12-28, not the
first reviewer. The design was not edited.

**How it was checked.** The stock tables were rebuilt from the data root. The matching, the ranges, the apartment and
peak trials and the calibration sums were written again from the design's text (weights and blank costs taken from its
table 5.2, not recomputed). The author's scripts were read for errors, and the calibration function in `rev5.py` was run
on extra cases. All of it compares models with models: **nothing here says how close stage 2 is to real buildings.**

## 1. Verdict

**Ready for the owner with named changes.** The first review's findings are answered, and every table I repeated
reproduces. Three things should be corrected first, because the owner would otherwise decide on an incomplete statement:
the accuracy of one commercial building (N1), what option (c) of decision 17 gives up (N2), and the pass marks (N3).
The other findings can be settled in the text or the builders' briefs.

## 2. The first review's findings

| Finding | Fixed? | Where, and what is left |
|---|---|---|
| H1 vacancy and sales | **Fixed** | 8.3 "The rule removes none of the gap to utility sales"; 9.4; 16.1; S2-8. I get the same +5.7 to +9.6% without the factor in all six places |
| H2 range of small communities | **Fixed** | 7.1 "The method depends on size only"; 7.4 step 5. Confirmed (section 4). New gaps: breakdowns and peaks (N5) |
| H3 which figure | **Fixed for electricity, partly for gas** | 7.3 "The hours shown always add up to the annual figure shown"; 8.1; 10.1. Not true for gas where the example model has none (N6) |
| H4 count factor | **Fixed** | 9.2 step 2 and the table of cases. Some cases still open (N4) |
| M1 gas accuracy | **Fixed** | 5.6. Reproduced |
| M2 picked by weight | **Partly** | 5.6 does it for groups of 100. One building is still at equal chance, and it matters (N1) |
| M3 independent places | **Fixed** | 5.6 "Which places are independent checks" |
| M4 commercial labels | **Fixed** | Put to the owner as decision 18 |
| M5 one distance rule | **Fixed** | 5.1, 16.3. I get the spreads 5.3, 67, 3 and 150, 8, and 66% of DC homes close |
| M6 S2-9 check | **Fixed** | Section 14. I get -3.5% to +2.4%, average 1.3% |
| M7 work packages | **Mostly** | Every point raised was acted on, but new dependency errors exist (N7) |

## 3. Findings

### High: correct before the owner decides

**N1. The accuracy of one commercial building is stated for models picked with equal chance, not as a real place would
be.** The draft made this correction for groups of 100 (M2) and not for one building, and does not say so.

| One commercial building, electricity | Design (equal chance) | Mine, equal chance | Mine, picked by weight (5th to 95th from resampling) |
|---|---|---|---|
| DC, parcel record | 22% | 22% | 24% (20 to 30) |
| Philadelphia, all details | 22% | 22% | **34%** (24 to 43) |
| Philadelphia, parcel record | 24% | 24% | **31%** (25 to 44) |
| Cuyahoga County, parcel record | not given | 25% | **34%** (28 to 37) |
| Maryland, parcel record | not given | 23% | 28% (21 to 31) |
| DC / Philadelphia, use only | 74% / 76% | 74% / 76% | **172% / 186%** |

The lowest-to-highest range holds the truth for 91 to 92% of commercial models at equal chance, but by weight for 85%
(DC), 83 to 86% (Philadelphia) and 86 to 91% (Cuyahoga County); Maryland is 93 to 95%. A few models stand for many small
buildings: by weight, Philadelphia's 1,753 models carry the information of about 65. So these figures are uncertain, as
the brackets show, but they lean one way. Homes do not change. Affected: 5.6, decisions 1, 3 and 18, the first bullet of
the owner's limits. Say "typically 20 to 35% off", and for commercial buildings "between 8 and 9 in 10".

**N2. Decision 17: the case for (c) leaves out two things the owner needs.**

1. *The owner has already turned this down.* The decision log of 2026-12-24 lists "Draw different units per building;
   switchable" as the alternative considered, and "Owner's choice" as the reason for keeping one unit. The design says (c)
   "amends an approved decision". It does not say that (c) is close to the alternative rejected. New evidence justifies
   asking again; the owner should be told that this is what is happening.
2. *The test assumes what it sets out to show.* The "truth" is 50 homes drawn independently from the building's own candidates,
   which is how (c) works. Its 0.99 for annual energy follows by construction. I repeated it with 50 homes that share the
   building's real heating fuel, systems and age (twins of one real home), while the match still sees only a parcel record:

| One building of 50 homes | Design's test: design / mine | Homes that share the building's systems (mine) |
|---|---|---|
| Peak, (a) middle of repeats | 1.98 (1.11 to 3.07) / 1.94 (1.25 to 2.92) | 2.07 (0.91 to 4.10) |
| Peak, (a*) literal rule | 1.93 (0.65 to 5.98) / 1.86 (0.60 to 6.06) | 1.97 (0.53 to 5.97) |
| Peak, (c) middle of repeats | 1.07 (0.80 to 1.40) / 1.07 (0.82 to 1.30) | 1.01 (0.55 to 1.96) |
| Annual, expected value: (a) and (c) | 0.99 (0.91 to 1.09) / 0.99 (0.92 to 1.08) | 0.96 (0.67 to 1.67) |
| Annual, (a*) | 0.90 (0.55 to 1.65) / 0.88 (0.47 to 1.70) | 0.95 (0.41 to 2.19) |
| Annual range holds the truth: (c) / (a) | not given / 99% and 100% | **24% / 95%** |

   So (c) is the best central figure for the peak, also in the harder test, and I support it for that. **Its range is
   not safe:** plus or minus 16% would hold the truth about one time in four. "Within about 8%" describes the middle
   case only. Recommend a fourth form: figure, shape and peak as (c), and for the range of an apartment building one
   home's range times the count, as (a). The same variance must then go into 7.4. Also undefined under (c): which model's
   details the screen shows as "from the matched model"; buildings of 2 to 4 homes; and that the peak drifts up with size
   (1.13 at 200 homes), because 20 models stand for all homes. What the owner gives up, to be said: one traceable NREL
   model behind each apartment building.

**N3. The pass marks of decision 24 would be met by a method with no skill, and one cannot be tested.**

| Parcel record, electricity | Matching | Average for the building type (times floor area if commercial) | One average for every building |
|---|---|---|---|
| DC homes: one / hundred | 32% / 4% | 33% / 4% | 40% / 5% |
| Philadelphia homes | 33% / 4% | 36% / 4% | 37% / 4% |
| Cuyahoga County homes | 31% / 4% | 33% / 5% | 33% / 5% |
| DC commercial | 22% / 5% | 23% / 5% | 34% / 6% |
| Philadelphia commercial | 24% / 7% | 24% / 7% | 40% / 12% |
| Cuyahoga County commercial | 25% / 5% | 25% / 5% | 35% / 9% |

- Marks of 60% (one) and 25% (a hundred) pass all three columns. They test the bias of NREL's models, not the matching.
- The table is also news for the owner: **with a parcel record, matching gives about the same annual electricity as a type
  average.** Its gain comes with heating details (homes 22 to 24%), and in giving an hourly profile. The design should say so.
- *Labels at least 5 points apart* cannot be tested on commercial buildings if decision 18(b) is taken. The marks apply
  to buildings "whose use and floor area are in the file", and all of those carry the one label "fair".
- *The range marks will probably be missed.* I added scatter to the truth until the typical error reached the first
  reviewer's 40 to 60%. The 5th-to-95th range then held 39 to 51% of commercial buildings (at about 45 to 55%) and 50 to
  72% of homes (at 40 to 61%); lowest to highest, 48 to 63% and 63 to 87%. The owner should expect "8 in 10" and "9 in
  10" to be withdrawn, not be surprised by it.

What I would set (judgement): matching must do at least as well as the type average on the same buildings, and better where
heating is known; one building 40% or less; a hundred at random 15%, by street 20%; bias by type 25%, as proposed; ranges 70
and 80%, as proposed; labels tested by hiding details, not on the file as it comes; every mark reported with its sampling error.

### Medium

**N4. Calibration: the main sums close; these cases are still open** (cases in section 5).
- *The state-sales switch has no formula.* It is a ratio, not a total. With 100 homes modelled at 10 and 30 uploads of
  12, "0.88 on the rest" gives 976, "0.88 of the modelled total" gives 880 and k = 0.74. Recommend the first. Its total
  should also keep its range: 9.5's "set to your total" does not apply to a ratio.
- *"Inside the model's own range" is tested before counts.* In 9.2 the test uses "the uncalibrated total". With 100 shops
  modelled (5,200 MWh), 120 known and a total of 6,200, k is exactly 1.00, yet the total is 19% above the uncalibrated one
  and draws a warning. Test it after the count factor.
- *Text and reference function disagree.* Homes known 1,000, community 2,200, all shops uploaded at 1,200: the text
  refuses ("not above its uploads"), `rev5.py` accepts, and accepting is right.
- *Nothing to scale.* A known gas total where no building is modelled with gas; a community total with one sector absent;
  N equal to the uploaded count, when the user insists. Each divides by zero in the formula. `rev5.py` refuses the first
  with "uploads add up to 0". A known total of zero is refused too.
- *Occupied or all homes?* A count of homes must include empty ones, because the vacancy factor is already in E(b).
  Entering occupied homes lowers energy twice (670 for a true 744 in a worked case). Say so where counts are asked for.
- *When a factor is outside the limits:* are the other fuel and the counts still applied? Two factors each inside 0.5 to
  2.0 can multiply to 3.6. Totals that agree within 0.5% but not exactly: say which one the result closes on.

**N5. The group range formula cannot be used for breakdowns or peaks as written** (7.4 step 5). It uses one random number z
per repeat and says "the same formula serves any breakdown". Square roots do not add, so the parts miss the total: by -5 to +4%
in 300 homes, -10 to +9% in 300 Philadelphia commercial buildings (5th to 95th percentile of repeats). Calibration
inside each repeat then no longer closes. A small part can also turn negative. Remedy: an independent z for each finest
part (use, sector, tract), the total being the sum of the parts, with a floor at zero. For the *peak* above the switch no
per-building part is defined at all, so the peak's range will jump at the switch, which 7.5 does not measure (it lists the
peak, not its range).

**N6. Decision 19's scaled example works for electricity and often fails for gas.** The hours do add up when the example has the
fuel. Factor applied to the example (expected value over drawn model), Washington:

| | Electricity: 5th to 95th | Gas: 5th to 95th | Gas: above 3 times | Example has no gas though the annual figure is above zero |
|---|---|---|---|---|
| Homes, all details / parcel | 0.64 to 1.78 / 0.54 to 2.33 | 0.25 to 2.28 / 0.28 to 5.06 | 2% / 10% | 33% / 33% |
| Commercial, all details / parcel | 0.66 to 1.65 / 0.61 to 1.78 | 0.43 to 3.29 / 0.37 to 7.10 | 6% / 14% | 15% / 22% |

- One building in three to seven has a gas figure and no gas hours. S2-9's check, "the hours of every building add up", then
  fails, and so does 7.3's "always".
- A gas bill or annual gas total uploaded for such a building has no shape to scale (section 3 rule 6). Its hours are
  missing from the community, and a calibrated total does not close. This is undefined.
- Remedy: use the average of the candidates' gas profile where the example has none or the factor is outside 0.5 to 2.
- The example's highest hour is 0.52 to 2.43 times the peak printed beside it (homes, 5th to 95th). The screen must say why.

**N7. Work packages: dependencies that do not hold,** although section 14 says "every dependency is listed".
- **S2-15a** (wave 3) checks files made up partly of apartment buildings. It needs a home's floor area, the number of homes,
  the vacancy factor and the expected value, all built in S2-7a (wave 4), and decisions 8, 9, 17 and 22, which are listed
  as needed only before wave 4. Limit it to commercial buildings, or move those decisions and rules forward.
- **S2-7b** (wave 5) must measure "the peak and its hour" and the hourly target, but peaks and hourly sums are built in S2-9
  (wave 6), which itself needs S2-7b. Move the peak half of 7.5 to S2-9.
- **S2-13a** (wave 5, "needs S2-7a") covers all routes except edits, uploads and calibration. That includes `/description`
  (S2-7b, same wave), `/profile` and hourly results (S2-9, wave 6) and column proposals (S2-4, not listed).
- **S2-12** needs decision 14 for tract boundaries; not listed. **S2-10**'s check on DC buildings needs S2-3; not listed.
- **S2-2** sets decision 9; the list says it is needed before wave 4, not wave 1.
- **S2-8** may write only `calibrate.py`, but the results of S2-7 and S2-9 must call it. The census count of homes, "always
  held", scales described communities in S2-7b, two waves before "the only code" that applies count factors.
- **No story owns 4.4** (footprints with no use). 46% of the DC footprints have no class, so S2-7a's boxes of 50 and 500
  will meet it at once.

**N8. Two rules for one building's range.** 7.3 says "the range of any figure" comes from the 200 repeats; 5.4 and 10.1 take it
from the candidates. A community of one building would show two ranges.

**N9. Decision 3(d) leaves the builder to guess what "20 or so" means, and can reward knowing less.** A parcel record gives up to 36
candidates in DC and 69 in Philadelphia; "footprint and use" gives more than 30 for 42 to 71% of homes. A cut is needed.
At the cut the range narrows as knowledge falls: DC homes, parcel record -58% to +107%, use only -58% to +85%. A simpler
choice is one rule for all: the 2.5th to 97.5th percentile. For homes with 20 candidates it is the same as lowest to
highest; it held the truth 91 to 95% for homes and 83 to 96% for commercial buildings in every case tried, with no step.

**N10. A described community below the switch is defined twice.** 7.1 makes "one notional building for each building in each group";
7.4 reweights the place's models until the shares hold. 300 rowhouses split by period and fuel give fractions of buildings,
and no rounding rule is given. Simplest: give every notional building the reweighted models of its use as its candidates.

### Low: wording that is wrong or unclear

- L1. Decision 10: "homes use 12 to 22% less than modelled" should be **11 to 18% less**. The model is 12 to 22% above
  sales; the factors 0.82 to 0.89 are right.
- L2. Limits for the owner to confirm: "21 to 24% off with use and size known" is wrong for homes on a parcel record, where use and
  size are known and the figure is 32 to 33%. "32 to 40% ... with less" leaves out commercial buildings without a floor
  area (74 to 76%).
- L3. The commercial figures of 7.4 came from resampling whole models, not NREL's groups as 7.2 requires; 16.4 says this
  only of the first reviewer. It makes no difference: 78 to 88% in my run with groups, 78 to 91% without.
- L4. A single house is shown at about 93% of a lived-in house, matching neither state. Say so on its screen.

## 4. My numbers beside the design's

One building, expected value, typical / 9 in 10 within; total of 100 by weight, the same. Equal chance for one building.

| | Electricity, one: design / mine | Hundred: design / mine | Gas, one: design / mine | Gas, hundred: design / mine |
|---|---|---|---|---|
| DC homes, all details | 22, 61 / 22, 61 | 3, 8 / 3, 7 | 34 / 34 | 5, 12 / 5, 12 |
| DC homes, parcel | 32, 95 / 32, 95 | 4, 10 / 4, 10 | 45 / 45 | 7, 18 / 7, 18 |
| Philadelphia homes, all details | 22, 64 / 22, 64 | 3, 6 / 3, 6 | 28 / 28 | 4, 10 / 4, 10 |
| Philadelphia homes, parcel | 33, 100 / 33, 100 | 4, 9 / 4, 9 | 31 / 31 | 5, 13 / 5, 13 |
| DC commercial, all details | 21, 66 / 21, 65 | 4, 11 / 4, 11 | 39 / 39 | 9, 22 / 9, 22 |
| DC commercial, parcel | 22, 67 / 22, 67 | 5, 13 / 5, 12 | 56 / 56 | 13, 32 / 12, 33 |
| Philadelphia commercial, all details | 22, 70 / 22, 70 | 7, 16 / 7, 17 | 43 / 44 | 10, 31 / 11, 32 |
| Philadelphia commercial, parcel | 24, 71 / 24, 71 | 7, 16 / 7, 17 | 51 / 51 | 12, 30 / 11, 30 |

Candidates' ranges, electricity, equal chance: 5th to 95th 80 to 83%, lowest to highest 91 to 92% (the design's DC and
Philadelphia runs: 80 to 83%, 91 to 92%).

Homes labelled close, design / mine: DC 66 / 66, Philadelphia 82 / 82, Richmond 40 / 40, Alexandria 23 / 23, Cuyahoga County 85 /
85, Maryland 85 / 84. Commercial: within 2 points in all six places. Error by label: homes 17 to 21, 26 to 29, 33 to 40%
(design 17 to 21, 25 to 27, 32 to 38; I left out the rounds with details hidden at random). Commercial 21 to 23, 22 to 25,
57 to 63% (design 21 to 23, 22 to 24, 57 to 62).

Small communities, range held the truth (80 splits, each good to about 4 to 5 points):

| | As first drafted: design / mine | With the per-building part: design / mine |
|---|---|---|
| DC homes, 40 / 100 / 300 | 48, 48, 50 / 38, 52, 54 | 82, 83, 78 / 88, 84, 82 |
| Philadelphia homes | 40, 57, 58 / 32, 35, 51 | 90, 90, 85 / 88, 85, 76 |
| DC commercial | 38, 47, 52 / 38, 50, 64 | 85, 80, 80 / 85, 82, 84 |
| Philadelphia commercial | 37, 40, 63 / 48, 36, 59 | 85, 85, 78 / 91, 78, 82 |

"About 8 times in 10" is a fair description.

One building's peak (Washington), typical error, design / mine: homes, all details: scaled example 42 / 41%, average 50 / 49%,
middle of peaks 33 / 33%; parcel 49 / 48, 56 / 56, 40 / 40. Commercial: 24 / 24, 19 / 19, 19 / 19; parcel 31 / 31, 26 / 27, 26 / 26.

## 5. Calibration, worked by hand

| # | Case | Result under 9.2 | Sound? |
|---|---|---|---|
| 1 | 100 shops, 20 uploaded, 120 known | a = 1.25; 20 + 100 = 120 | Yes |
| 2 | The same, 5,000 MWh known, no count | k = 0.95; total 5,000 | Yes |
| 3 | Count and energy together | a = 1.25, k = 0.76; both close | Yes |
| 4 | Uploads 1,200, total 1,000 or 1,200 | Refused | Yes |
| 5 | Uploads 1,200, total 1,300 | k = 0.025, stopped by the limit | Yes |
| 6 | Community 6,500, homes 2,400 | Shops 4,100 by difference | Yes |
| 7 | As 6, plus shops 5,000 | Refused, 7,400 against 6,500 | Yes |
| 8 | Upload for gas only, with a count | Counts as itself (factor 1), its electricity is scaled by k; closes at 5,000 with k = 0.833 | Yes |
| 9 | Homes 1,000, community 2,200, all shops uploaded at 1,200 | Text refuses, function accepts | **Contradiction** |
| 10 | Gas total 500, no building modelled with gas | Division by zero | **Undefined** |
| 11 | Community 1,300, homes 1,000, no shops in the community | Function refuses; text gives shops 300 | **Undefined** |
| 12 | 20 of 40 shops uploaded, 20 known | a = 0, stopped by the limit; if insisted, k divides by zero | **Undefined** |
| 13 | Total equals the model after counts (k = 1.00) | Warned as outside the range | **Wrong test** |
| 14 | State-sales switch with uploads | 976 or 880 | **Undefined** |
| 15 | 100 homes, 10% empty; user enters 90 occupied | 670 against a true 744 | **Not explained** |

**Order.** All factors are functions of sums over sets, worked out afresh, so order cannot matter; confirmed by reading. **Peak.** It is
defined below the switch. I measured decision 20(e), 100 DC homes, total 12% low: uncalibrated peak times k against the
per-repeat peak is 1.00 without uploads, 0.96 with 20 uploads, 0.85 with 50. The recommendation is right, and "the difference was
not measured" can be replaced.

## 6. The decisions

| # | View | Why |
|---|---|---|
| 1 | Agree | Add that a type average does as well on a parcel record (N3) |
| 2 | Agree | Reproduced |
| 3 | Agree with 20; **disagree with (d) as written** | No cut-off; the range narrows as knowledge falls (N9); "9 in 10" is 83 to 91% by weight for commercial in three of four places (N1) |
| 4 | Agree by reasoning | Alternatives not rerun |
| 5 | Agree by reasoning | Drift figures not rerun |
| 6 | Agree with (a) | |
| 7 | Agree for annual energy; cannot tell for peaks | Still not measured; the peak's range is undefined above it (N5) |
| 8 | Agree | Reproduced |
| 9 | Cannot tell | No evidence, and the design says so |
| 10 | Agree with (a) | Correct "12 to 22% less" (L1); test the range after counts (N4) |
| 11 | Agree | Needs its formula (N4) |
| 12 | Agree by reasoning | Nothing tested |
| 13 | Agree | Common: 46% of DC footprints have no class. Needs a story (N7) |
| 14 | Agree | Also needed for tract boundaries (S2-12) |
| 15, 16 | Agree | |
| 17 | **Agree with (c) for figure, shape and peak; disagree with its range** | N2 |
| 18 | Agree with (b) | Reproduced in six places. Gas does separate (34 to 42% against 44 to 58%): keep the prompt to add heating fuel |
| 19 | Agree with (a) for electricity; **disagree for gas** | N6 |
| 20 | Agree with all five | (e) measured. The switch needs a formula (N4) |
| 21 | Agree with (a) | Untested |
| 22 | Agree | Alexandria's 16% reproduced |
| 23 | Agree | A consistent limit, no evidence for 30 itself |
| 24 | **Disagree with the numbers;** agree there should be marks | N3 |
| A1 | Cannot tell | Effect right: 3.3 against 4.0 m is +21% ("20%"). Height is on 55% of DC footprints, stories on 21%, so it will be used often |
| A2 | Cannot tell | Prefer area times stories where heights exist |
| A3 | Cannot tell | Not measured |
| A4 | Agree | "Peak higher" for fewer buildings holds under 17(a) only, as stated |

Each is a real choice except 23, which could be a default. Decisions 1, 2, 4, 5, 15, 16, 21, 22 and 23 could be offered as one
"accept the recommended settings".

## 7. Can the owner read it?

**Partly.** The order is right, "what it changes" is the right column, and the corrections are candid. But the table's cells
hold up to a hundred words with several percentages each; "expected value", "candidates", "repeat", "percentile", "tie" and
"drawn model" are used in it before they are explained; and sections 5, 7 and 9 have no plain summary at the top.
Suggest one page in front: the four or five decisions that need the owner's judgement (17, 11, 13, 9, 24), the rest as one
group, a six-line glossary, and the "Reviewer" column moved to the back.

## 8. Not verified

Real-building accuracy; the weights and blank costs (taken as given); the tables for decisions 4 and 5 and the number of
candidates (5.2 to 5.5, read but not rerun); decision 12; the census prior; peaks and continuity at the switch; hourly
results outside Washington; performance; the other session's branch; the contents of benchmarking, SEED and Green Button
files. My test of homes sharing a building's systems is one plausible case, not a measurement of real buildings. Scripts
and outputs are in the session's scratch folder `qa-s2-design-2/` and will not survive it.
