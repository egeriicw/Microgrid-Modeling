# Stage 2 design: from a file or a description to a community

Status: **SECOND DRAFT for owner approval** (2026-12-28), revised to answer the independent review
(`docs/validation/s2-design-review.md`). Sections 1 to 3 record what the owner has already decided and are unchanged.
Everything else is the architect's proposal. Nothing here is built. Choices that change a number a user would see
are not made in this document: they are listed first, as decisions for the owner.

Measured results quoted below come from trials on the real NREL tables for the test places, run with throwaway
scripts (section 16.3). **They compare models with models, not models with real buildings. Their errors are a floor:
real buildings will be further off** (section 5.7).

## Changes since the first draft

The reviewer's verdict was "approve with named changes": the method is sound and the main tables reproduce, but four
statements had to be corrected before the owner decides. All of the reviewer's findings are answered here. None was
rejected; where the architect goes further than the reviewer or qualifies a finding, it is said in the last list.

**Statements in the first draft that were wrong, and are corrected:**

1. **"The vacancy rule already removes part of the gap to utility sales."** It removes none. It keeps stage 2's
   totals equal to stage 1's, which would otherwise be 7.6 to 9.6% higher. Homes' electricity still runs 12 to 22%
   above utility sales, in full (8.3, 9.4, 16.1).
2. **The range of a small described community or census-tract community.** It left out the chance element of single
   buildings and held the truth only 38 to 53% of the time for 100 buildings. Corrected: 78 to 90% (7.1, 7.4).
3. **The hours of one building did not add up to its annual figure,** because the two came from different sources.
   They now do (7.3, 10.1, decision 19).
4. **Decision 17 said annual energy would stay "as approved".** It cannot, if decision 6 is taken as recommended:
   the annual figure shown for an apartment building is then already a mix of unit models (8.1).
5. **The accuracy tables described the wrong figure.** They gave the error of the one drawn model. The figure
   shown is the expected value, which is nearer: 21 to 22% typical for one building with every detail known, not 27
   to 31% (5.6).
6. **The count factor did not add up when some buildings had uploaded data** (100 modelled, 20 uploaded, 120 known
   gave 116). Corrected, and the cases the draft left undefined are now defined (9.2, decision 20).
7. **"A hundred buildings are within 4 to 7%, whatever is known."** True for electricity. Not for gas: a hundred
   commercial buildings are typically 9 to 13% off, and one gas-using building 26 to 56% (5.6).
8. **"Use only: a hundred commercial buildings 33 to 57% off."** Mostly an effect of picking models with equal
   chance. Picked as a real place would be: 16 to 18% (5.6).
9. **"Richmond, Alexandria and Cuyahoga County were not used to set the lines."** For commercial buildings Richmond
   and Alexandria mostly reuse Washington's models. The independent checks are Cuyahoga County and Maryland (5.6).
10. **"77 to 87% of fully described homes are close."** The trial scripts did not use the distance rule the text
    stated. Under the stated rule: 66% in Washington, 82 to 85% in Philadelphia, Cuyahoga County and Maryland, 40% in
    Richmond, 23% in Alexandria. Every table of section 5 was run again under the one rule (5.1, 5.6, 16.3).
11. **"Fewer candidates are a little nearer for one building."** True only of the drawn model, not of the figure
    shown (5.4).
12. **"One apartment building's peak is about two and a half times too high."** Against homes that are alike on
    paper it is about twice (8.1).
13. **"The peak moves by the calibration factor."** Only when no building has uploaded data (9.5).
14. **The acceptance check of S2-9** asked for something decision 8 makes impossible; **S2-5's** would have failed
    on point 10 (section 14).
15. **"13,524 commercial models"** counted some twice: 11,872 different ones (5.2). **"The scripts are kept outside
    the repository":** they are in it (16.3).

**What else changed:**

- Gas errors are reported beside electricity wherever accuracy is stated (5.6, 5.3, 8.3).
- Commercial accuracy is stated for buildings picked by sample weight (5.6).
- Decision 3 has a new option from the reviewer: show the lowest to the highest candidate, "about 9 in 10".
- Decision 9 now says plainly that there is no evidence for 0.85, and what an error does.
- Decision 17 is set out again with the reviewer's option and the architect's recommendation changed to it.
- New decisions 18 to 24 and assumptions A1 to A4: choices that change numbers and were not on the first list.
- The reviewer's judgement of what to expect from real buildings is stated beside the trial (5.7).
- Work packages: S2-7 and S2-15 split, S2-12 rated critical, dependencies completed, nine waves instead of six, a
  first check against real buildings after wave 2, pass marks for that check (sections 14 and 15).

**Where the architect goes beyond the review or qualifies it:**

- *Decision 3.* The lowest-to-highest range is recommended only where a building has its 20 or so candidates. Where
  little is known, hundreds of models tie and the lowest to highest runs from -90% to more than +1,500% (5.6). The
  reviewer tested only the cases where it works.
- *Small described communities.* The reviewer's remedy (add the per-building part) is adopted, and below the switch
  such a community is also worked out building by building, so that its peak comes from draws like any other (7.1).
- *Gas for a hundred commercial buildings.* The reviewer's 27 to 30% (Philadelphia) is for the drawn model with
  models picked at equal chance. For the figure shown, picked by weight, it is 10 to 12%. Both are in 5.6. The
  finding stands: gas is much worse than electricity.
- *What to expect from real buildings.* The reviewer's ranges are included as the reviewer's judgement. The architect
  can neither confirm nor improve them.
- These additions, the rewritten calibration rules, the pass marks and decisions 18 to 24 have **not been seen by
  the reviewer**.

## Decisions for the owner

Decisions 1 to 13 and 17 to 23 change numbers a user would see. Decisions 14 to 16 are permissions and structure.
Decision 24 sets how the check against real buildings is judged. "Rec." is the architect's recommendation. "Reviewer"
is the independent reviewer's verdict on the first draft, or "not seen" where the item is new. The evidence is in the
section named. Numbers 1 to 17 are as in the first draft.

| # | Decision | Options | Rec. | Reviewer | What it changes |
|---|---|---|---|---|---|
| 1 | **How much each building detail counts in the match score** (5.2) | (a) Weights worked out from the data: how much each detail explains of energy use in the five states. (b) Every detail counts the same. (c) Weights set by hand | (a) | Agrees. Notes the gain is nil for homes and modest for commercial, and that the weights should not be presented as finely tuned | Which model each building gets. For commercial buildings with every detail known (a) is better than (b): one building 21 to 22% off against 25 to 26%. With a parcel record, and for homes, they are equal |
| 2 | **Homes: where close, fair and loose begin** (5.6) | (A) close below 0.10, fair below 0.33, loose from 0.33. (B) the same, but fair ends at 0.20, so a parcel record without heating fuel is loose | A | Agrees for homes | The label on every home and the shares by label on every total. No energy figure. Under A: close means all details known and a near twin exists (66 to 85% of fully described homes in a large place, 23 to 40% in a small one); fair means use and size are known; loose means use only, or less. Typical error of the figure shown: 17 to 21%, 25 to 27%, 32 to 38% |
| 3 | **How many nearest models a building draws from, and which range is shown** (5.4, 5.6) | (a) 1. (b) 5. (c) 20, range from the 5th to the 95th percentile of the candidates, described as "about 8 in 10". (d) 20, range from the lowest to the highest candidate where the building has its 20 or so candidates, described as "about 9 in 10"; the 5th to 95th where little is known and hundreds of models tie | (d) | Agrees with 20, and proposed the lowest to highest. Has not seen the restriction in (d) | With 5 the range held the true value 62 to 69% of the time. With 20: 77 to 86% for the 5th to 95th, 91 to 94% for the lowest to highest. The lowest to highest is wider: typically -47% to +72% of the figure for a fully described home, against -40% to +50% |
| 4 | **Whether a model is scaled to the real building's size** (5.5) | (a) Commercial: the model's energy per square foot times the real floor area. Homes: the unit model as it is, chosen for its size. (b) Scale both. (c) Scale neither | (a) | Agrees with the reasoning; did not rerun the alternatives | Every annual and hourly figure. Scaling homes by floor area made totals 1 to 6% too high in the trial; not scaling commercial made them 3 to 5% too low |
| 5 | **Where models may come from** (5.3) | (a) The place itself; wider (county, then ComStock's sampling region, then state) only when the place has too few models of that building use (decision 23), and marked. (b) Always the whole state. (c) The place only, never wider | (a) | Agrees with the principle; did not rerun the figures | Matching Philadelphia homes to the rest of Pennsylvania moved the electricity total by -5% with all details known and by +3 to +13% with details missing, and the gas total by +11% and by -15 to -24% |
| 6 | **What figure is shown as the answer** (7.3, 10.3) | (a) Annual energy and the average hourly shape: the expected value over all candidates. Peak demand: the middle value of the peaks from 200 repeated draws. The chart's highest hour is then below the peak shown, and the screen says so. (b) One draw for everything. (c) The expected value for everything. (d) As (a), but the chart is one repeat scaled to the annual figure (not measured) | (a) | Agrees with (a), and asked that the hours add up to the annual figure (now 7.3, 10.1, decision 19). Has not seen (d) | Peaks. A blend of candidates is too smooth: for 10 DC homes its peak was 23 to 25% below the true peak, for 100 homes 5%. One draw alone gives a different answer on every seed, and for one building it is typically 27 to 31% off where the expected value is 21 to 22% |
| 7 | **When to stop drawing a model per building and work by group** (7) | Switch at 500, 2,000 or 10,000 buildings per sector, or never | 2,000 | Agrees for annual energy. Cannot tell for peaks: not measured | Above the switch, results no longer move with the seed. At 2,000 the chance element is about plus or minus 1.5 to 2.5%, below the sampling range NREL's own tables carry (DC homes: plus or minus 4%). Whether the peak jumps at the switch is measured in S2-7b before the switch is trusted (7.5) |
| 8 | **Empty homes** (8.3) | (a) Match to lived-in models only, then lower each residential building's energy by the vacancy rate of its census tract. The user can set a building's rate. (b) Ignore vacancy. (c) Let whole buildings come out empty by chance | (a) | Agrees | Under (a) a place's total equals stage 1's. Under (b) it would be 7.6 to 9.6% above stage 1's. **Neither brings homes closer to utility sales:** the 12 to 22% excess stands in full under (a). Under (c) a 200-unit building could be drawn as wholly empty |
| 9 | **Floor area of one apartment, when only the building's is known** (8.2) | (a) Building floor area times 0.85, divided by the unit count, marked as estimated. (b) No allowance for corridors and stairs (1.00). (c) Ask the user every time | (a) | Cannot tell: there is no evidence for 0.85 | Which unit model an apartment building gets. **There is no evidence for 0.85; it is a round figure.** If the true share is 15% away from it, the electricity of a place's apartment buildings is off by 3 to 7%, in one direction, and that does not cancel in a group |
| 10 | **Calibration limits** (9.3) | A factor is applied when it lies between: (a) 0.5 and 2.0, with a warning whenever the known total lies outside the model's own range. (b) 0.8 and 1.25. (c) No limit | (a) | Agrees, provided the arithmetic and the undefined cases are settled (now 9.2 and decision 20; not seen) | Whether a total such as "homes use 12 to 22% less than modelled" (factor 0.82 to 0.89) is applied quietly, applied with a warning, or refused |
| 11 | **Should the model offer the state's utility sales as a correction** (9.4) | (a) Offered for homes, off unless the user turns it on, labelled. Never for commercial buildings. (b) On by default. (c) Not offered: only a caution | (a) | Agrees. Since the vacancy rule gives no relief, the case for showing the caution is stronger | Turned on, every home's electricity in DC falls 12% (factor 0.88), in Maryland 18% (0.82). The gap is only partly explained, and it is measured for a state, not a neighbourhood |
| 12 | **Metered data: gaps and other years** (11.3) | Gaps: (a) up to 2 hours filled from the neighbours, longer gaps from the modelled shape, more than 10% missing treated as monthly totals, more than half refused. (b) refuse any gap. Year: (a) moved by up to 3 days so weekdays line up with 2018. (b) by calendar date. (c) refuse other years | (a), (a) | Agrees by reasoning; nothing was tested | The hours a metered building contributes to a total, and whether its weekends fall on the model's weekends |
| 13 | **Footprints with no use** (4.4) | (a) No figure for the single building ("use unknown"); the group's total comes from the census tract's mix, shared out by footprint area (assumption A2). (b) The model guesses each building's use from its size and the tract's counts, marked as a guess | (a) | Agrees | Under (b) every footprint gets a number that rests on a guess. In the trial a commercial building matched without its use was 37 to 40% off for the figure shown (45 to 51% for the drawn model) |
| 14 | **Public city files in cloud sessions** (14, 15) | Allow downloading public footprints, parcel records, energy benchmarking files and census tract boundaries to the data root, never committed. Or the owner supplies them | Allow | Agrees. Needed by wave 2, not at the end | Without them the acceptance checks for Philadelphia, Richmond, Alexandria and Cleveland use NREL data only, and neither check against real buildings (S2-15a, S2-15b) can run |
| 15 | **A background map** (13.5) | (a) None by default: footprints on a plain background. (b) A public map service | (a) | Agrees | A map service is told which area the user is looking at. It changes no number |
| 16 | **The old sampling engine** (13.1) | (a) Stage 2 does not use `community_load/synthetic`; it stays for the existing screens until stage 2 screens replace them. (b) Re-point it at the stock layer first | (a) | Agrees | Under (a) a described community is worked out by the same method as a real one. The old engine's runs keep their own numbers |
| 17 | **Apartment buildings** (8.1). **Options (c) and, in the letter, (a) amend the approved "one unit model times the unit count"** | (a) One drawn unit model for all homes inside each repeat; the annual figure shown is the expected value (decision 6), which is in effect a mix. (a*) The approved rule to the letter: annual energy and hours from the one drawn model; apartment buildings become an exception to decision 6. (c) Mixed hourly shape and mixed annual energy: the building is the average of up to 20 unit models. (The first draft's (b), mixed shape with one model's annual energy, is withdrawn: it cannot be shown consistently) | (c). The design builds (a) until the owner says otherwise | Recommends (c) | One building of 50 homes, against 50 homes alike on paper. Peak: (a) 2.0 times too high; (a*) 1.9 times, anywhere from 0.65 to 6; (c) 0.92 to 1.07. Annual energy: (a) and (c) 0.99 (0.91 to 1.09); (a*) 0.90 (0.55 to 1.65). For 100 such buildings together all options are within 5% |
| 18 | **Commercial buildings: two labels or three** (5.6) | (a) Three, as for homes: close below 0.03, fair below 0.06, loose from 0.06 or when use or floor area is unknown. (b) Two: "fair" when use and floor area are known, "loose" otherwise; "close" is never used for a commercial building. (The reviewer's wording for the first is "use and size known") | (b) | Proposed two labels: three are "not honest" for commercial buildings | The label on every commercial building. Close and fair do not differ in any of six places: electricity 21 to 23% against 22 to 24% typical; a hundred together 4 to 6% against 5 to 7%. Loose does: 57 to 62%. Only gas separates close from fair (34 to 42% against 43 to 56%) |
| 19 | **One building's hourly profile** (10.1) | (a) The drawn model's profile, scaled fuel by fuel so that its hours add up to the annual figure shown; the peak is given separately as the middle of the candidates' peaks. (b) The average of the candidates' profiles. (c) The drawn model's profile unscaled, with its own annual energy shown beside the expected value | (a) | Raised the problem (the hours did not add up). Has not seen the options | Highest hour of the profile against the true peak, Washington: (a) typically 42 to 49% off for homes, 24 to 31% commercial; (b) 48 to 54% too low for homes, 4 to 17% too low commercial; (c) as (a) within a few points, but two annual figures on one screen. The peak given separately is typically 33 to 40% off for homes and 19 to 26% commercial, leaning neither way |
| 20 | **Calibration when the known values conflict** (9.2, 9.5) | (a) A community total and sector totals that disagree: refuse, or let the sector totals win, or let the community total win. (b) The state-sales switch on and a total from the user: the user's total wins, or refuse both. (c) Counts by use and by tract at once: one way of cutting only, or fit both. (d) A known total that includes buildings the model has no figure for: not applied until the user gives their energy or takes them out, or applied with a warning. (e) The calibrated peak: worked out in each repeat on that repeat's calibrated hours, or the uncalibrated peak times the factor | (a) refuse. (b) the user's total wins. (c) one way of cutting. (d) not applied until resolved. (e) in each repeat | Listed these as undefined. Has not seen the rules | Which factor every building without uploaded data is multiplied by, and so every calibrated figure. (e) matters when some buildings have uploads, because uploads are not scaled |
| 21 | **The census mix as a guide where a detail is blank** (5.3) | (a) Built, switched off until S2-12 has tested it; the owner is then asked. (b) Switched on from the start. (c) Not built | (a) | Listed as an unlisted choice that changes numbers; untested | Which model a building gets wherever a detail is blank, for example a parcel record with no heating fuel. Not tested: it may help, most likely for gas, or hurt where a tract is unlike the place. Every figure in this document is without it |
| 22 | **An empty home's energy as a share of a lived-in home's** (8.3) | (a) Measured for each place and each fuel. (b) Measured for each place, electricity's share used for every fuel. (c) 0.30 everywhere | (a) | Proposed one share per fuel | Residential gas and electricity totals, by up to 1.2%. In Alexandria an empty home uses 31% of the electricity but 16% of the gas |
| 23 | **How few models make a pool too small** (5.3) | (a) Fewer than 30 models of the building's use, as stage 1 uses before it prints a range. (b) A lower limit, such as 10. (c) Never widen | (a) | Listed as an unlisted choice; no view given | Whether a building is matched to models from outside its place. In the test places the limit of 30 widens the pool for grocery and health care in Alexandria (14 models each), small apartment houses in Alexandria (12), attached houses in Richmond (27) and mobile homes. A widened match drifts as decision 5 shows; an unwidened one rests on very few models |
| 24 | **Pass marks for the check against real buildings** (15) | (a) The marks proposed in section 15: a stated range must hold the reported value 70% of the time ("about 8 in 10") or 80% ("about 9 in 10"); one building typically within 60%; a group of 100 within 25%; labels at least 5 points apart; each building type within 25%. Each has a named consequence if missed. (b) Other marks. (c) No marks: judge the result when it comes | (a) | Asked for pass marks to be agreed beforehand. Has not seen these numbers | What happens to the labels, the wording and the method when the check reports. The numbers are the architect's judgement |

**Assumptions that change numbers.** These were in the first draft's text but not on the owner's list. Each is a
setting, marked estimated wherever it is used, and can be changed later without rework. The owner is asked to confirm
or replace each.

| # | Assumption | Where it applies | Its effect | Alternative |
|---|---|---|---|---|
| A1 | **3.3 m per story,** to turn a building's height into stories (4.1) | Only when a file gives a height and no number of stories. Floor area is then footprint area times stories | For a commercial building, energy is in proportion to floor area, so an error in story height passes straight through: if stories are really 4 m high, the building's energy is 20% too high. For a home the effect is smaller and not in proportion. No evidence for 3.3 m; not measured `[verify]` | A different height for homes and for commercial buildings; or no estimate, and the building is loose |
| A2 | **Part of a census tract is shared out by footprint area** (4.4) | Census-tract communities, and footprints with no use (decision 13), when a box takes part of a tract | Takes no account of height: a box holding the tract's tall buildings gets too small a share, a box of low ones too large. Not measured | Footprint area times stories where heights exist; or the count of buildings |
| A3 | **A mixed-use building is matched on its main use only** (4.1) | Shops under flats, and the like, unless the user splits the record | The other use's energy is replaced by the main use's for that floor area. Not measured | Split by the floor areas in the file where it gives them |
| A4 | **The number of buildings, where only homes or floor area are known** (7.4) | Described communities given in homes; census-tract communities | Changes ranges and peaks, not annual energy: the same homes in fewer buildings are less certain and, under option (a) of decision 17, peak higher | The user states the number of buildings |

Also for the owner to confirm, because they are stated limits and not choices:

- **A single building is never known well.** In the trial its electricity is typically 21 to 24% off with use and size
  known and 32 to 40% without heating details or with less; one in ten is more than 60 to 140% off. Gas is worse: 26
  to 56% for a building that uses gas.
- **The trial's errors are a floor.** In the reviewer's judgement, which is not a measurement, a hundred uncalibrated
  real homes should be expected 10 to 25% off, not 3 to 5%, and one real building 40 to 60% off. The first measured
  answer comes from S2-15a after wave 2.
- **Homes' electricity runs 12 to 22% above utility sales** unless calibrated, and nothing in stage 2 reduces that.
- **Results are for 2018 weather only.**

## 1. What stage 2 does

Stage 1 gives a table of modeled buildings for a place (the source pool). Stage 2 turns a user's own definition of a community into a set of those modeled buildings, with a statement of how well they fit.

There are two ways in:

1. **Real buildings.** The user loads a file, maps its columns to the ontology (`docs/reference/mapping-profiles.md`), and selects buildings on a map by clicking one or drawing a box.
2. **A described community.** The user gives a place and a size and adjusts the mix of building types, ages and heating fuels, starting from the local mix.

Screen drafts for both are on the owner's design canvas ("Community energy model: stage 2 screens"). They are drawings, not product code.

## 2. Decisions made by the owner (2026-12-24)

| Topic | Decision |
|---|---|
| Matching | Each real building is matched to modeled buildings by scored closeness, not by exact category match |
| Inputs | Tax or parcel records, footprints only, census tract tables, a hand-entered list |
| Calibration | To known counts and to known annual energy |
| Apartment buildings | One modeled dwelling unit times the unit count |
| Single-building actions | A selector wheel on a selected building: view details, edit details, define from scratch, energy profile, upload data, remove |
| Energy profile per building | Every building's profile can be viewed; the user's own data can replace it where available |
| Time stamps | Fix the end-of-interval time-stamp error (launch plan D1). This changes hourly results and is approved as a methodology change |
| When sources disagree | Order of preference: user edit, hand-entered list, SEED export, parcel records, footprint attributes, census mix |
| SEED | SEED exports are a fifth input, with a shipped mapping profile |
| Column mapping | The model proposes a meaning for each column and each value; the user confirms. A proposal is marked as a guess until confirmed and is never applied silently |

## 3. Rule for user edits and uploads

Edits and uploads change results, so they follow one rule.

1. **The loaded file is never changed.** A user's edits to a building's details, and a building defined from scratch, are stored as a separate layer of overrides keyed by the building's identifier.
2. **Every value keeps its origin.** Each detail of each building carries one of: from the user's file, edited by the user, defined by the user, from the matched model, estimated. The origin is shown wherever the value is shown.
3. **Edits use the ontology.** An edited or defined value must be one the ontology allows for that concept. Blanks are allowed and make the match looser.
4. **An edit triggers a new match** for that building only. The earlier match is kept so the change can be shown and undone.
5. **Uploaded energy data replaces the modeled profile for that building** in its own view and in every total. The modeled profile is kept, so the user can compare the two or switch back.
6. **Less detailed uploads scale the modeled shape.** Monthly bills scale the modeled profile to each month's total; one annual total scales the whole year. Hourly or 15-minute readings replace the profile outright.
7. **Everything can be undone,** one building at a time or all at once.
8. **Every result states what was changed.** Any total, table or download says how many buildings carry user edits and how many use uploaded data, and the downloadable table has a column for each.

## 4. The building record

Sections 4 to 16 replace the draft's sections 4 to 6. What those listed as missing is now either built (hourly
profiles, the time-stamp fix: `docs/reference/hourly-profiles.md`) or designed below.

### 4.1 What a record is

One record describes one real building in ontology terms (`docs/reference/ontology.md`). It is the only thing the
matching step reads. A record is a set of values, and **every value carries its origin** (rule 2 of section 3) and a
note saying exactly where it came from (the file and column, the census table, or the rule that estimated it).

| Field | Concept | Needed? | Where it comes from |
|---|---|---|---|
| Identifier | `building_id` (new) | Required | The source's own id column. If there is none: made from the source's name and the row's position, and kept stable in the store |
| Sector | `sector` | Required for a match | Follows from `building_use`. Unknown use means no single-building match (decision 13) |
| Use | `building_use` | Required for a match | Source, or the user |
| Floor area | `floor_area`, whole building, ft2 | Required for a commercial match better than loose | Source. Else estimated: footprint area times stories |
| Footprint area | `footprint_area` (new), ft2 | Optional | Worked out from the shape |
| Stories | `stories` | Optional | Source. Else estimated from height (height divided by 3.3 m: assumption A1 in the owner's list, with its effect) |
| Homes in the building | `dwelling_units` | Required for an apartment building better than loose | Source. 1 for a single-family home. Else estimated from floor area and the typical unit size of that building use in the place |
| Year built, period | `year_built`, `vintage` | Optional | Source. `vintage` follows from `year_built` |
| Heating fuel and system, cooling system, water heating fuel | as in the ontology | Optional | Source, or the user. Parcel files rarely have them |
| Share of homes empty | `vacant_share` (new), 0 to 1 | Optional | The user, else the census tract's rate (decision 8) |
| Where it is | `latitude`, `longitude` (new), `location_tract`, `location_county`, `location_state` | County required | The shape's centre. The tract is found from the point and the census's tract boundaries. A hand-entered building without a position takes the community's county |
| Known energy | `annual_energy.<fuel>.total` | Optional | A SEED export or a list may give a year's total. It is treated as an uploaded annual total (section 3, rule 6) |
| Derived for matching | unit floor area (homes), size per ft2 | Derived | Section 8.2 |

**Ontology version 2** adds `building_id`, `footprint_area`, `vacant_share`, `latitude` and `longitude`. The two shipped
NREL profiles state the ontology version they were written for, so they are re-issued for version 2 unchanged in
content.

A building with two uses (shops under flats) is one record with its main use, marked. The user can split it into two
records that share the building. The model does not split it itself. This is assumption A3 in the owner's list: the
whole floor area is matched as the main use, so the other use's energy is replaced by the main use's. How much that
moves a total was not measured.

### 4.2 The five origins

The five origins of section 3 are kept exactly: from the user's file, edited by the user, defined by the user, from the
matched model, estimated. A value taken from the census tract's mix, or worked out by a rule (floor area from
footprint), is **estimated**, and its note names the table or the rule.

### 4.3 How each input fills the record

When two inputs give the same detail, the approved order decides: user edit, hand-entered list, SEED export, parcel
records, footprint attributes, census mix. The value that lost is kept and shown as "also reported".

| Input | Fills | How it is read |
|---|---|---|
| **User edit**, or a building defined from scratch | Any detail | The override store (section 11) |
| **Hand-entered list** | Whatever columns it has; typically use, floor area, homes, year, heating | A CSV through a mapping profile (4.5) |
| **SEED export** | Use, floor area, year built, address, and a year's energy by fuel | A shipped mapping profile, `seed_export`. Column names to be checked against a real export `[verify]` |
| **Parcel or tax records** | Use code, floor area, year built, stories, homes | A CSV or the attribute table of a shapefile, through a mapping profile. Joined to footprints by a shared id if there is one, else by position (the parcel's point inside the footprint). Rows that join to nothing are listed, never dropped |
| **Footprints** (shapefile or GeoJSON; chosen by one click or a box) | Shape, footprint area, centre, and any attributes the layer has (height, levels, a use label) | `microgrid.geo` (13.4). A click or a box only selects among loaded footprints; it adds no detail |
| **Census tract mix only** | No single buildings. Counts of homes by building type, year built and heating fuel for the tract | `microgrid.reference.housing_units`, extended to tracts (13.4) |

Several parcel rows on one footprint (condominiums) are added up: homes and floor area are summed, and the record says
how many rows it rests on. One parcel row over several footprints is shared out by footprint area times stories, and
the shared values are marked estimated.

### 4.4 When only the census mix is known

With tract tables alone, or footprints that say nothing about use, there is no honest figure for a single building. The
tract's own figures are used for the group:

- **Homes:** the census count of homes in the tract by building type (the stage 1 decision: counts from the census),
  with the mix of year built and heating fuel from the census where the file is on disk, and energy per home from
  ResStock models reweighted to that mix (7.4).
- **Commercial buildings:** ComStock places its floor area by census tract, so the tract's own rows are used, joined on
  both the 2010 and the 2020 tract codes as stage 1 requires.
- **Part of a tract** (a box over some footprints): the tract's figures times the selected share of the tract's
  footprint area. This share is an estimate and is shown as one. It is assumption A2 in the owner's list: footprint
  area takes no account of height, so a box that holds the tract's tall buildings gets too small a share.

Under decision 13, option (a), a footprint without a use shows "use unknown: give the use to get a figure for this
building". Its area still counts in the share.

### 4.5 Proposing what a column means

Approved: the model proposes, the user confirms, a proposal is a guess until confirmed and is never applied silently.

1. **Reuse first.** The file's column names are compared with every mapping profile the user has confirmed before. An
   exact match of names proposes that profile whole.
2. **Otherwise propose per column**, from three kinds of evidence, each shown to the user:
   - the column's name, against a shipped list of names seen for each concept (`AYB`, `YR_BUILT`, `YearBuilt` for
     `year_built`; `GBA`, `SQFT`, `BLDG_AREA` for `floor_area`; and so on);
   - the values: whole numbers between 1700 and this year look like a year; text that matches allowed values looks
     like that category; positive numbers are tested against the usual size of floor areas, in ft2 and in m2, and
     both units are offered when the values fit either;
   - for a category, each distinct value against a shipped list of value names (`Gas` for `natural_gas`,
     `Hot Water Rad` for `boiler`). A value with no proposal is shown as unmapped.
3. **The user confirms** each column and each value, or changes it, or leaves it out. A column left unconfirmed is not
   used and is listed in the import report.
4. **The result is an ordinary mapping profile** (`docs/reference/mapping-profiles.md`), saved with the community and
   offered again for the next file with the same columns. The strict profile loader is unchanged: a proposal is a
   separate object and becomes a profile only when confirmed.

No outside service and no language model takes part: the lists are files in the repository and the tests are simple
rules. The lists start from the test places' own files and grow by code change.

## 5. Matching

### 5.1 What is compared

A real building is compared with every model in its pool, detail by detail. Each comparison gives a distance from 0
(the same) to 1 (as different as can be).

| Detail | How the distance is measured |
|---|---|
| `building_use`, `heating_fuel`, `heating_system`, `cooling_system`, `water_heating_fuel` | 0 if equal, 1 if not |
| `vintage` (six periods in order) | Periods apart, divided by 5 |
| `floor_area`, `stories`, `dwelling_units` | The difference of the logarithms, divided by the spread of that detail in the five states (from the 5th to the 95th percentile), and at most 1. So 1,000 against 2,000 ft2 counts the same as 10,000 against 20,000. **The spread is the five states' in every place**, never the place's own (see below) |
| A detail the real building does not have | A fixed **cost of a blank**: the average distance between two buildings picked at random from the five states. So not knowing a detail costs as much as an average mismatch, as rule 3 of section 3 requires ("blanks make the match looser") |

Homes are compared on a home's own floor area (8.2). Homes are matched only with ResStock models and commercial
buildings only with ComStock models. Tenure is not a matching detail; empty homes are handled in 8.3.

**One rule for the spread (corrected after review).** The spreads are fixed numbers, shipped beside the weights. For
homes: floor area, a factor of 5.3 between the 5th and 95th percentile; homes in the building, a factor of 67;
stories, a factor of 3. For commercial buildings: floor area, a factor of 150; stories, a factor of 8. The first
draft stated this rule, but its trial scripts divided by each place's own spread. A place's own spread is narrower,
so the same two buildings looked further apart and yet more of them were labelled close (5.6). Every figure in this
section now comes from scripts that use the stated rule (16.3). A fixed spread also means that a building's score
does not change when its pool is widened.

**The score** of a building against a model is the sum of each distance times that detail's weight. Weights add up to
1, so the score runs from 0 (a twin) towards about 0.5 (homes) or 0.7 (commercial) when nothing is known.

### 5.2 The weights (decision 1)

**Proposal: let the data set them.** For each sector, ask how much of the difference in energy use between models each
detail explains, in the tables of all five states (62,109 lived-in homes; 11,872 different commercial models, which
count 13,524 times because a model can have rows in more than one state). Energy use means
electricity and all fuels, per home for homes and per square foot for commercial buildings, on a logarithmic scale.
The share of each detail is its average gain in explained variation over every order in which the details can be
added (the Shapley method), so two details that say the same thing share the credit. The weight is the average of the
electricity share and the all-fuels share.

Together the details explain 74% (electricity) and 81% (all fuels) of the variation among homes, and 74% and 80% among
commercial models.

| Detail | Homes: weight | Homes: cost of a blank | Commercial: weight | Commercial: cost of a blank |
|---|---|---|---|---|
| Floor area | 0.24 | 0.085 | 0.10 | 0.027 |
| Building use | 0.17 | 0.102 | 0.80 | 0.630 |
| Heating fuel | 0.15 | 0.091 | 0.025 | 0.012 |
| Heating system | 0.12 | 0.074 | 0.03 | 0.018 |
| Homes in the building | 0.08 | 0.026 | not used | |
| Water heating fuel | 0.08 | 0.045 | 0.013 | 0.007 |
| Cooling system | 0.07 | 0.046 | 0.013 | 0.004 |
| Period built | 0.04 | 0.016 | 0.012 | 0.005 |
| Stories | 0.04 | 0.016 | 0.010 | 0.002 |
| Nothing known | | 0.50 | | 0.70 |

Worked out for DC alone and Philadelphia alone the order is the same: floor area 0.28 and 0.35 for homes, building use
0.74 and 0.71 for commercial buildings. One set of weights per sector is therefore proposed for every place.

What the table says in plain words: for a commercial building, its use is nearly everything, then its size. For a
home, size and how it is heated matter most, and the year it was built matters little once those are known.

**Does it help?** In the leave-one-out trial (5.6), electricity, 20 candidates, for the figure shown (the expected
value, 7.3). First figure: all details known. Second: a parcel record.

| | One building, typical error | Total of 100 picked as a real place would be, typical error |
|---|---|---|
| DC commercial: weights from data | 21% / 22% | 4% / 5% |
| DC commercial: all equal | 25% / 23% | 5% / 5% |
| DC commercial: same use, then nearest floor area | 22% / 22% | 5% / 5% |
| Philadelphia commercial: weights from data | 22% / 24% | 7% / 7% |
| Philadelphia commercial: all equal | 26% / 24% | 10% / 7% |
| Philadelphia commercial: same use, then nearest floor area | 24% / 24% | 7% / 7% |
| DC homes: weights from data / all equal | 22% / 22% (all details); 32% / 33% (parcel) | 3% / 3%; 4% / 4% |
| Philadelphia homes: weights from data / all equal | 22% / 22%; 33% / 34% | 3% / 3%; 4% / 4% |

**How much to read into the weights** (the reviewer's point, accepted). They are sound and repeatable, but they are not
finely tuned, and should not be presented as if they were:

- For homes they buy nothing over equal weights.
- For commercial buildings the gain is modest, and only when every detail is known. With a parcel record a rule as
  simple as "same use, then nearest floor area" does as well. The 0.80 in effect says "same use always wins".
- The weights answer "what explains energy use", not "what gives the best match", and they were worked out for
  electricity and all fuels. Worked out for gas alone, heating fuel would weigh 0.32 for homes, not 0.15, and building
  use 0.61 for commercial buildings, not 0.80 (the reviewer's figures). This is one reason gas is matched worse than
  electricity (5.6).

The weights, the blank costs, the thresholds of 5.6 and the number of candidates live in one shipped file,
`src/microgrid/matching/weights.yaml`, with the evidence beside each figure, and a script reproduces them from the
tables (S2-5). They change only when the evidence does, like `coverage.yaml` in stage 1.

### 5.3 The pool (decision 5)

The pool is the set of models a building may be matched to.

1. **The place's own models first.** Homes: ResStock models of the community's county or named city. Commercial:
   ComStock models with rows in the community's tracts or county; a model's weight is the sum of its rows there.
2. **Wider only when needed.** If the place has fewer than 30 models of the building's use (the same limit stage 1
   uses before it prints a range), the pool grows to the county, then for ComStock to NREL's sampling region inside the
   state, then to the state. It never leaves the state (the owner's decision of 2026-12-24). The limit of 30 is
   decision 23. In the test places it widens the pool for: grocery and health care in Alexandria (14 models each);
   two-to-four-home buildings in Alexandria (12); attached houses in Richmond (27); mobile homes in Philadelphia,
   Richmond and Cuyahoga County (3 to 12). Every other use in the six test places has 30 or more.
3. **A widened match is marked** on the building and counted in every total ("412 of 9,300 buildings were matched to
   models from outside the place").

**Evidence for staying local** (20 candidates, the expected value). Philadelphia's 2,416 lived-in homes, matched to
Pennsylvania models from outside the city: a single home is matched as well as before when its details are known
(typically 22% off either way), but the city's total drifts, because homes elsewhere in the state are larger and
heated differently. Gas drifts most.

| Philadelphia homes matched to | All details known: total electricity / gas | Parcel record only | Use only |
|---|---|---|---|
| Philadelphia's own models | -1.1% / +2.7% | -0.8% / +1.9% | 0.0% / +0.3% |
| The rest of Pennsylvania (17,949 models) | -5.4% / +11.3% | +3.4% / -15.4% | +12.8% / -23.7% |
| All of Pennsylvania together | -2.5% / +8.6% | +3.6% / -9.2% | +9.1% / -16.8% |

So a building matched in a widened pool (decision 23) carries a drift of this size, which is why it is marked.

**Sample weights.** NREL gives every model a weight: how many real buildings it stands for. Among a building's
candidates, a model is drawn in proportion to its weight. So where the real building's details are blank, the draw
follows the place's own mix.

**The census mix as a prior.** Where a detail is blank and the census has a tract table for it (building type, year
built, heating fuel), each candidate's chance is multiplied by the tract's share of the candidate's value divided by
the pool's share of it. A parcel record with no heating fuel in a tract that the census says is 80% gas is then drawn
mostly from gas-heated models. This step is designed but **not yet tested**: the trial had no tract to hide (S2-12
tests it). It changes which model a building gets wherever a detail is blank, so whether it is switched on before it
is tested is decision 21. Every figure in this document was produced **without** it.

**Hourly profiles are stored for five places only** (DC and four counties). A model from a wider pool may have no stored
profile. Its profile is then fetched and reduced on demand by the existing downloader (about 145 KB kept per model). If
that is not possible, the building keeps its annual figure and shows "no hourly profile stored for this model".

### 5.4 Candidates, ties and chance (decision 3)

- A building's **candidates** are its 20 nearest models by score. Models that tie with the twentieth are all kept, so
  when little is known the candidates are every model that fits what is known.
- **One model is drawn** from the candidates, in proportion to weight (times the census prior). It supplies the
  building's hourly profile and the details shown as "from the matched model".
- **The draw is seeded.** Each building's random numbers come from the community's seed and the building's own
  identifier, so the same community always gives the same result, and adding or removing another building does not
  change this building's draw.
- **The building's score** is the average score of its candidates, weighted like the draw.
- The candidates also give the building its **range** (10.1): either the 5th to 95th percentile of their energy, or
  the lowest to the highest (decision 3).

**Why 20.** In the trial, for Washington and Philadelphia, electricity, all details known:

| Candidates | One building, typical error: the expected value, homes / commercial | The same for the one drawn model | Range held the true value: 5th to 95th | Range held the true value: lowest to highest | Range of a total of 100 held the true total (draws only) |
|---|---|---|---|---|---|
| 1 | 26 to 27% / 22 to 24% | 27 to 29% / 23 to 24% | no range possible | no range possible | not possible |
| 5 | 23% / 21% | 29 to 30% / 25% | 62 to 69% | 68 to 69% | 68 to 83% |
| 20 | 22% / 21 to 22% | 30% / 27 to 28% | 81 to 82% | 91 to 92% | 71 to 87% |
| 50 | 22 to 23% / 22 to 24% | 31% / 30 to 31% | 86 to 89% | 96 to 97% | 67 to 83% |

Two things follow. The figure shown, the expected value, is as near with 20 candidates as with 5: the first draft's
"fewer candidates are a little nearer" was true only of the one drawn model. And with 20 the 5th to 95th range is
somewhat narrow: about 8 in 10, not 9 in 10.

**The reviewer's improvement (decision 3, option d).** Show the lowest to the highest of the 20 candidates instead. It
held the true value 91 to 94% of the time in every case the reviewer tried, and 91 to 92% in the rerun above, so it
can honestly be called "about 9 in 10". It costs nothing to compute. Its price is a wider range, and one caution: when
little is known about a building, many models tie and all are kept, so the lowest to highest becomes the spread of
every model of that use. That is honest, but it is wide (5.6 gives the widths).

### 5.5 Size: what is scaled (decision 4)

- **Commercial building:** the matched model's energy per square foot times the real building's floor area, hour by
  hour. If the floor area is unknown the model is used as it is and the match is loose.
- **Home:** the matched unit model as it is. Floor area is the detail with the largest weight, so the model is already
  about the right size, and a home's energy does not grow in step with its area.

| 20 candidates, the expected value; all details known, then a parcel record | Electricity total of all | Total of 100 picked as a real place would be: typical error |
|---|---|---|
| DC commercial, scaled by floor area / not scaled | -0.2% / -3.0%; -1.4% / -5.3% | 4% / 8%; 5% / 7% |
| Philadelphia commercial, scaled / not scaled | +2.7% / -4.2%; +0.6% / -3.1% | 7% / 8%; 7% / 8% |
| DC homes, not scaled / scaled | -0.9% / +5.8%; -0.8% / +2.0% | 3% / 6%; 4% / 4% |
| Philadelphia homes, not scaled / scaled | -1.1% / +3.8%; -0.8% / +0.7% | 3% / 4%; 4% / 4% |

Not scaling commercial buildings hurts most when the hundred are picked with equal chance from the models (typical
error 10 to 15% against 3 to 5%), because large buildings then weigh more.

### 5.6 The leave-one-out trial, and close, fair and loose (decisions 2 and 18)

**The trial.** Each model of a place is treated in turn as a real building whose energy we happen to know. Some of
its details are hidden, it is matched to the place's other models, and the match's energy is compared with its own.
Hidden details follow the inputs: all details known; a parcel record (use, floor area, period built, stories, homes);
a parcel record plus heating fuel; a footprint with a use; use only; nothing. Four more rounds hide each detail at
random to fill the scores in between. "Typical error" is the median: half the buildings are nearer, half further.
"9 in 10 within" is the error that nine buildings in ten stay under.

**Four things changed in this table after the review.**

1. **It reports the figure that will be shown.** Annual energy is shown as the expected value over the candidates
   (decision 6). The first draft's table gave the error of the one drawn model, which is larger (in brackets below).
2. **Gas is beside electricity.** Gas is calibrated (decision 10) and shown, and it is matched much worse.
3. **A hundred buildings are picked as a real place would be,** by sample weight. The first draft picked models with
   equal chance, but one commercial model can stand for many real buildings, so that flattered some rows and
   distorted others. Homes hardly change.
4. **Distances use the five-state spread** (5.1). Scores moved a little; errors hardly at all.

**Result by what is known** (20 candidates, weights from data, average of five seeds):

| Place, sector | Known | Score | Electricity, one building: typical error (drawn model) | 9 in 10 within | Electricity, total of 100: typical | 9 in 10 within | Gas, one building that uses gas: typical | Gas wrongly present or absent | Gas, total of 100: typical | 9 in 10 within |
|---|---|---|---|---|---|---|---|---|---|---|
| DC homes (1,134) | All details | 0.08 | 22% (29%) | 61% | 3% | 8% | 34% | 17% | 5% | 12% |
| | Parcel record and heating fuel | 0.20 | 24% (31%) | 62% | 3% | 9% | 31% | 18% | 6% | 14% |
| | Parcel record | 0.28 | 32% (40%) | 95% | 4% | 10% | 45% | 41% | 7% | 18% |
| | Footprint and use | 0.30 | 33% (42%) | 100% | 4% | 10% | 47% | 42% | 7% | 17% |
| | Use only | 0.40 | 33% (43%) | 108% | 4% | 10% | 48% | 42% | 7% | 18% |
| | Nothing | 0.50 | 40% (49%) | 141% | 5% | 12% | 66% | 44% | 9% | 24% |
| Philadelphia homes (2,416) | All details | 0.05 | 22% (31%) | 64% | 3% | 6% | 28% | 11% | 4% | 10% |
| | Parcel record and heating fuel | 0.18 | 24% (33%) | 74% | 3% | 7% | 26% | 12% | 5% | 12% |
| | Parcel record | 0.27 | 33% (40%) | 100% | 4% | 9% | 31% | 24% | 5% | 13% |
| | Footprint and use | 0.30 | 33% (41%) | 102% | 4% | 9% | 32% | 24% | 5% | 12% |
| | Use only | 0.40 | 36% (45%) | 116% | 4% | 10% | 37% | 24% | 6% | 14% |
| | Nothing | 0.50 | 37% (47%) | 124% | 4% | 10% | 43% | 26% | 6% | 15% |
| DC commercial (1,662) | All details | 0.02 | 21% (27%) | 66% | 4% | 11% | 39% | 11% | 9% | 22% |
| | Parcel record | 0.045 | 22% (30%) | 67% | 5% | 13% | 56% | 33% | 13% | 32% |
| | Footprint and use | 0.048 | 22% (29%) | 66% | 5% | 12% | 56% | 32% | 13% | 31% |
| | Use only (no floor area) | 0.074 | 74% (85%) | 490% | 16% | 41% | 80% | 34% | 21% | 62% |
| | Footprint, no use | 0.68 | 37% (45%) | 112% | 6% | 14% | 72% | 39% | 20% | 50% |
| | Nothing | 0.70 | 76% (90%) | 690% | 17% | 44% | 85% | 39% | 23% | 69% |
| Philadelphia commercial (1,753) | All details | 0.02 | 22% (28%) | 70% | 7% | 16% | 43% | 15% | 10% | 31% |
| | Parcel record | 0.045 | 24% (30%) | 71% | 7% | 16% | 51% | 32% | 12% | 30% |
| | Footprint and use | 0.048 | 24% (32%) | 72% | 7% | 16% | 50% | 32% | 11% | 29% |
| | Use only (no floor area) | 0.074 | 76% (87%) | 386% | 18% | 52% | 82% | 32% | 21% | 60% |
| | Footprint, no use | 0.68 | 40% (51%) | 105% | 11% | 26% | 65% | 36% | 15% | 40% |
| | Nothing | 0.70 | 77% (91%) | 337% | 21% | 59% | 83% | 36% | 23% | 69% |

"Gas wrongly present or absent" is the share of buildings whose one drawn model has gas when the building has none, or
the reverse. All fuels together, one building, the figure shown: 20 to 23% typical when use and size are known, for
homes and commercial buildings alike.

**How the hundred are picked matters for commercial buildings.** With equal chance instead of by weight, the same
figures are: electricity with use and size known, 3 to 5% typical (9 in 10 within 8 to 12%); gas 9 to 29% typical (26
to 56%), worst in Philadelphia; and "use only", 35 to 55% typical, almost all of it a one-sided error (-33% and -58%)
that is +9% and +2% when picked by weight (the reviewer's figures). The first draft's "use only: 33 to 57%" was
mostly this effect.

**What this shows.**

1. **One building is never known well.** With every detail known and a near twin among the models, the electricity
   shown for a single building is typically 21 to 22% off, and one in ten is more than 60 to 70% off. Two buildings
   alike on paper differ this much in the models, because of who uses them and how.
2. **Groups are known much better, for electricity.** A hundred buildings picked as a real place would be are
   typically within 3 to 5% for homes, whatever is known (9 in 10 within 6 to 12%), and 4 to 7% for commercial
   buildings with a use and a floor area (9 in 10 within 11 to 16%).
3. **Gas is known much worse.** For one building that uses gas the figure is typically 26 to 56% off. A parcel record
   says nothing about heating, so the drawn model has gas where the building has none, or the reverse, for 24 to 41% of
   buildings. A hundred buildings are typically within 4 to 7% for homes (9 in 10 within 10 to 18%), but only within 9
   to 13% for commercial buildings (9 in 10 within 22 to 32%). The first draft's sentence "a hundred buildings are
   within 4 to 7%, whatever is known" is not true for gas.
4. **For homes, heating fuel is the detail worth asking for.** A parcel record alone leaves a home's electricity 32 to
   33% off; adding only the heating fuel brings it to 24%, and halves the share of homes given gas wrongly. The
   screens should ask for it first.
5. **For commercial buildings, use and floor area are what matter.** Without floor area a single building is about
   75% off and a hundred together 16 to 18%. Heating and age add little for electricity: 21 to 22% against 22 to 24%.
   They matter for gas: 39 to 43% against 51 to 56%.

**Proposed thresholds.** The score moves in steps, because each missing detail adds its fixed cost. The lines are put
between the steps:

| Label | Homes | Commercial (three labels; decision 18 proposes two) | What it means in practice |
|---|---|---|---|
| **Close** | Score below 0.10 | Score below 0.03 | All or nearly all details known, and the nearest models are near twins |
| **Fair** | 0.10 to below 0.33 | 0.03 to below 0.06 | Use and size known; heating or other details missing, or no near twin |
| **Loose** | 0.33 or more | 0.06 or more, **or use unknown, or floor area unknown** | Use only, or less |

For homes, a unit count that had to be estimated for an apartment building also makes the match loose, because the
count multiplies the result.

**The labels checked on six places** (pooled over all the rounds above; one building, typical error of the figure
shown, with the drawn model's in brackets):

| Place, sector | Fully described buildings labelled close | Close: electricity; gas | Fair: electricity; gas | Loose: electricity; gas |
|---|---|---|---|---|
| DC homes | 66% | 20% (28%); 30% | 26% (34%); 39% | 34% (43%); 54% |
| Philadelphia homes | 82% | 21% (30%); 25% | 27% (36%); 30% | 35% (44%); 40% |
| Richmond homes (369 models) | 40% | 17% (27%); 27% | 26% (36%); 48% | 37% (48%); 62% |
| Alexandria homes (284 models) | 23% | 20% (24%); 40% | 26% (35%); 43% | 33% (40%); 53% |
| Cuyahoga County homes | 85% | 19% (26%); 21% | 25% (32%); 24% | 32% (41%); 34% |
| Maryland homes (3,000 of 9,000) | 85% | 20% (28%); 33% | 26% (34%); 46% | 38% (47%); 57% |
| DC commercial | 84% | 21% (27%); 39% | 22% (28%); 53% | 59% (73%); 76% |
| Philadelphia commercial | 76% | 22% (30%); 40% | 23% (30%); 50% | 62% (76%); 75% |
| Richmond commercial | 79% | 21% (28%); 42% | 22% (29%); 54% | 61% (74%); 76% |
| Alexandria commercial | 74% | 23% (29%); 40% | 23% (30%); 49% | 57% (74%); 76% |
| Cuyahoga County commercial | 84% | 21% (26%); 34% | 24% (32%); 43% | 58% (74%); 71% |
| Maryland commercial | 79% | 22% (28%); 39% | 22% (30%); 56% | 60% (74%); 75% |

A hundred buildings of one label, picked by weight, electricity, typical error: homes 2% close, 3 to 4% fair, 4 to 5%
loose; commercial 4 to 6% close, 5 to 7% fair, 13 to 17% loose.

**Which places are independent checks (corrected).** The lines were set on Washington and Philadelphia and tested on
the same data there. The first draft called Richmond, Alexandria and Cuyahoga County places "not used to set the
lines". That is right for homes. For commercial buildings it is not: 1,256 of Richmond's 1,410 commercial models and
1,052 of Alexandria's 1,101 are Washington's own models, so those two rows repeat Washington's. The independent
checks for commercial buildings are Cuyahoga County and Maryland (added by the reviewer). Both agree, so the
conclusion stands on two places, not three. The weights and blank costs come from all five states, so no place is
wholly independent of them; they barely differ by state.

**What the table says about the labels.**

- **Homes: three labels do tell buildings apart,** in all six places: 17 to 21%, 25 to 27%, 32 to 38% for electricity.
- **Commercial: close and fair are the same** (21 to 23% against 22 to 24%). Only loose differs (57 to 62%). The
  reviewer judges three labels not honest for commercial buildings and proposes two. That is **decision 18**. The one
  thing the close line does separate is gas: 34 to 42% against 43 to 56%.
- **Fewer fully described homes are close than the first draft said** (corrected). Under the stated distance rule:
  66% in Washington (the draft said 77%), 82% in Philadelphia, 85% in Cuyahoga County and Maryland, 40% in Richmond
  (42%) and 23% in Alexandria (32%). The cause is a small pool: with 284 models a near twin often does not exist.

Option B of decision 2 (fair ends at 0.20 for homes) would call a parcel record without heating fuel loose. That is
truer to the electricity errors (32 to 33% against 24%) but would label nearly every real file loose and stop the
label from telling buildings apart. Under A the screen says instead what to add: "add heating fuel to improve this
match".

**The ranges** (decision 3; all details known and a parcel record; Washington, Philadelphia, Cuyahoga County):

| | 5th to 95th of the candidates held the true value | Lowest to highest held it | Range of a total of 100, from full repeats, held the true total |
|---|---|---|---|
| Homes, electricity | 82 to 86% | 91 to 94% | 87 to 94% |
| Homes, gas (buildings that use gas) | 79 to 91% | 91 to 96% | not measured |
| Commercial, electricity | 77 to 82% | 91 to 92% | 77 to 92%, lowest in Philadelphia and Cuyahoga County |
| Commercial, gas | 78 to 85% | 91 to 92% | not measured |

How wide the two ranges are, for the median building, relative to the figure shown (electricity; Washington and
Philadelphia averaged):

| Known | Candidates | 5th to 95th | Lowest to highest |
|---|---|---|---|
| Homes, all details | 20 | -40% to +50% | -47% to +72% |
| Homes, parcel record | 21 to 22 | -52% to +78% | -60% to +119% |
| Homes, use only | 600 to 1,400 (every model of that use) | -59% to +99%; held the truth 90% | -75% to +350%; held it 99 to 100% |
| Commercial, all details | 20 | -37% to +49% | -45% to +63% |
| Commercial, parcel record | 21 | -40% to +57% | -48% to +76% |
| Commercial, use only (no floor area) | 200 to 260 | -85% to +290%; held the truth 73 to 78% | -91% to more than +1,500%; held it 99% |

So the lowest to highest is a sound "about 9 in 10" where a building has its 20 or so candidates, and is uselessly
wide where ties bring in hundreds. Decision 3, option (d), therefore uses it only in the first case.

### 5.7 What the trial does not show

- **It compares models with models.** A real building differs from every model in ways the models do not hold. Real
  errors will be larger: **the trial's errors are a floor.** S2-15a and S2-15b measure them against real buildings'
  reported annual energy.
- **What to expect instead (the reviewer's judgement, not a measurement).** For homes one part is measured: the
  models run 12 to 22% above utility sales, and that part does not cancel in a group. The reviewer therefore expects
  a hundred uncalibrated real homes to be 10 to 25% off, not 3 to 5%, and one real building 40 to 60% off, not 21 to
  33%. Both ranges are the reviewer's judgement. The architect has no evidence against them and no better figure.
  They should be read beside every table in this section.
- **The groups were picked at random.** A real street has similar buildings with similar habits, so its errors do not
  cancel as well as a random hundred's do.
- **Totals in the trial cannot show a bias of the models themselves.** Stage 1 found homes' electricity 12 to 22% above
  utility sales. Matching inherits that in full (8.3, 9.4).
- **The typical error hides a tail.** One building in ten is further off than the "9 in 10 within" column, and that
  column is 60 to 100% for electricity and higher for gas.
- **Peaks** were tried for Washington only (10.3).
- **The census prior** of 5.3 was not tried.
- **The alternatives of decision 4 and decision 5** were rerun by the architect (5.3, 5.5) but not by the reviewer.

## 6. Missing details: summary of the rules

| Situation | What happens | Label |
|---|---|---|
| A detail is blank | Its fixed cost is added to the score; candidates are drawn by weight and the census prior | As the score says |
| Use unknown | No single-building match. The group's total comes from the tract mix (4.4) | "Use unknown" (decision 13) |
| Commercial floor area unknown and no footprint | Matched on use; the model is taken as it is | Loose |
| Apartment building, number of homes unknown | Estimated from floor area; marked estimated | Loose |
| A use ComStock has no models for (churches, theatres, repair shops, stand-alone laboratories, industry) | Not matched to "other". Listed as "not modelled", counted in every total's notes | No figure |
| Fewer than 30 models of the use in the place | Pool widened (5.3, decision 23) | As the score says, and marked "wider pool" |


## 7. Method by size

### 7.1 Three sizes, one method

| Size | Method | What the user gets |
|---|---|---|
| One building | Matched by itself (section 5) | Its matched model, label, annual energy with a range, and an hourly profile presented as an example of a building like this |
| Tens to about 2,000 buildings per sector | Each building matched by itself; totals from 200 repeats | Per-building results, totals with ranges, shares by label |
| More than about 2,000 (to a city of 200,000) | By group: buildings alike in their known details share one set of candidates, and the models are reweighted. The per-building part of the range is added (7.4) | Totals and breakdowns with ranges. Any single building can still be opened and is then matched by itself |

The switch (decision 7) is counted per sector, because homes and commercial buildings are matched separately.

**The method depends on size only, not on how the community was defined (corrected after review).** The first draft
sent every described community and every census-tract community through the group method, whatever its size, and
the group method's range left out the chance element of single buildings. The reviewer tested this on communities of
100 buildings: the stated range held the true total 38 to 53% of the time, where building by building it held 85 to
92%. The draft's own example, 300 rowhouses and 40 shops, fell in that case. Now:

- A described or census-tract community **below the switch** is turned into a list of notional buildings, one for
  each building in each group, and worked out building by building (7.2), exactly like a real file. Its ranges and
  its peaks then come from draws, as decision 6 requires.
- **Above the switch** every community is worked out by group, and the range always includes the per-building part
  (7.4, step 5).

### 7.2 Building by building (below the switch)

Each building gets its 20 candidates once. A **repeat** is one full pass that (1) resamples the pool's models the way
stage 1 does for its ranges (`docs/reference/stock-ranges.md`: whole models for homes; within NREL's groups, floor area
held, for commercial), which changes the candidates' weights, and (2) draws one candidate for every building. 200
repeats are run. Repeat 0 uses the pool as it is and gives the model shown on each building.

### 7.3 The figure shown, and its range (decision 6)

- **Annual energy**, and the **average hourly shape** of a total: the expected value, that is each candidate's value
  times its chance, added up. It does not move with the seed.
- **Peak demand** and anything else that depends on hours falling together: worked out inside each repeat; the middle
  value of the 200 is shown.
- **The hours shown always add up to the annual figure shown** (corrected after review; the first draft showed a
  single building's annual energy as the expected value and its hours from the one drawn model, which do not add up).
  For a total, the average hourly shape adds up by construction. For one building see 10.1 and decision 19.
- **The highest hour of the average shape is below the peak shown,** because an average of possibilities is smoother
  than any one of them. For 10 homes it is about 25% below, for 100 homes about 5%, for 10 commercial buildings 2 to
  4% (10.3). The screen says so beside the chart: "average of the possible profiles; the peak is given separately".
  The alternative, charting one repeat scaled to the annual figure, is option (d) of decision 6.
- **The range** of any figure: the 5th to 95th percentile of the 200 repeats. It joins the two chance elements properly,
  because both happen inside each repeat: which models NREL happened to simulate, and which candidate a building got.

### 7.4 By group (above the switch, described communities, census tracts)

1. **Group.** Buildings with the same known details form a group. Floor area, stories and number of homes are put in
   bands first (floor area in steps of 10%).
2. **Match the group** once, as one building would be (candidates and chances as in 5.4).
3. **Reweight.** Each model receives a weight for the community: for homes, the group's number of homes times the
   model's chance in that group, added over groups; for commercial buildings, the group's floor area times the chance,
   divided by the model's floor area.
4. **Add up.** Annual energy is the weights times the models' energy. The hourly load is the same weights times the
   stored hourly profiles (`microgrid.profiles.load_weighted_total`).
5. **Range (corrected after review).** 200 repeats. Each repeat resamples the models (step 1 of 7.2) and then adds
   the per-building part, without drawing a model for any building:

   total in repeat r = sum over groups of n x m + z x square root of (sum over groups of n x s2)

   where n is the number of buildings in the group, m and s2 are the average and the variance of one building's
   value over the group's candidates in that repeat (sized as in 5.5; for a building of several homes, 8.1), and z is
   one standard normal number per repeat, taken from the community's seed. The range is the 5th to 95th percentile of
   the 200 totals. The same formula serves any breakdown. Because the second term is always there, the range is the
   same on both sides of the switch (7.5); at 2,000 buildings it adds little, at 100 it is most of the range.

**Measured** (split-half test as the reviewer's: a community taken from one random half of a place's models, matched
on a parcel record to the other half; 60 splits; how often the range held the true electricity total, and its
half-width):

| Community | By group as first drafted | By group with the per-building part | Building by building |
|---|---|---|---|
| 40 homes, DC / Philadelphia | 48% / 40% (plus or minus 4%) | 82% / 90% (14%) | 90% / 87% (14%) |
| 100 homes | 48% / 57% (4%) | 83% / 90% (9%) | 82% / 87% (9%) |
| 300 homes | 50% / 58% (3 to 4%) | 78% / 85% (6%) | 80% / 87% (6%) |
| 40 commercial buildings | 38% / 37% (6 to 8%) | 85% / 85% (17 to 21%) | 82% / 85% (17 to 22%) |
| 100 commercial buildings | 47% / 40% (5 to 7%) | 80% / 85% (11 to 16%) | 80% / 85% (12 to 16%) |
| 300 commercial buildings | 52% / 63% (5 to 6%) | 80% / 78% (8 to 11%) | 82% / 82% (8 to 11%) |

With 60 splits each percentage is good to about 5 points. The corrected range holds the truth about 8 times in 10,
the same as building by building, and that is what is said beside it. The test is harsh on purpose: the "real"
buildings come from a different half of the models than the pool.

**A described community** ("300 rowhouses and 40 small shops in Richmond, more of them heated by electricity than
usual") starts from the place's own mix. It must say how many **buildings** it has, not only how many homes, because
the range and the peak depend on it: "200 apartments" in 4 buildings is less certain than in 40. Where the user gives
only homes, the number of buildings is estimated from the place's typical homes per building for that use, and shown
as estimated (assumption A4). The user's edits to the shares of building use, period built and heating fuel
are met by reweighting the place's models until each edited share is met (a standard method that adjusts one share
after another, repeatedly, until all hold). A share that no model in the pool can supply is refused with the reason.
Shares that cannot hold together (every home heated by electricity, and every home with a gas boiler) are refused
too: if after 100 rounds any edited share is still more than half a point from its target, the description is
refused, the shares that could not be met are named, and nothing changes.
The community's size then scales the weights. **Census tracts only** is the same thing with the shares taken from the
census tables and the count of homes from the census (4.4). There the number of residential buildings is estimated
from the census's size bands (homes divided by the middle of the band), and the number of commercial buildings is
the sum of the ComStock weights of the tract's rows; both are marked estimated (assumption A4). They affect ranges
and peaks, not annual energy.

### 7.5 Continuity at the switch

- **The answer does not jump.** The expected value of 7.3 and the weighted sum of 7.4 are the same arithmetic, apart
  from the 10% bands.
- **The range does not jump (corrected).** Both sides run the same resampling of models, and both now include the
  per-building part: below the switch by drawing, above it by the formula of 7.4. In the reviewer's measurement the
  two ranges at 2,000 buildings were plus or minus 4.3% against 4.0% for DC homes and 5.3% against 4.6% for DC
  commercial buildings before the correction; the correction closes that gap. The per-building part alone is plus or
  minus 1.5 to 2.1% for 2,000 homes and 2.3 to 2.5% for 2,000 commercial buildings (the reviewer's figures).
- **Peaks are not demonstrated.** Below the switch peaks come from draws, above it from the reweighted profile, which
  is an average and so somewhat low: about 5% for 100 homes, less for more. That the gap is small at 2,000 is
  plausible but has not been measured. Before the switch is trusted, S2-7b measures one community at 500, 1,000,
  2,000 and 5,000 buildings by both methods: annual energy, the width of the range, the peak and its hour; once for a
  community with a few very large buildings and once for one that is mostly apartment buildings, because by group an
  apartment building is a mix and building by building, under the approved rule, it is one model (8.1). Annual energy
  must agree within 1% and the peak within 2%. If the peak does not, the switch moves up until it does, and the owner
  is told.
- **A building opened inside a large community** is matched by itself with the usual seed rule, so it shows what it
  would show in a small community.

## 8. Homes

### 8.1 One unit model times the number of homes (approved)

A ResStock model is one home. A residential building's energy is its matched unit model times its number of homes, in
every hour. A single-family home is the case of one home.

**What this costs, measured** (DC, 605 lived-in apartment models, electricity). One model for all homes means all homes
peak in the same hour:

| | Peak, against the same number of different unit models | Annual energy, against the same |
|---|---|---|
| One building of 10 homes | typically 1.8 times as high (5th to 95th percentile: 0.5 to 5.8) | |
| One building of 50 homes | 2.6 times (0.7 to 7.3) | 0.95 (0.40 to 1.97) |
| 5 buildings of 50 homes | 1.8 times (1.0 to 2.9) | 0.98 (0.68 to 1.43) |
| 20 buildings of 50 homes | 1.2 times (0.9 to 1.6) | 0.99 (0.84 to 1.19) |
| 100 buildings of 50 homes | 1.05 times (0.9 to 1.2) | 1.00 (0.94 to 1.08) |

The comparison is with a random mix of DC apartment homes; homes in one real building are more alike than that.
Against 50 homes that are alike on paper (each drawn from the building's own candidates) the factor for one building
is 2.0, not 2.6 (below). Either way, for one apartment building the peak is typically about twice too high, and the
annual energy of one drawn model is as uncertain as a single home's. Over many buildings both effects fade. The
approved decision already requires the overstated peak to be stated on every result; with this measurement it can be
stated with its size.

**Decisions 6 and 17 against the approved rule (set out again after review).** Three statements were in the first
draft, and they cannot all hold:

1. Approved on 2026-12-24: an apartment building is one unit model times the number of homes.
2. Decision 6, option (a): the annual figure shown for any building is the expected value over its 20 candidates.
3. Decision 17, option (b), as first written: "annual energy as approved".

For an apartment building, the expected value over 20 candidates of "one unit model times the count" is the average of
20 unit models times the count. That is a mix. **So if the owner takes decision 6(a), the annual energy shown for an
apartment building is already a mix of unit models, whatever is decided here.** What is left of the approved rule is
only what happens inside each repeat, and that affects the peak and the range, not the annual figure. The first
draft did not say this. The owner therefore has a real choice, and two of its options amend the approved decision:

| Option | Annual energy shown | Hourly shape and peak | Does it amend the approved rule? | One building of 50 homes: peak against 50 homes alike on paper, typical (5th to 95th) | Annual energy, the same comparison |
|---|---|---|---|---|---|
| **(a) One model in every repeat** | Expected value (decision 6): in effect a mix | In each repeat all homes share one drawn model; the peak shown is the middle of the repeats | In the letter, for annual energy only, as a consequence of decision 6 | 2.0 times too high (1.1 to 3.1) | 0.99 (0.91 to 1.09) |
| **(a*) The approved rule to the letter** | The one drawn model times the count. Apartment buildings become an exception to decision 6: their figures move with the seed | The same drawn model | No | 1.9 times (0.65 to 6.0) | 0.90 (0.55 to 1.65) |
| **(b) Mixed shape, annual energy of the one drawn model** (the first draft's proposal) | Cannot be the expected value and the drawn model's at once. Withdrawn | A mix of the candidates' shapes | Yes, for the shape | 0.85 (0.45 to 1.65) | 0.90 (0.55 to 1.65) |
| **(c) Mixed shape and mixed annual energy** (the reviewer's option) | Expected value, as for every other building | The average of the candidates' profiles; in each repeat a mix of up to 20 freshly drawn unit models (as many as the building has homes, at most 20) | **Yes, for annual energy and for the shape.** The building is no longer one unit model times the count; it is the average of up to 20 | 0.92 (0.72 to 1.15) from the plain average; 1.07 (0.80 to 1.40) from the middle of the repeats | 0.99 (0.91 to 1.09); one repeat 0.98 (0.84 to 1.16) |

**The range of one apartment building** follows from the option, and a builder must not guess it. Under (a) and (a*)
all homes share one model, so the building's range is one home's range times the number of homes. Under (c) the
building is a mix of m unit models, m being its number of homes or 20 if it has more, so the variance of its value is
one home's variance over its candidates divided by m, times the number of homes squared; this is also what enters the
per-building part of 7.4.

For several buildings together the options draw closer. Five buildings of 50 homes: (a) 1.7 times, (b) 0.95, (c)
0.98 to 1.03. Twenty: (a) 1.2 times, (b) 1.00, (c) 1.00 to 1.01. A hundred: (a) 1.05 times, (b) and (c) 1.00.

The reviewer measured the same three options independently: (a) 2.0 (0.6 to 6.0), (b) 0.85 (0.45 to 1.5), (c) 0.93
(0.74 to 1.15), and recommends (c). The architect now recommends (c) too and withdraws (b). Reasons: (c) is the only
option in which an apartment building is treated like every other building under decision 6; its peak for one
building is within about 8% instead of twice too high; and its annual figure is the same as under (a). What it costs:
it amends an approved decision, and its range for one building (plus or minus 16%) assumes the homes differ from each
other as much as their candidates do. Homes in one real building share more than what is on paper, so the true
uncertainty lies between that and option (a*)'s (0.55 to 1.65). This cannot be measured from the models and is said
beside the range.

All of these compare with homes that are alike on paper. Against a random mix of DC apartment homes (the table
above) option (a) is 2.4 to 2.6 times too high.

**The work packages build (a) until the owner decides.** (c) is a contained change in S2-7a (the repeat) and S2-9
(the profile).

### 8.2 The floor area of one home (decision 9)

Models are matched on one home's floor area. For a single-family home that is the building's. For an apartment
building it is the building's floor area, times the share that lies inside the homes, divided by the number of
homes. The share proposed is 0.85 (corridors, stairs and plant rooms take the rest). **There is no evidence for
0.85.** It is the architect's round figure; no source was consulted and nothing on disk supports it. It is marked
`[verify]`, and the value it produces is marked estimated. The user can enter a home's floor area instead.

What an error does (the reviewer's measurement, parcel record): if a home's floor area is misjudged by 15%, the
electricity of a place's apartment buildings moves by about 3 to 7% (DC: 4% either way; Philadelphia: 5%). So the
difference between options (a) and (b) of decision 9, 0.85 against 1.00, is about that much on every apartment
building, in one direction. It does not cancel in a group.

### 8.3 Empty homes (decisions 8 and 22)

ResStock includes homes nobody lives in: 9.9% of DC's, 12.3% of Philadelphia's, 12.4% of Cuyahoga County's. An empty
home uses 28 to 31% of the electricity of a lived-in one (29 to 35% for all fuels). Whether a home is empty explains
more of its energy than any building detail, yet no building file says which homes are empty.

Proposed: match to lived-in models only. Then multiply a residential building's energy by
1 - v x (1 - e), where v is the share of homes that are empty and e is the share of a lived-in home's energy that an
empty home uses. v is the census tract's rate, or the place's rate from ResStock where the census file is missing, or
the figure the user gives for that building. e is measured from the place's stock table. With v = 0.10 and e = 0.30
the factor is 0.93. The hourly shape is the lived-in model's.

**What the rule does, and what it does not (corrected after review).** Stage 1's totals already contain the empty
homes at their low use. Matching to lived-in models and applying the factor brings a place's total back to exactly
stage 1's. Without the factor stage 2 would stand 7.6 to 9.6% above stage 1:

| Homes, electricity | Stage 1 total | Lived-in models times the factor | Lived-in models, no factor |
|---|---|---|---|
| Washington DC | 2.943 TWh | 2.943 TWh (factor 0.929) | +7.7% |
| Philadelphia | 5.448 | 5.448 (0.913) | +9.6% |
| Richmond | 1.369 | 1.369 (0.931) | +7.5% |
| Alexandria | 0.735 | 0.735 (0.946) | +5.7% |
| Cuyahoga County | 5.673 | 5.673 (0.914) | +9.4% |
| Maryland | 34.324 | 34.324 (0.929) | +7.6% |

**The rule removes none of the gap to utility sales.** The first draft said it "already removes part of it" (9.4,
the risk table and S2-8). That was wrong. Stage 1's ratio of 1.12 to 1.22 to utility sales was measured on totals
that already had the empty homes in them, and the rule only reproduces those totals. The ratio stands in full
after the rule. There is no double counting with decision 11, and no relief from it either. Decision 8 is still
right, for the reason in the table.

What the rule adds over stage 1 is place within a place: with tract rates, a neighbourhood where one home in five is
empty (Cleveland as a whole: 19 to 20%) gets a lower figure than one where few are. Over a whole place the tract
rates give stage 1's total only as nearly as the census agrees with ResStock on vacancy; stage 1 found them within
one point in every test place, which is 0.7% of the total.

**One share per fuel (decision 22).** e differs by fuel in places:

| An empty home's use as a share of a lived-in home's | Electricity | Gas | All fuels |
|---|---|---|---|
| Washington DC | 0.28 | 0.29 | 0.29 |
| Philadelphia | 0.29 | 0.33 | 0.31 |
| Richmond | 0.31 | 0.31 | 0.30 |
| Alexandria | 0.31 | **0.16** | 0.25 |
| Cuyahoga County | 0.31 | 0.36 | 0.35 |
| Maryland | 0.29 | 0.29 | 0.29 |

Using electricity's share for gas would put Alexandria's gas 1.2% too high and Cuyahoga County's 0.8% too low.
Using a fixed 0.30 everywhere would move any total by at most 1.1%. The proposal is one share per place and per
fuel, measured from the stock table. The hourly shape of an empty home is not modelled: the lived-in shape times the
factor differs from stage 1's own hourly total by -3.5% to +2.4% in single hours (1.3% on average; the peak 0.3%
lower), in Washington.

### 8.4 What apartment buildings lack

ResStock models the homes, not the building around them: corridor lighting, lifts, shared laundry and central plant
serving common areas are not in the unit model. Apartment buildings are therefore understated by an amount this
design cannot give. Every result that includes one says so in words.

## 9. Calibration to counts and annual energy

Approved: calibrate to known counts and known annual energy, report the factor, do not reshape the hourly curve.

### 9.1 What is held

| Held | When |
|---|---|
| **Uploaded energy data** of a building (section 3, rules 5 and 6) | Always. Calibration never changes it |
| **The census count of homes** by tract | For described communities and census-tract communities, per the stage 1 decision (counts from the census, mix and energy per home from ResStock). For a building file the file's own counts stand, and the census count is shown beside them as a check |
| **Counts the user gives**, by building use, or by census tract, or for each use in each tract (one way of cutting per sector: 9.2) | When given |
| **Annual totals the user gives**, per fuel (electricity, gas), for the whole community or per sector | When given. This includes a utility's total for the area where the user has one |

### 9.2 The arithmetic (rewritten after review)

The first draft's count factor did not add up when some buildings had uploads, and several cases were left
undefined. This section replaces it. The cases where a rule had to be chosen, and the choice changes numbers, are
gathered in decision 20; the rule written here is the recommended one in each case.

**Terms.** For one fuel, E(b) is a building's modelled annual figure after matching, sizing and the vacancy factor
(the expected value, 7.3). U(b) is its uploaded figure for that fuel, if it has one. A building is **uploaded for a
fuel** if it has data for that fuel (an electricity upload does not fix its gas). A building **has an upload** if it
is uploaded for any fuel. n(b) is what it counts as: its number of homes if residential, 1 if commercial.

**Everything is worked out afresh from the whole set of held values** each time any of them changes. No factor is
ever applied on top of an earlier factor. This is what makes the result independent of the order in which the user
gave the values.

1. **Uploads stand.** A building uploaded for a fuel takes U(b) for that fuel. A building that has an upload stands
   for itself: its count factor is 1.
2. **Counts.** For a building use c with a known count N(c), let M(c) be the modelled count of that use and M_U(c)
   the part of it in buildings that have an upload. Then

   a(c) = (N(c) - M_U(c)) / (M(c) - M_U(c))

   and every building of that use without an upload stands for a(c) buildings, for every fuel. The count then
   closes: M_U + a x (M - M_U) = N. (The first draft had a = N / M, which with 100 modelled, 20 uploaded and 120
   known gives 20 + 80 x 1.2 = 116, not 120.) With a complete building file a(c) should be 1; if it is not, the
   difference is reported and the user chooses whether to apply it.
3. **Energy.** For a fuel with a known total T over a set of buildings (the community, or one sector):

   k = (T - sum of U(b) over buildings uploaded for the fuel) / (sum of a(b) x E(b) over the others)

   Every building in the set that is not uploaded for the fuel has its annual figure for that fuel, and each of its
   hourly values, multiplied by a(b) x k. The total then closes: uploads + k x the others = T. Electricity and gas
   are calibrated separately. Fuels with no known total are not changed; "all fuels" is the sum of the fuels after
   calibration.
4. **Hourly values.** In every hour: uploaded buildings' own hours, plus k times the others' modelled hours (times
   a). The hours of the calibrated total therefore add up to T. The shape of the modelled part does not change.
5. **Both sets of figures are kept.** Every result shows the figure before calibration, the factors, and the figure
   after.

**Cases that must be defined.** Each is refused or resolved as below, with a message; a refusal changes nothing.

| Case | Rule | Message (in substance) |
|---|---|---|
| Uploads add up to as much as the known total or more, and some buildings have no upload (T - uploads is zero or negative; the first draft would have given a negative factor: 1,000 known, 1,100 uploaded gives -0.2) | **Refused** | "Your uploaded data add up to 1,100 MWh, more than your total of 1,000. The total and the uploads cannot cover the same buildings or the same year" |
| T - uploads is positive but small, so k is below 0.5 | The limit of 9.3 applies | As 9.3 |
| Every building in the set is uploaded for the fuel | No factor exists. If T differs from the uploads' sum by more than 0.5%, the difference is reported | "All buildings have uploaded data; they add up to X, your total is T" |
| A known count below the count that has uploads (N < M_U) | **Refused** | "You gave 15 shops, but 20 shops have uploaded data" |
| A known count for a use with no building in the community | **Refused** | "There is no building of this use to scale. Add or describe them" |
| Every building of the use has an upload, and N differs from M | **Refused** | "All 20 have uploaded data, so a count of 25 cannot be met by scaling" |
| **A community total and totals for every sector, same fuel, that disagree** by more than 0.5% (decision 20a) | **Refused**; the user drops one | "Homes 2,400 and commercial 5,000 add up to 7,400; your community total is 6,500" |
| A community total and a total for one sector | The other sector's total is the difference. If that is not above its uploads, refused as in the first row | Shown: "commercial total taken as 6,500 - 2,400 = 4,100" |
| A sector total only | That sector is calibrated; the other is not, and is marked so | |
| **The state-sales switch (9.4) is on and the user gives a total that covers homes' electricity** (decision 20b) | **The user's total wins.** The switch is ignored for that fuel and sector and shown as set aside. The two are never multiplied together | "Your own total is used; the state-wide ratio is not applied as well" |
| **Counts given both by building use and by census tract** (decision 20c) | **One way of cutting per sector:** by use, or by tract, or the full table of use within tract. Counts along both edges without the full table are refused | "Give counts by use, or by tract, or for each use in each tract" |
| **The known total includes buildings the model has no figure for** ("not modelled", or use unknown) (decision 20d) | Calibration asks. If the user says the total includes them, it is **not applied** until the user either enters a figure for those buildings (treated as uploads) or removes them from the total. The user may insist; every result then says their energy has been spread over the other buildings | "Your total includes 12 buildings (180,000 ft2) the model has no figure for" |
| A count factor outside 0.5 to 2.0 | As 9.3: not applied unless the user insists | |

**What the limits of 9.3 test.** They test the factor that is shown: k (or a) worked out on the expected values.
Inside the repeats the factor is worked out again (9.5) and is not tested again. "Inside the model's own range" means
T lies between the 5th and 95th percentile of the uncalibrated total of the same set of buildings.

**The arithmetic closes, and the order does not matter: worked examples** (made-up numbers; reproduced by
`docs/validation/s2-design-trials/rev5.py`, which also runs the last line).

| Example | Working | Result |
|---|---|---|
| 1. Counts with uploads. 100 shops modelled, 20 of them with uploads, 120 shops known | a = (120 - 20) / (100 - 20) = 1.25 | 20 + 80 x 1.25 = **120** shops |
| 2. Energy with uploads. The same 100 shops: 20 uploads of 60 MWh, 80 modelled at 50 MWh, known electricity 5,000 MWh | k = (5,000 - 1,200) / 4,000 = 0.95 | 1,200 + 0.95 x 4,000 = **5,000** |
| 3. Both together | a = 1.25, so the others model 80 x 1.25 x 50 = 5,000; k = (5,000 - 1,200) / 5,000 = 0.76 | **120** shops and **5,000** MWh; uploads unchanged |
| 4. Uploads above the total. Known 1,000, uploads 1,200 | T - uploads is negative | Refused. With known 1,300: k = 0.025, stopped by the limit of 9.3 |
| 5. Two sectors, two fuels. 300 rowhouses (30 with electricity uploads) and 40 shops (3 with uploads). Known: 330 rowhouses; electricity 6,500 for the community and 2,400 for homes; gas 1,500 for shops | a(rowhouse) = (330 - 30) / (300 - 30) = 1.111; shops' electricity = 6,500 - 2,400 = 4,100; k = 0.826 (homes, electricity), 0.929 (shops, electricity), 1.062 (shops, gas) | Electricity 2,400 + 4,100 = **6,500**; shops' gas **1,500**; **330** rowhouses; homes' gas not calibrated; every upload unchanged |
| 6. Order. Example 5 with the buildings shuffled 50 times and the three totals given in each of their 6 orders | 300 runs | Every building's figures identical to 9 digits |
| 7. Totals that disagree. Example 5 plus "shops' electricity 5,000" | 2,400 + 5,000 = 7,400, not 6,500 | Refused |

### 9.3 Limits, and what is said (decision 10)

| The known total is | What happens | What the result says |
|---|---|---|
| Inside the model's own 5th to 95th range | Applied | "Calibrated to your total: factor 0.96. Your total is within the model's range" |
| Outside that range, factor between 0.5 and 2.0 | Applied, with a warning | "Calibrated: factor 0.82. Your total is outside the model's range. Either the model is off for this place, or the total does not cover the same buildings" |
| Factor below 0.5 or above 2.0 | **Not applied.** The uncalibrated figures stand | "Your total is 3.8 times the modelled figure. A factor this large usually means the two do not cover the same things." Then the usual causes: a different boundary, buildings missing from the file, kinds of building the model does not have, loads that are not buildings (street lighting), a unit slip (kWh and MWh). The user may apply it anyway; every result then carries "calibrated by a factor of 3.8 at the user's instruction" |

The same limits apply to count factors.

**Worked examples from the measured gaps** (`docs/validation/s1-6-outside-checks.md`):

| Case | Modelled | Known | Factor k | Outcome |
|---|---|---|---|---|
| DC, all homes, electricity, against 2018 utility sales | 2.9 TWh (range of the ratio to sales: 1.09 to 1.18) | 2.6 TWh (ratio 1.14) | 0.88 | Applied with a warning: sales lie outside the model's range. Every home's electricity and every hourly value fall 12% |
| Maryland, all homes, electricity | 34.3 TWh | 28.1 TWh | 0.82 | Applied with a warning |
| Pennsylvania, Virginia, Ohio homes | 12% above sales | | 0.89 | Applied with a warning |
| DC commercial electricity against the utility's commercial sales | 6.2 TWh | 8.2 TWh | 1.33 | Applied with a warning if the user insists, but see 9.4: this total does not cover the same things |
| Maryland commercial gas against sales | 0.26 of sales | | 3.8 | Not applied |

These examples have no uploads and no counts; 9.2 has the examples with both.

### 9.4 Utility sales for a whole state (decision 11)

Stage 1 measured homes' electricity in the models at 12 to 14% above 2018 utility sales in DC, Pennsylvania, Virginia
and Ohio and 22% above in Maryland. Part is explained (empty homes about 3%, the scaling of home counts 1 to 3%); the
rest is not. Three points decide how to use it:

- It is measured for a state. Nothing shows it is the same in every neighbourhood.
- **The vacancy rule of 8.3 removes none of it** (corrected after review; the first draft said it "already removes
  part of it"). The ratio was measured on totals that already contain the empty homes, and the rule reproduces
  those totals. So the 1.12 to 1.22 stands in full in stage 2, nothing is applied twice, and there is nothing left
  for S2-8 to measure on this point. The "empty homes about 3%" above is stage 1's explanation of part of the gap; it
  is not a reduction.
- For **commercial** buildings the gap to sales is mostly coverage: ComStock has no models for a quarter of
  commercial floor area, and utilities count things that are not buildings. An exact model would reach about 68% of
  sales. Scaling modelled buildings up to the sector's sales would load the missing buildings' energy onto the ones
  present. The design never offers that; if a user enters a total and calls it a sector total, the warning says this.

Proposed for homes: the screen shows the state's ratio as a caution in any case, and offers "scale homes'
electricity to state utility sales" as a switch that is off until the user turns it on. Turned on, it is a
calibration like any other and is reported as one. Because the gap stands in full, the caution matters more than
the first draft implied: an uncalibrated total of homes' electricity should be read as probably 12 to 22% high.
If the user also gives a total of their own, that total wins (9.2, decision 20b).

### 9.5 Uncertainty after calibration

- The calibrated total has no range: "set to your total". The uncalibrated total keeps its range.
- Everything below the total keeps a range: the factor is worked out again inside each of the 200 repeats, so the
  split by building, by use and by hour varies while the total stays put.
- **The calibrated peak** (decision 20e) is worked out inside each repeat, on that repeat's calibrated hours (the
  uploads' own hours plus that repeat's factor times the modelled hours), and the middle of the 200 is shown. It is
  not the uncalibrated peak times k: with uploads in the community the two differ, because uploads are not scaled.
  Without uploads the two are close; the difference was not measured. The first draft's "the peak moves by k" holds
  only without uploads, and only for the shown factor.
- Calibration corrects the level. It does not correct the split between buildings, the split between hours, or
  the timing of the peak, and results say so.

## 10. Hourly profiles

### 10.1 A building's profile and its range

- **An example, scaled to the figure shown (decision 19; corrected after review).** The building's annual figure is
  the expected value over its candidates (7.3). Its hourly profile is the drawn model's stored profile (8,760 hours
  of 2018, by fuel and by heating, cooling, water heating and other uses), sized (floor area over the model's floor
  area for commercial buildings; number of homes times the vacancy factor for homes), and then **multiplied, fuel by
  fuel, so that its hours add up to the annual figure shown.** Then times the calibration factor, if any. The first
  draft left out the last scaling, so the hours on a building's screen did not add up to the annual figure beside
  them.
- **What the scaling does to the profile's end uses.** The split between heating, cooling and the rest inside the
  hourly view is the example model's. The annual breakdown by end use shown on the same screen is taken from the same
  scaled profile, so the screen is consistent with itself, and is marked "from the example model". A community's
  breakdown by end use is the expected value and is therefore not exactly the sum of its buildings' screens. Where
  the drawn model has none of a fuel and the expected value is not zero (gas, most often), the building's screen
  shows the annual figure with "no hourly example: the example model does not use gas".
- **The peak shown for one building** is the middle of its candidates' peaks, sized the same way; it is not read off
  the example. In the Washington trial it was typically 33 to 40% off for homes and 19 to 26% for commercial
  buildings, with no lean either way. The example's own highest hour is typically 42 to 49% off for homes and 24 to
  31% for commercial buildings.
- **Why not the average of the candidates' profiles** (option b of decision 19). It adds up without any scaling, but
  it is far too smooth for one home: its highest hour was 48 to 54% below the true peak. For commercial buildings
  it was 4 to 17% below.
- **Its annual range** is taken from its candidates' energy, sized the same way: the 5th to 95th percentile ("about 8
  in 10": it held the true value 77 to 86% of the time) or, under option (d) of decision 3, the lowest to the highest
  where the building has its 20 or so candidates ("about 9 in 10": 91 to 94%).
- **Replaced by an hourly or 15-minute upload** (section 3, rule 5), or **scaled by a coarse one** (rule 6): for
  monthly bills each billing period's modelled hours are multiplied so they add up to the bill (a period that spans
  two months is split by days); one annual total multiplies the whole year. The modelled profile is kept beside it.
- **A single building's profile is an example, not a forecast.** In the trial (10.3) the example's peak was typically
  24 to 49% off and its peak hour 2 to 4 hours off. The screen says "a building like this one", and gives no range on
  single hours.
- **An apartment building** follows the same rules with whatever decision 17 settles: under (a) the example is one
  unit model times the number of homes, scaled; under (c) it is a mix of up to 20 drawn unit models, scaled.

### 10.2 Adding up a selection

Hour by hour, on the stored clock, for each fuel and use: the sum of the buildings' profiles (below the switch, per
repeat) or the weighted sum of model profiles (above it). The profile shown for a total is the average over the
candidates (7.3), which adds up to the annual total shown; it is not the sum of the single buildings' example
profiles, and the screen does not present it as such. Uploaded buildings enter with their own hours. Electricity is
shown before solar, as stored; solar that a model happens to have is reported separately and not netted off.

### 10.3 Peaks: what the trial shows (Washington, 20 candidates, electricity)

| | One building: peak typically off by | Peak hour of day off by | 100 buildings: peak typically off by | 9 in 10 within | Range from repeats held the true peak |
|---|---|---|---|---|---|
| Homes, all details | 43% | 4 hours | 8% | 18% | 81% |
| Homes, parcel record | 52% | 4 hours | 12% | 32% | 86% |
| Commercial, all details | 25% | 2 hours | 4% | 10% | 82% |
| Commercial, parcel record | 33% | 4 hours | 4% | 10% | 84% |

For a hundred buildings the peak from draws showed no bias (between -1.4% and +1.2%). A blend of candidates instead of
draws put the peak of 10 homes 23 to 25% too low, and of 10 commercial buildings 4% too low. This is the evidence for
decision 6. The reviewer's own measurement agrees: the blend is 46% too low for one home, 25% for 10 and 5% for 100;
the middle of repeated draws is within 3% for 10 and for 100; for 10 commercial buildings the blend is 2 to 4% low.

This table is for the one drawn model and was run with the place's own spread in the distances (the first draft's
script, `peak.py`). The errors of single buildings were measured again under the stated rule (`rev4.py`) and are
given in 10.1; they agree with this table within one or two points (43% and 53% for homes, 25% and 34% for
commercial buildings). The columns for 100 buildings were not run again.

**Gas and peaks.** No peak was measured for gas. Given how much worse gas is matched for annual energy (5.6), a gas
peak should be expected to be worse than these figures, and results say that gas peaks are untested.

### 10.4 Cautions that travel with every hourly result

Each is a short record (an identifier, a sentence, and where possible a figure worked out **for this selection**),
carried on the result itself, so that the report, the screen, the API and the CSV header cannot leave it out. A test
fails if an export of an hourly result lacks any of them.

| Caution | Figure for the selection |
|---|---|
| **The clock is Eastern Standard Time all year**, hours named by their start. In summer add one hour for the time on the wall | none |
| **Commercial load peaks too early in the day.** NREL's own comparison with DC meters found the peak 2.5 hours early on the ten highest summer days (an earlier release; not re-checked for this one `[verify]`). Late-afternoon commercial load is probably too low | Share of the selection's peak-hour load that is commercial |
| **Borrowed weather.** Most commercial models ran on another place's weather, so hot and cold hours do not fall together as in one place | Share of the selection's commercial electricity from models run on a local weather station (DC as a whole: 46%; Richmond: 9%) |
| **Models from another time zone** have their day shifted by an hour | Share of commercial electricity from such models (Cuyahoga County: 3.5%) |
| **Apartment buildings: all homes peak together** (8.1) | Share of the peak hour that comes from apartment buildings, and the measured factor |
| **Hourly, not 15-minute:** a peak shorter than an hour is flattened | none |
| **2018 weather and calendar** | none; if uploads are from another year, which years |
| **Homes' electricity runs above utility sales** in this state (9.4), unless calibrated | The state's ratio |
| **Not modelled:** buildings in the selection with no figure | Count and floor area |

## 11. The override store and the metered data reader

### 11.1 The override store

The loaded file is never changed (section 3, rule 1). Everything the user does is written to a **log that only grows**,
kept per community. One line per action:

| Field | Meaning |
|---|---|
| `seq` | Running number |
| `at` | Time |
| `building_id` | The building |
| `action` | `set` (edit a detail), `clear` (remove an edit), `define` (a building from scratch), `remove` (take a building out of the community), `restore`, `attach_upload`, `use_uploaded`, `use_modelled`, `reset_building`, `reset_all` |
| `concept`, `value` | For `set`: the detail and its new value. A blank is a value (rule 3) |
| `before`, `before_origin` | What the detail was, and its origin, so the change can be shown |
| `upload` | For upload actions: which stored upload |

- **The current state** of a building is the loaded record with the log replayed over it. Edited values get the origin
  "edited by the user"; a building made by `define` has "defined by the user".
- **Checked against the ontology** before a line is written: the concept must exist, a category value must be an
  allowed value, a number must be inside the concept's limits and in its unit. A refused edit writes nothing and says
  why.
- **Undo** (rule 7) appends, it never deletes: `clear` undoes one edit, `reset_building` all of a building's,
  `reset_all` everything. So an undo can itself be undone, and the history shows what was tried.
- **Results state what changed** (rule 8): each result counts buildings with edits and buildings using uploaded data
  from the log's state, and the downloadable table has the columns `edited_by_user` and `uses_uploaded_data`.

### 11.2 A new match on edit

A building's match is stored under a key made from its current details, the pool, the weights file's version and the
seed. An edit changes the details, so the key changes and that building alone is matched again (rule 4). Earlier
matches stay stored under their keys with the `seq` that replaced them, so the screen can show before and after, and
an undo brings the old match back without recomputing. Totals are recomputed from the stored matches. Above the switch
an edit moves the building between groups and only the two groups are matched again.

### 11.3 The metered data reader (decision 12)

**Accepted:**

| Format | What is read |
|---|---|
| **Interval CSV** | A time column and one value column, proposed and confirmed like any column (4.5). The user confirms the unit (kWh per interval, or average kW), the interval (15, 30 or 60 minutes), whether a stamp marks the start or the end of its interval, and the time zone (local time with summer time, standard time all year, or UTC) |
| **Green Button** (the XML download many US utilities offer, and its CSV form) | Interval readings with their start, length, unit and multiplier, and the file's time zone. Field handling to be checked against real files from the test places' utilities `[verify]` |
| **Monthly bills** (CSV: period start, period end, kWh or therms) | Coarse path, rule 6 |
| **One annual total** per fuel | Coarse path, rule 6. A SEED export's annual figures arrive this way |

**What the reader does, always in this order, and reports:**

1. **Units** to kWh per interval (therms and cubic feet of gas to kWh with the stated factor).
2. **Clock** to the model's: Eastern Standard Time, hours named by their start. Summer-time stamps are shifted; the
   repeated hour in autumn and the missing hour in spring are resolved from the time zone, never guessed. The stored
   convention is the one in `microgrid.profiles.clock`.
3. **Intervals** added up to hours.
4. **Checks:** repeated stamps, negative values, values far beyond the rest (listed, not removed), the share of hours
   present.
5. **Gaps** (decision 12): up to 2 hours filled from the neighbouring hours; longer gaps filled with the modelled
   shape, scaled to the uploaded data of the same month; with more than 10% of the hours missing the file is used as
   monthly totals only; with more than half missing it is refused. Every filled hour is flagged and counted.
6. **Year** (decision 12): the model's year is 2018. Readings from another year are moved by up to three days so that
   weekdays fall on weekdays; 29 February is dropped; public holidays are not lined up. The result says which year the
   readings are from and that its weather was not 2018's.

The existing `community_load/sources/measured.py` reads one kW column for a whole feeder and averages to hours without
these steps. It stays for the old engine and is not used here.

### 11.4 Privacy

Uploaded energy data and the user's building files are the user's own.

- They are stored only under the **user data root**, a folder outside the repository named by the setting
  `MICROGRID_USER_DATA`. A test checks that the folder is outside the repository and that git ignores it.
- **Nothing is sent out.** No part of stage 2 calls an outside service with user data: no address lookup (a
  hand-entered building without a position is simply not on the map), no outside classifier, no background map unless
  the owner turns one on (decision 15).
- **Logs and error messages** name files and counts, never values or addresses.
- **Fixtures** for tests are made up. No real meter reading is committed.
- Deleting a community deletes its folder, uploads included.

## 12. Uncertainty and honesty

### 12.1 What each result carries

| Result | Carries |
|---|---|
| One building, annual | Label (close, fair, loose; for commercial buildings two labels under decision 18), the candidates' range ("about 8 in 10", or "about 9 in 10" under decision 3, option d), origin of every detail, whether the pool was widened |
| One building, hourly | "An example of a building like this, scaled to the annual figure." No range on single hours, no claim about the peak hour |
| A total, annual | Range from 200 repeats; shares of buildings and of energy by label; counts of edited, uploaded, widened and not-modelled buildings; factor if calibrated |
| A total, hourly and its peak | Range on the peak from the repeats; the cautions of 10.4 |
| Any breakdown | As stage 1: the number of distinct models behind it, "no range: fewer than 30 models" where that holds |

### 12.2 What the range covers, and what it does not

**Covered:** that NREL simulated these models and not others (stage 1's method), and that a building could have been
given another of its candidates. Both are in each repeat, so they are joined, not added afterwards.

**Not covered, and said beside every range:** how far the models are from real buildings; the bias against utility
sales; what ComStock leaves out; the early commercial peak and borrowed weather; common areas of apartment buildings;
errors in the user's own file. The trial also found the ranges somewhat narrow even for what they do cover: about 8 in
10, not 9 in 10, for a building's 5th to 95th range and for totals (5.6, 7.4). Beside every range the result also
says that it is a floor: real buildings will fall outside it more often than the models did (5.7).

### 12.3 Where words replace a number

| Situation | What is shown |
|---|---|
| A building with no use | "Use unknown: no figure for this building" (decision 13) |
| A use the models do not have | "Not modelled", listed and counted |
| A commercial building with neither floor area nor footprint | The model's own size, label loose, "size unknown: this could be several times off" |
| The hour of one building's peak | Not stated |
| A place with no stored hourly profiles (Maryland today) | Annual figures only: "no hourly profiles stored for this place", with the command that fetches them |
| A figure resting on fewer than 30 distinct models | The figure, "no range: fewer than 30 models" |
| A calibration factor outside 0.5 to 2.0 | Not applied (9.3) |
| The accuracy of any figure against real buildings | "Not yet checked against metered buildings" until S2-15a has run, then its result, and S2-15b's when it has run |

## 13. Architecture

### 13.1 New packages and the layering

Four new packages under `src/microgrid/`, each with one job. Arrows read "may import".

```
place      -> buildings, matching, metered, stock, profiles, reference, geo, mapping, ontology, datasets
buildings  -> geo, mapping, ontology, datasets
matching   -> ontology                      (pure arithmetic on tables; no files, no network)
metered    -> profiles, ontology            (profiles for the clock only)
reports    -> place                         (added to what it may import today)
geo        -> core                          (unchanged; gains the shapefile reader)
```

| Package | Job |
|---|---|
| `buildings` | The building record, its origins, the adapters for each input, column proposals, the override store |
| `matching` | Distances, score, pool tiers, candidates, seeded draws, labels. Reads `weights.yaml` |
| `metered` | Reading interval files, Green Button, bills; clock, gaps, year |
| `place` | A community: selection, records, matching by size, homes rules, calibration, hourly sums, repeats and ranges, cautions, the result |

`tests/test_architecture.py` gains these rows, and a rule that nothing below `place` imports it. `matching` importing
only `ontology` keeps the part that sets every number small enough to review line by line. The rows for all four
packages are written in wave 1 by S2-2, the only story that may edit that file, so that no package is built without
its layering check (the first draft left them to S2-7 in wave 3).

**The old engine** (`community_load/synthetic`) reads NREL's raw files through its own loader and samples
categories. Stage 2 reads the stock table and the stored profiles instead, and a described community is section 7.4.
Proposed (decision 16): stage 2 does not call the old engine; it and its API routes stay as they are until stage 2
screens replace them. An ADR records this when the build starts, with ADRs for the four packages and the override log.

### 13.2 Public APIs

Signatures are a proposal for the builders; names may change in review, the shape should not.

```python
# microgrid.buildings
ORIGINS = ("from the user's file", "edited by the user", "defined by the user", "from the matched model", "estimated")

@dataclass(frozen=True)
class Value:            # one detail of one building
    value: object       # None is a blank
    origin: str         # one of ORIGINS
    note: str           # file and column, census table, or rule
    also_reported: tuple[tuple[str, object], ...] = ()   # values that lost under the order of preference

@dataclass(frozen=True)
class BuildingTable:    # many records, column-wise: <concept>, <concept>__origin, <concept>__note
    table: pd.DataFrame
    ontology_version: int
    sources: tuple[SourceFile, ...]

def propose_mapping(columns: pd.DataFrame, ontology: Ontology, known: Sequence[MappingProfile] = ()) -> MappingProposal
def confirm_mapping(proposal: MappingProposal, choices: Mapping[str, Choice], ontology: Ontology) -> MappingProfile
def from_footprints(structures: Sequence[Structure], ontology: Ontology) -> BuildingTable
def from_table(result: ImportResult, kind: Literal["list", "seed", "parcel"], ontology: Ontology) -> BuildingTable
def merge(tables: Sequence[BuildingTable], join: JoinRule, ontology: Ontology) -> tuple[BuildingTable, MergeReport]
def derive(table: BuildingTable, ontology: Ontology, *, unit_area_share: float) -> BuildingTable   # estimated values

class OverrideLog:
    def __init__(self, path: Path, ontology: Ontology) -> None
    def append(self, action: Action) -> int                      # validates, returns seq; raises OverrideError
    def state(self, upto: int | None = None) -> OverrideState    # replayed
    def apply(self, loaded: BuildingTable) -> BuildingTable      # loaded file untouched

# microgrid.matching
def load_match_settings(path: Path | None = None) -> MatchSettings   # weights, blank costs, thresholds, candidates
def build_pool(stock: pd.DataFrame, product: str, tiers: Sequence[PoolTier], ontology: Ontology) -> Pool
def candidates(buildings: pd.DataFrame, pool: Pool, settings: MatchSettings,
               prior: Mapping[str, pd.DataFrame] | None = None) -> Candidates   # per building: models, chances, score
def draw(cands: Candidates, building_ids: Sequence[str], seed: int, repeat: int) -> np.ndarray   # one model each
def label(score: np.ndarray, flags: pd.DataFrame, settings: MatchSettings) -> np.ndarray         # close, fair, loose

# microgrid.metered
def read_interval_csv(path: Path, spec: IntervalSpec) -> Reading
def read_green_button(path: Path) -> Reading
def read_bills(path: Path, spec: BillSpec) -> CoarseReading
def align_to_model_year(reading: Reading, *, gap_rule: GapRule, year_rule: YearRule) -> AlignedReading  # 8,760 hours + report

# microgrid.place
def open_community(folder: Path, ontology: Ontology | None = None) -> Community
class Community:
    def add_source(self, path: Path, profile: MappingProfile, kind: str) -> ImportReport
    def select(self, *, ids: Sequence[str] | None = None, box: Box | None = None, tracts: Sequence[str] | None = None) -> None
    def describe(self, place: str, size: Size, shares: Mapping[str, Mapping[str, float]]) -> None
    def building(self, building_id: str) -> BuildingView          # record, origins, match, label, range, profile
    def edit(self, building_id: str, concept: str, value: object) -> BuildingView   # logs, rematches
    def attach_upload(self, building_id: str, reading: AlignedReading | CoarseReading) -> BuildingView
    def calibrate(self, known: Known) -> CalibrationReport
    def result(self, *, repeats: int = 200, seed: int = 0, hourly: bool = True) -> CommunityResult

@dataclass(frozen=True)
class CommunityResult:
    annual: pd.DataFrame          # figure, low, high, by fuel and breakdown
    hourly: pd.DataFrame | None   # expected value by hour, fuel and use
    peak: pd.DataFrame | None     # middle value, low, high, hour
    buildings: pd.DataFrame       # one row each, with label, origins, edited_by_user, uses_uploaded_data
    method: Mapping[str, object]  # by building or by group, repeats, seed, settings version, pool tiers used
    counts: Mapping[str, int]     # edited, uploaded, widened, not modelled, by label
    calibration: CalibrationReport | None
    cautions: tuple[Caution, ...]
```

### 13.3 Files and formats

Shipped with the code:

| File | Holds |
|---|---|
| `src/microgrid/ontology/ontology.yaml` | Version 2 |
| `src/microgrid/matching/weights.yaml` | Weights, blank costs, thresholds, number of candidates, each with its evidence and the date; one entry per sector |
| `src/microgrid/buildings/column_names.yaml`, `value_names.yaml` | The lists behind column proposals |
| `src/microgrid/mapping/profiles/seed_export.yaml` | The SEED profile |

Per community, under `<user data root>/communities/<id>/`, never in the repository:

| File | Holds |
|---|---|
| `community.yaml` | Name, place, seed, versions of ontology, settings and data releases |
| `sources/<n>/original.*` and `sha256` | The loaded file, untouched, with its checksum |
| `sources/<n>/profile.yaml`, `import_report.json` | The confirmed mapping profile and what the import reported |
| `buildings.parquet` | Loaded records with origin and note columns |
| `overrides.jsonl` | The log of 11.1, one JSON object per line |
| `uploads/<building>/<n>/original.*`, `aligned.parquet`, `report.json` | Uploaded energy data: as received, as aligned, and what the reader did |
| `matches.parquet` | Stored matches with their keys |
| `calibration.yaml` | What is held and the factors |
| `results/<run>/` | `annual.csv`, `hourly.parquet`, `buildings.csv`, `result.json` (method, counts, cautions) |

Parquet for tables, YAML for what a person may read or edit, JSON lines for the log.

### 13.4 Reuse: `geo` and the two census readers

The other session's branch (`origin/claude/nice-cori-evszjp`, read at commit `f001aef`; nothing merged or edited)
holds work stage 2 should take, and one overlap.

| There | What it is | Proposal |
|---|---|---|
| `src/microgrid/geo/shapefile_reader.py` with `tests/test_shapefile.py` and `tests/test_qa_port_geo_shapefile.py` | Reads polygon shapefiles into `Structure`s. Reads the `.prj`, reprojects to longitude and latitude with pyproj, refuses a layer with no coordinate system unless one is named, tells outer rings from holes by containment, refuses impossible coordinates and footprints over 10 km2 | **Take as it is** (S2-1): the lead brings over those commits, so the files stay identical on both branches and merge cleanly later. Adds the dependencies pyproj and pyshp (to be logged) |
| `src/microgrid/geo/geojson.py`, `classify.py`, `types.py` | Already on this branch. `Structure` has id, use class, footprint in m2, centre, stories, height, units, year built, raw attributes | Used by `buildings.from_footprints`. `classify_use` gives a coarse class (single-family, multifamily, commercial, institutional); the building record needs the ontology's finer `building_use`, so the layer's raw use label also goes through column and value proposals (4.5) |
| `src/microgrid/geo/acs.py` | Census reader 1: asks the Census Bureau's web service for two tables (homes by building size, bedrooms) for any tract or block group; caches the answer; keeps the access key out of files and messages | See below |
| `src/microgrid/community_load/acs_inputs.py` | Turns that into settings for the old engine: shares of building types and a bedroom mix | Stays with the old engine. Stage 2 does not use it |
| `src/microgrid/reference/housing.py` (this branch) | Census reader 2: reads the Census Bureau's bulk files from disk, with checksums, for five tables (all homes, lived-in or empty, building size, year built, heating fuel) for a state, county, city or defined place | See below |
| Tariffs, cash flows, dispatch | Stage 4 | Not used |

**Two census readers: recommendation.** Stage 2 uses **one**, `microgrid.reference`, because it reads from files on
disk with checksums (no key, no network, repeatable), already has year built, heating fuel and vacancy, which stage 2
needs and the other lacks, and already sits in the right layer. S2-12 extends `housing_units` to census tracts: the
bulk files on disk already hold tract rows (checked: DC tracts are in `acsdt5y2019-b25024.dat`). `geo/acs.py` is not
brought into stage 2. Its careful parts (strict reading of counts, refusing the census's "no estimate" codes, the
check that a row's parts add up to its total) should be compared with `reference/files.py` in S2-12 and any missing
check added there. When the other branch merges, `geo/acs.py` and `acs_inputs.py` remain for the old engine and retire
with it; until then the architecture test should forbid `place`, `buildings` and `matching` from importing either.

One more need: finding a building's census tract from its position requires the census's tract boundary files
(public, one per state). They are not on disk yet (decision 14).

### 13.5 The API and the web app

The existing FastAPI service and React app are extended; nothing parallel is started. **No two stories that touch
`api/` run at the same time**, and after each change to `api/openapi.json` the web types are regenerated
(`npm --prefix web run gen:api`).

New routes under the existing `/v1` (names for the builders to refine):

| Route | Does |
|---|---|
| `POST /communities`, `GET /communities/{id}`, `DELETE` | Create, read, delete (deletes the folder) |
| `POST /communities/{id}/sources` | Upload a file; answers with the column proposal |
| `PUT /communities/{id}/sources/{n}/mapping` | Confirm the mapping; answers with the import report |
| `GET /communities/{id}/footprints` | Shapes with a row number only, for the map |
| `PUT /communities/{id}/selection` | By identifiers, a box, or tracts |
| `PUT /communities/{id}/description` | A described community: place, size, shares |
| `GET /communities/{id}/buildings/{b}` | Record with origins, match, label, range |
| `PATCH /communities/{id}/buildings/{b}`, `POST .../buildings`, `DELETE .../buildings/{b}` | Edit, define from scratch, remove. Each writes to the override log |
| `POST .../buildings/{b}/undo`, `POST /communities/{id}/undo-all` | Undo |
| `GET .../buildings/{b}/profile?source=modelled\|uploaded\|both` | Hourly profile |
| `POST .../buildings/{b}/energy`, `PUT .../energy/use` | Upload metered data; switch between uploaded and modelled |
| `PUT /communities/{id}/calibration` | Known counts and totals |
| `POST /communities/{id}/results`, `GET .../results/{r}`, `GET .../results/{r}/download` | Compute (a background job with the existing progress events for large communities), read, download |

Uploads pass the existing size limits and path-safety checks (`datasets/pathsafety.py`); file types are checked by
content, not by name. Uploaded files are user data: the security review of S2-13 covers them.

The web app gains, as in the owner's screen drafts: the map (MapLibre GL JS, with selection computed from the loaded
file through a spatial index, as the trial of 2026-12-24 found necessary), the column-confirmation screen, the
selector wheel with its six actions, the building panel (details with origins, edit, profile, upload), the calibration
panel and the results page with labels, ranges and cautions. **Background map** (decision 15): none by default.

### 13.6 Performance targets

For a city of 200,000 buildings on the owner's machine (MacBook Air M2, 24 GB):

| Step | Target | Basis |
|---|---|---|
| Load 200,000 footprints in the browser | 20 s, page stays usable | Trial: 7 to 16 s for 352,355 real footprints, during which the page froze; reading must move to a background thread |
| Click or box selection | 0.5 s | Trial: under 0.4 s at 500,000 |
| Import and build records on the server | 60 s, under 2 GB | Not measured |
| Matching, by group | 30 s | Scratch measurement: 72 s for 200,000 buildings one by one in plain numpy on one core; grouping removes most of it |
| Annual totals with 200 repeats | 60 s | Not measured |
| Hourly total | 10 s | The stored profiles of a place fit in memory (DC: 426 MB on disk for 2,921 models) |
| One building opened or edited, with its new match | 1 s | Not measured |
| Server memory | 4 GB | |

"Not measured" targets are the builders' to confirm or report back as unreachable (S2-7a for one building, S2-7b for
the rest).


## 14. Work packages

Every story is test-first on made-up fixtures in CI, with a separate run on real data recorded in the progress log.
**Critical** stories get two independent reviews, by a fresh reviewer each time, and the lead reads the whole diff.
The test places are Washington DC, Philadelphia, Richmond, Alexandria, Cleveland (with Cuyahoga County) and Maryland.
Maryland has annual tables but no stored hourly profiles, so its checks are annual, plus the check that the missing
profiles are said plainly.

Real building files are on disk for DC only (352,355 footprints, `footprints/overture_dc_bbox.geojson`). Checks marked
"needs decision 14" need public city files downloaded first.

**Changed after review:** S2-7 is split in two; S2-15 is split so that a first check against real buildings runs
after wave 2; S2-12 is rated critical; every dependency is listed, none is left to the order of the waves; the
architecture test's rows are added in wave 1; one story owns the applying of calibration factors; S2-9 comes before
S2-8; two acceptance checks that contradicted the design are corrected (S2-5, S2-9).

| # | Story | Scope | Write scope | Needs | Rating | Acceptance on real data |
|---|---|---|---|---|---|---|
| S2-1 | Footprint reading | Bring over the shapefile reader and its tests from the other branch unchanged; add pyproj and pyshp; a footprint's area in ft2 | `src/microgrid/geo/`, its tests, `pyproject.toml`, `uv.lock` | none | Standard | The DC footprint file and the shapefile test layers read; a layer in a state-plane coordinate system lands inside DC's boundary box; a layer with no `.prj` is refused |
| S2-2 | Ontology version 2, the building record, and the layering rows | The five new concepts; shipped profiles re-issued for version 2; `Value`, `BuildingTable`, origins and notes; `derive` (floor area from footprint, vintage from year, a home's floor area; assumptions A1 and decision 9 as settings). **The rows of `tests/test_architecture.py` for all four new packages** (13.1), written now, so that `buildings`, `matching` and `metered` are checked from their first commit; a rule for a package that does not exist yet passes | `src/microgrid/ontology/`, `src/microgrid/mapping/profiles/`, `src/microgrid/buildings/{record,derive}.py`, `tests/test_architecture.py`, tests | none | Critical | All five states' stock tables rebuild under version 2 with totals unchanged to the last digit; every derived value carries origin "estimated" and a note; the architecture test is shown to fail on a forbidden import placed in each new package in turn |
| S2-5 | Matching | `matching` whole: distances with the fixed five-state spreads, score, blanks, pools and tiers, candidates with ties, seeded draws, labels (three for homes; two or three for commercial as decision 18 settles); `weights.yaml` holding weights, blank costs, spreads, thresholds, the number of candidates, the 30-model limit and the switch for the census prior; `scripts/derive_match_settings.py`, which reproduces the weights and the trial tables of section 5 from the stock tables | `src/microgrid/matching/`, the script, tests | none (works on tables) | Critical | The script reproduces section 5's weights within 0.01; the error tables of 5.6 within 2 points for DC and Philadelphia, for electricity and for gas, for the expected value and for the drawn model, with groups picked by weight; the share of fully described buildings labelled close within 3 points (homes: DC 66%, Philadelphia 82%, Richmond 40%, Alexandria 23%, Cuyahoga County 85%, Maryland 85%); and prints the same tables for all six places. One building's draw is unchanged when other buildings are added; the same seed gives the same result twice; a building's score is unchanged when its pool is widened |
| S2-3 | Input adapters and merging | `from_footprints`, `from_table` for list, SEED and parcel; `merge` with the order of preference, "also reported", joins by id and by position, many-to-one rows; import and merge reports | `src/microgrid/buildings/{adapters,merge}.py`, `src/microgrid/mapping/profiles/seed_export.yaml`, tests | S2-1, S2-2 | Critical | DC footprints become records with every origin set; with decision 14, DC and Philadelphia parcel files join to footprints with every unjoined row listed and none dropped |
| S2-11 | Metered data reader | `metered` whole: interval CSV, Green Button, bills, annual; units, clock, gaps, year; the reader's report | `src/microgrid/metered/`, tests | S2-2 (the architecture rows) | Critical | A stored DC model profile, written out as 15-minute local time with summer time and end stamps, comes back hour for hour; the same with gaps punched in follows decision 12 and counts every filled hour; a real Green Button file from a test place's utility reads (`[verify]`, needs a sample from the owner) |
| S2-12 | Census tracts | `housing_units` for tracts; tract lookup from a position; vacancy rate by tract; the census prior tables; the number of buildings from the census's size bands (assumption A4); missing checks from `geo/acs.py` compared and added | `src/microgrid/reference/`, tests | S2-5 (its trial is the test bed for the prior) | **Critical** (it sets numbers: home counts, vacancy by tract, the prior) | Tract counts add up to the county's for all five places; tract vacancy rates, weighted by homes, give the place's rate within one point; the prior, tried in the leave-one-out trial with heating fuel hidden, is reported as better, equal or worse than no prior for DC and Philadelphia, for electricity, for gas and for the share of buildings given gas wrongly. The prior stays switched off unless decision 21 says otherwise |
| S2-15a | **First check against real buildings** | Annual electricity and gas only. One benchmarking file (DC), loaded through S2-3 and matched by S2-5; the tables of section 15 by label; compared with the pass marks of decision 24 | `scripts/stage2_first_outside_check.py`, `docs/validation/s2-15a-first-outside-check.md` | S2-3, S2-5, decision 14, decision 24 | Critical | The report states each pass mark as met or missed, and the owner is told before wave 4 starts, while weights, labels and wording are still cheap to change |
| S2-4 | Column proposals | `propose_mapping`, `confirm_mapping`, the two lists; reuse of confirmed profiles | `src/microgrid/buildings/{propose,column_names.yaml,value_names.yaml}`, tests | S2-3 | Standard | On the DC footprint attributes, and with decision 14 on two cities' parcel files: share of columns proposed correctly is reported; nothing unconfirmed reaches a record |
| S2-10 | Override store | `OverrideLog`, validation, replay, undo, match keys and stored matches | `src/microgrid/buildings/overrides.py`, tests | S2-2, S2-5 | Critical | On 1,000 DC buildings: edit, undo, undo-all return records and matches byte for byte; the loaded file's checksum never changes; an edit to one building changes no other building's match |
| S2-7a | A community, building by building | `place`: `Community` (open, sources, selection, a building's view, edit), each building matched by itself, repeats, the expected value and the ranges of 7.2 and 7.3, the homes rules of section 8 (the vacancy factor with one share per place and fuel; decision 17 as settled), counts by label, the annual result | `src/microgrid/place/{community,individual,homes,result}.py`, tests | S2-3, S2-5, S2-10 (`edit` writes the log and reuses stored matches), S2-12 | Critical | A box of about 50 and 500 DC footprints; the annual figure does not move with the seed; one building's result is unchanged when others are added; lived-in models times the vacancy factor give stage 1's totals for each of the six places and each fuel within 0.1% (the table of 8.3); one building opened or edited inside the target of 13.6 |
| S2-7b | A community, by group | `place`: the group method of 7.4 with the per-building part of the range; described communities and census-tract communities, as notional buildings below the switch; the switch; the measurements of 7.5; performance | `src/microgrid/place/grouped.py`, `src/microgrid/place/describe.py`, tests | S2-7a, S2-12 | Critical | A box of about 5,000 DC footprints, and all of DC's; the whole of each place by group reproduces stage 1's annual totals, fuel by fuel, when every detail is blank (within 0.5%); the split-half test of 7.4 reproduced for DC and Philadelphia at 100 and 300 buildings (the range holds the truth within 10 points of the table); the table of 7.5 at 500, 1,000, 2,000 and 5,000 for the two communities named there; 200,000 buildings inside the targets of 13.6, or the shortfall reported |
| S2-9 | Hourly results | Section 10: a building's profile (decision 19), `attach_upload`, sums, peaks from repeats, coarse uploads scaling the shape, cautions as records with their figures, the export test. **It applies no calibration factor** (S2-8 does) | `src/microgrid/place/{hourly,cautions}.py`, tests | S2-7b, S2-11 | Critical | Commercial: all of DC by group equals `load_weighted_total` on stage 1's weights hour for hour when details are blank. Homes (corrected): it equals `load_weighted_total` on the lived-in models' weights times the vacancy factor hour for hour; its annual total equals stage 1's total of all homes within 0.1%; and against stage 1's hourly total of all homes, empty ones included, every hour is within 5% and the average difference within 2% (measured: -3.5% to +2.4%, average 1.3%). The hours of every building and every total add up to the annual figure shown. The borrowed-weather share for each place equals the published table (DC 46%, Richmond 9%); every export carries every caution; Maryland says "no hourly profiles stored" |
| S2-8 | Calibration | Section 9 whole: the factors, the cases and refusals of 9.2, limits, reports, per-repeat factors, the calibrated peak. **The one owner of applying factors:** `place/calibrate.py` holds the only code that multiplies an annual or hourly figure by a count or energy factor; the result code of S2-7 and S2-9 calls it | `src/microgrid/place/calibrate.py`, tests | S2-7b, S2-9 | Critical | Examples 1 to 7 of 9.2 and the examples of 9.3 reproduced, the latter for all five states; each refusal of 9.2 gives its message and changes nothing; the shuffle test of example 6 on 1,000 DC buildings; uploads untouched by any factor; the hours of a calibrated total add up to the known total; a factor of 3.8 refused; with the vacancy rule in place the ratio of homes' electricity to state sales is stage 1's, state by state (the check of H1) |
| S2-13a | API: communities, sources, selection, buildings, results | Routes of 13.5 except edits, uploads and calibration | `api/`, `api/openapi.json`, generated web types | S2-7a | Critical (security review) | End to end on a box of 500 DC footprints through the running API; no value of a user's file in any log line |
| S2-13b | API: edits, undo, uploads, calibration | The rest of 13.5 | `api/`, `api/openapi.json`, generated web types | S2-7b, S2-8, S2-9, S2-10, S2-11, S2-13a | Critical (security review) | End to end on the whole DC footprint file; a hostile upload set (wrong type, oversize, path tricks, a zip bomb) is refused; deleting a community removes its uploads |
| S2-14a | Web: map and selection | MapLibre map, loading in a background thread, click and box selection, column confirmation | `web/src/features/map/`, `web/src/features/sources/` | S2-13a | Standard | 352,355 DC footprints load inside the target; a box returns the same buildings as the server |
| S2-14b | Web: the building | Selector wheel, details with origins, edit, profile view, upload, undo | `web/src/features/building/` | S2-13b | Standard | The eight points of section 3 walked through on one DC building, each with a browser test; the hours on the profile view add up to the annual figure beside them |
| S2-14c | Web: community results | Calibration panel, totals with ranges and labels, cautions, downloads | `web/src/features/community/` | S2-13b | Standard | Every figure on screen equals the API's; every caution of 10.4 is visible |
| S2-15b | Check against outside truth, in full | Section 15 | `scripts/stage2_outside_checks.py`, `docs/validation/s2-15-outside-checks.md` | S2-8, S2-9, S2-15a, decision 14, decision 24 | Critical | Section 15, with each pass mark of decision 24 stated as met or missed |
| S2-16 | Report and documents | A community report from `reports`; reference pages for the building record, matching, calibration, metered data; a runbook | `src/microgrid/reports/`, `docs/reference/`, `docs/runbooks/` | S2-8, S2-9 | Standard | The same command gives a report for each test place with only the place changed |

**Waves** (at most three builders at once; never two `api/` stories together; never two builders in `place/`):

| Wave | Stories | Why together |
|---|---|---|
| 1 | S2-1, S2-2, S2-5 | No dependencies; separate folders. S2-2 adds the layering rows for every new package |
| 2 | S2-3, S2-11, S2-12 | All need only wave 1; separate folders |
| 3 | S2-10, S2-4, S2-15a | S2-15a is the first check against real buildings; its result reaches the owner before `place` is built on the matching |
| 4 | S2-7a | Alone in `place/` |
| 5 | S2-7b, S2-13a | S2-13a needs only S2-7a; one `api/` story |
| 6 | S2-9, S2-14a | S2-9 alone in `place/`; the map needs only S2-13a |
| 7 | S2-8 | Alone in `place/`; it applies every factor, to annual and hourly figures |
| 8 | S2-13b, S2-15b, S2-16 | One `api/` story; separate folders otherwise |
| 9 | S2-14b, S2-14c | Separate folders of `web/` |

This is nine waves where the first draft had six. The cost is the price of never having two builders in `place/` at
once and of listing every dependency. The lead may run S2-4 or S2-16's reference pages earlier where a wave has room.

**When each decision is needed.** Before wave 1: decisions 1 to 5, 18, 21 and 23 (they are S2-5's settings), and
assumption A1 (it is in S2-2). Before wave 2: decision 12 (S2-11), decision 14 (for the fullest checks, and for S2-15a
in wave 3). Before wave 3: decision 24 (the pass marks S2-15a reports against). Before wave 4: decisions 6, 8, 9, 13,
17, 19 and 22, and assumptions A2 to A4. Before wave 5: decision 7. Before wave 7: decisions 10, 11 and 20.

## 15. Checking stage 2 against outside truth (S2-15a and S2-15b)

The trial in section 5 compares models with models. S2-15 compares stage 2's output with what real buildings used.

**What exists** (all to be confirmed before the story starts; nothing was fetched for this design):

| Source | What it is believed to hold | Status |
|---|---|---|
| **DC building energy benchmarking** (the District's energy and environment department, on the city's open data site) | For large buildings, by year: address, property type, floor area, year built, and a year's electricity and gas use and energy per square foot, as reported by owners through the US government's Portfolio Manager tool. Private buildings above a size limit that has come down over the years from 50,000 ft2 | `[verify]`: the limits, the years, the exact columns, and that 2018 is among the years |
| **Philadelphia building energy benchmarking** (city open data) | The same kind of file for large buildings | `[verify]` |
| Cleveland, Richmond, Alexandria | No public building-level energy file is known to the architect | `[verify]` |
| DC and Philadelphia parcel and tax records | The details a "parcel record" match needs | `[verify]`, decision 14 |
| Utility totals for small areas (by postcode or ward) | Would test totals of mixed buildings | `[verify]` whether Pepco or PECO publish any |

**The check.**

S2-15a runs steps 1 to 3 after wave 2 on one file, for annual energy, before anything is built on the matching.
S2-15b runs all of it at the end, with calibration and hourly results in place.

1. Load each benchmarking file as a building list through the SEED-style path, with its energy columns set aside.
2. Match every building twice: from the details in the file, and again with only use and floor area.
3. Compare the matched annual electricity and gas with what was reported: per building, by property type, by label,
   and for random and for street-by-street groups of 10 and 100.
4. Report the same tables as section 5.6, side by side with the trial's, and two things the trial cannot show: the
   overall bias by building type, and whether the ranges hold the reported value as often as they claim.
5. Report what share of benchmarked buildings fall in kinds the models do not have.

**Limits of this check, to be stated in its report:** benchmarked buildings are large, so small commercial buildings
and nearly all houses are not tested; the figures are reported by owners and contain errors; multifamily buildings
report whole-building energy including common areas, which the unit model lacks (8.4), so that gap will show up as a
bias and is partly expected; nothing here tests hourly shape. A check of hourly shape needs metered interval data from
a consenting building owner, which the owner would have to supply.

**Pass marks (decision 24).** The first draft gave this check no pass mark. The reviewer asks that what result would
change the labels, the wording or the method be agreed beforehand. The architect proposes the marks below; the
numbers are judgement, set beside the reviewer's expectation for real buildings (5.7), and are the owner's to change.
They apply to buildings whose use and floor area are in the file, uncalibrated, for electricity and separately for
gas. Missing a mark does not stop the build; it triggers the action named.

| What is measured | Pass | If missed |
|---|---|---|
| How often a building's stated range holds the reported value | At least 70% where the wording is "about 8 in 10"; at least 80% where it is "about 9 in 10" | The wording becomes the measured share, and the owner is asked whether to widen the range |
| One building, typical error | 60% or less (the top of the reviewer's expectation) | A single building's annual figure is shown as a range only, and the owner decides whether the method needs changing |
| A group of 100, random and street by street, typical error | 25% or less | The sentence "groups are known much better" is withdrawn from screens and documents and replaced by the measured figure; the owner decides on the method |
| Labels: typical error under the better label against the worse | At least 5 points lower | The labels are withdrawn for that sector and replaced by a statement of what is known |
| Total by building type against the reported total (types with 30 or more buildings) | Within 25% | A caution naming the type and the size of the gap. Beyond 50%: the type is treated as not modelled until the owner decides |

Whatever the outcome, the measured figures replace "not yet checked against metered buildings" on every screen.

**What S2-15 leaves untested even when it passes** (the reviewer: necessary but not sufficient): houses and small
shops, because benchmarking covers large buildings only; peaks and the hourly shape; described and census-tract
communities; the vacancy rule; calibration; any place other than the one or two with a benchmarking file; and whether
the files' year matches 2018 weather.

## 16. Risks, and what this design does not do

### 16.1 Risks

| Risk | Consequence | What the design does about it |
|---|---|---|
| The trial flatters the method (models against models) | Real errors larger than section 5's. The reviewer's judgement: a hundred uncalibrated homes 10 to 25% off, one building 40 to 60% | A first check after wave 2 (S2-15a) with pass marks agreed beforehand (decision 24); the full check S2-15b; every screen says "not yet checked against metered buildings" until then |
| Gas is matched much worse than electricity (5.6) | A gas-using building typically 26 to 56% off; a hundred commercial buildings 9 to 13% off; gas given to buildings that have none | Gas errors are reported beside electricity everywhere; the screens ask for heating fuel first; gas peaks are marked untested |
| One apartment building's peak about twice too high under the approved rule (8.1) | Wrong sizing in stage 4 for small sites with one large residential building | Stated with its size on every such result; decision 17, where option (c) brings it within about 8% but amends an approved decision |
| Homes' electricity above utility sales | Totals 12 to 22% high unless calibrated. The vacancy rule does not reduce this (8.3; the first draft listed it here as a remedy, wrongly) | The caution on every result, and the offered correction (decision 11) |
| Commercial peak too early; borrowed weather | Battery and solar value in stage 4 biased | Cautions with the selection's own figures; no correction, as decided on 2026-12-27 |
| Census prior untested | Might not help, or might hurt, where the tract mix is unlike the pool | Switched off until S2-12 has measured it (decision 21) |
| The peak at the switch is not demonstrated (7.5) | A jump in the peak between 1,999 and 2,001 buildings | S2-7b measures both methods at four sizes on two kinds of community before the switch is trusted |
| The range of one apartment building rests on an assumption about how alike its homes are (8.1) | Too narrow under option (c), too wide under (a*) | Said beside the range; not measurable from the models |
| Small pools (Alexandria: 284 home models; Richmond: 369) | Fewer close matches; totals rest on few models | Labels show it; stage 1's "fewer than 30 models" and "carried by few models" marks apply to stage 2 breakdowns |
| Hourly profiles stored for five places only | A widened match, or any other place, needs downloads | Fetch on demand; plain message otherwise |
| The 0.85 share and 3.3 m per story have no evidence behind them | 0.85 wrong by 15%: apartment buildings' electricity off by 3 to 7%, all in one direction. 3.3 m wrong: a commercial building whose floor area is estimated from its height is off in proportion | Marked estimated, `[verify]`, editable; decision 9 and assumption A1. S2-15 tests them only for large buildings |
| The shipped column and value lists are thin at first | Poor proposals on a new city's file | The user still confirms everything; lists grow by code change |
| City-scale performance not measured | Targets of 13.6 may not be met | S2-7b reports against each target. The first API story is built on S2-7a alone, so a shortfall at city scale surfaces in wave 5, beside it and not before it |
| The other branch changes `geo/` before it merges | Conflicts | S2-1 takes its files unchanged, by bringing over its commits |
| Green Button files differ between utilities | Reader fails on a real file | A sample from each test utility is asked of the owner; unknown layouts are refused with a message, not guessed |

### 16.2 What stage 2 does not do

- **No reshaping of the hourly curve** in calibration (approved), and no correction of the early commercial peak.
- **No what-if** (electrification, efficiency, solar, electric vehicles): stage 3. **No sizing or economics:** stage 4.
- **Only 2018 weather.** No other year, no typical year, no adjusting uploads for weather.
- **No address lookup,** because that would send the user's addresses to an outside service.
- **No industrial buildings,** and none of the commercial kinds ComStock lacks. They are listed, not estimated.
- **No common areas** of apartment buildings.
- **No 15-minute results.** Stored profiles are hourly; uploads are added up to hours.
- **No automatic splitting** of mixed-use buildings.
- **No download of city files by the app.** The user loads their own.
- **No matching across state lines.**
- **No guess at a single building's use** unless the owner chooses option (b) of decision 13.
- **No change to the old engine,** its API routes or its screens.

### 16.3 The trial scripts

The scripts and their outputs are in the repository, in `docs/validation/s2-design-trials/`. They are throwaway
scripts: they read the stock tables from, and wrote their intermediate files to, a scratch folder
(`/tmp/claude-0/s/860392299053/scratchpad/s2-design/`) that does not survive the session, so they document what was
done and do not run as they stand. `load.py` rebuilds the tables from the data root. S2-5 rewrites the trial as
`scripts/derive_match_settings.py` with tests, and its acceptance check is that it reproduces the tables here.

| Scripts | What they produced | Status |
|---|---|---|
| `weights.py`, `lmg.py` | The weights of 5.2 | Stand. The reviewer's own calculation agrees to three decimals |
| `loo4.py` (first part) | The blank costs of 5.2, from the five states | Stand |
| `loo.py`, `loo3.py`, `loo4.py`, `loo5.py`, `peak.py` | The first draft's tables in 5.2 to 5.6 and 10.3 | **Superseded, except the 100-building columns of 10.3.** They divided distances by the place's own spread, not the five states', as the text said. Kept for the record |
| `mfpeak.py` | The first table of 8.1 (against a random mix of homes) | Stands |
| `rev_core.py` | Shared code for the scripts below: the stated distance rule | New |
| `rev1.py` | The table of 5.6: electricity, gas and all fuels; the expected value and the drawn model; groups picked with equal chance and by weight | New |
| `rev2.py` | Labels in six places; how often the ranges hold the truth | New |
| `rev3.py` | The range of a small community by group (7.4) | New |
| `rev4.py` | One building's profile (10.1); apartment buildings (8.1); the hourly check of S2-9 | New |
| `rev5.py` | The calibration examples of 9.2; vacancy by place and fuel (8.3); uses with fewer than 30 models (5.3) | New |
| `rev6.py` | The tables of 5.2 to 5.5 again: number of candidates, scaling, wider pools, weights | New |
| `rev7.py` | The widths of a building's range (5.6) | New |

The reviewer's own scripts, written from the design's text, are in `docs/validation/s2-design-review-scripts/`.

Details of the trial a builder needs: lived-in homes only (`tenure` not `vacant`); ComStock models counted once per
place with their rows' weights added; models with zero electricity or zero total energy left out; numeric details
compared on logarithms and divided by the pooled five-state spread; gas errors for one building over buildings that
use gas; five seeds (100 to 104) of numpy's default generator, averaged; groups of 100 drawn 600 times, without
repeats when picked with equal chance and with repeats when picked by weight; ranges of totals from 200 groups with
200 repeats.

### 16.4 Assumptions and things not verified

- The 0.85 share of an apartment building's floor area inside its homes, and 3.3 m per story: assumptions with no
  evidence (decision 9, assumption A1).
- SEED export column names; Green Button field handling; what the DC and Philadelphia benchmarking files hold; whether
  2018 is among their years: not checked.
- NREL's comparison of ComStock with DC meters is for an earlier release (as stage 1 recorded).
- The census prior, the continuity of peaks at the switch, and every "not measured" target in 13.6: untested.
- The weights were worked out with floor area, stories and homes cut into eight equal-sized bands each. The reviewer
  tried four and twenty bands: the order of the details did not change; commercial floor area moved between 0.09
  and 0.14.
- Real-building accuracy: nothing in this document measures it.
- The reviewer did not rerun the alternatives of decisions 4 and 5; the architect's reruns of them (5.3, 5.5) are
  unreviewed. The reviewer did not reproduce ComStock's resampling within NREL's groups.
- Peaks: Washington only, electricity only. The 100-building columns of 10.3 come from the superseded script.
- Maryland's rows in 5.6 use 3,000 of its home models, drawn at random.
- For decision 17, the comparisons are with a random mix of DC apartment homes, or with homes alike on paper. How
  alike the homes of one real building are is not known from the models.
- The pass marks of decision 24 are the architect's judgement.
- What the reviewer could not judge and why: decision 9 (no evidence either way), the peak at the switch (not
  measured), decision 12 (nothing tested).
