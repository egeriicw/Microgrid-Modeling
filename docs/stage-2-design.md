# Stage 2 design: from a file or a description to a community

Status: **THIRD DRAFT for owner approval** (2026-12-28), revised to answer the second independent review
(`docs/validation/s2-design-review-2.md`; the first is `docs/validation/s2-design-review.md`). Sections 1 to 3 record
what the owner has already decided and are unchanged. Everything else is the architect's proposal. Nothing here is
built. Choices that change a number a user would see are not made in this document: they are put to the owner.

**The front page below is all the owner needs in order to decide.** After it come what changed, the full list of
decisions with the evidence, and the design. Every measured figure comes from trials on the real NREL tables
(section 16.3). **They compare models with models, not models with real buildings. Their errors are a floor: real
buildings will be further off** (section 5.7).

## Front page for the owner

### What stage 2 does

1. The user loads a file of real buildings and picks some on a map, or describes a community in words and numbers.
2. Each building is compared with NREL's modelled buildings for the place. The 20 most alike are kept.
3. The building's annual energy is the average of those 20. Their spread is its range. One of them lends its hourly
   profile, shown as an example of a building like this one.
4. A community is the sum of its buildings. Choosing among the 20 again and again, 200 times, gives the range of the
   total and of its peak.
5. The user can correct details, upload a building's meter data, and scale the result to known counts or known annual
   totals. Every result says what was known, what was estimated and what the user changed.

### What accuracy to expect

Annual electricity, typical error (half the cases are nearer, half further), in six test places. One building is
picked the way a real one would be: by sample weight (glossary).

| What the file says about a building | One home | One commercial building | A hundred homes | A hundred commercial buildings |
|---|---|---|---|---|
| Every detail, heating included | 19 to 23% | 17 to 34% | 2 to 4% | 4 to 7% |
| A parcel record: use, size, age | 29 to 34% | 19 to 34% | 4 to 5% | 5 to 7% |
| A parcel record plus heating fuel | 21 to 24% | no gain | 3 to 5% | no gain |
| Use only (no size) | 32 to 38% | 160 to 230% | about 4% | 16 to 18% |

- **These are models tested against models.** Real buildings have not been measured yet. The first reviewer's
  judgement, not a measurement: one real building 40 to 60% off, a hundred real homes 10 to 25% off.
- **Homes' electricity also runs 12 to 22% above utility sales** in the five states unless calibrated. Gas is worse
  than electricity everywhere: one gas-using building typically 20 to 55% off.
- **With only a parcel record, matching gives about the same annual energy as a plain average for the building type**
  (homes 30 to 38%, commercial 28 to 32%). What matching adds: an hourly profile, breakdowns by use of energy, a
  better figure as soon as heating details are known, and a result that responds when the user corrects a building.

### Decisions that need your judgement

**17. Apartment buildings.** On 2026-12-24 you kept "one modelled home times the number of homes" and passed over
drawing different homes per building. Both reviewers now recommend a mix of up to 20 modelled homes: the one-home rule
puts a single building's peak about twice too high (measured since). Recommended: the mix for the figure, the hourly
shape and the peak, with the wide range of the one-home rule (option d). *You give up:* one traceable NREL model
behind each apartment building, and a rule you had settled. *If you keep the approved rule:* the peak stays about
twice too high for one building, and results say so.

**11. Offer the state's utility sales as a correction for homes?** Recommended: offered, off until the user turns it
on, never for commercial buildings. Turned on, every home's electricity falls 12% in DC and 18% in Maryland. *You give
up, if it is off:* uncalibrated totals that are probably 12 to 22% high, with only a caution. *If on by default:* a
state-wide ratio applied to neighbourhoods where nothing shows it holds.

**13. Footprints that say nothing about use** (46% of DC's). Recommended: no figure for such a building; the group
gets a share of its census tract's energy. *You give up:* a number on every building. The alternative guesses each
building's use and marks it; a commercial building matched without its use is typically 48 to 66% off.

**9 and A1. Two figures with no evidence behind them.** 0.85 of an apartment building's floor area is inside its
homes; one story is 3.3 m high. Recommended: accept both as settings, marked estimated, and replace them when a source
is found. *You accept:* an error of 15% in the first moves apartment buildings' electricity 3 to 7%, all one way; an
error in the second passes straight into a commercial building's energy (4 m instead of 3.3 m: 20% too high).

**24. Pass marks for the first check against real buildings.** Recommended, the second reviewer's marks: matching
must do at least as well as a type average on the same buildings; one building within 40%; a hundred within 15%
(20% street by street). *Expect this:* the second reviewer's stress test suggests the stated ranges will hold real buildings
about 4 to 8 times in 10, not 8 or 9, so the range wording will probably have to change or the ranges be widened.

**14. May public city files be downloaded in cloud sessions?** (footprints, parcel records, energy benchmarking,
census tract boundaries; never committed). Recommended: yes. *Without it:* neither check against real buildings can
run, and four of the six test places are checked on NREL data only.

### Settings to accept as a group

The architect recommends each; both reviewers agree unless noted. "R1" and "R2" are the first and second reviewer.

| # | Setting | Recommended |
|---|---|---|
| 1 | How much each detail counts in the match | Weights worked out from the data (gain is modest; both reviewers: do not present them as finely tuned) |
| 2 | Homes: three labels, close, fair, loose | Lines at 0.10 and 0.33 |
| 3 | How many similar models, and a building's range | 20; the range runs from the 2.5th to the 97.5th percentile of the 20, for every building (R2's rule; replaces two rules R2 found in conflict) |
| 4 | Sizing | Commercial: energy per square foot times the real floor area. Homes: the modelled home as it is |
| 5, 23 | Where models come from | The place itself; wider only when it has fewer than 30 models of a use, and marked |
| 6 | The figure shown | Annual energy: the average of the 20. Peak: the middle of 200 repeats |
| 7, 25 | Large communities | From 2,000 buildings per sector, buildings alike are handled as a group, by the same chance method (25 is new; neither reviewer has seen it. R1 and R2: cannot tell for peaks until measured) |
| 8, 22 | Empty homes | Match to lived-in models, lower by the tract's vacancy rate; an empty home's share measured per place and fuel |
| 10, 20 | Calibration limits and conflicts | A factor between 0.5 and 2.0 is applied; conflicting inputs are refused; a user's own total beats the state ratio |
| 12 | Gaps and other years in meter data | Short gaps filled, long gaps from the model, other years lined up by weekday (untested) |
| 15, 16 | Map background; the old engine | No outside map service; the old engine is left alone |
| 18 | Commercial labels | Two, fair and loose: "close" did not differ from "fair" (R1's proposal) |
| 19 | One building's hourly profile | The example model scaled to the annual figure; for gas, the average of similar models where the example has none (R2's remedy) |
| 21 | Census mix as a guide for blank details | Built, switched off until tested |
| 26 | A described community | A list of notional buildings, each drawing from the place's models of its use (R2's proposal; new) |
| A2 to A4 | Three estimates | Sharing a tract by footprint area times stories; a mixed-use building takes its main use; buildings estimated from homes |

### Words used

- **Model:** one building NREL simulated for the place. A place has a few hundred to a few thousand. **Sample weight:** how many
  real buildings one model stands for. "By weight" means picked the way a real building would be.
- **Candidates:** the 20 models most like a building. **Expected value:** their average, each weighted by its chance
  of being picked. **Drawn model:** the one candidate picked by chance; it lends the hourly profile.
- **Repeat:** one full pass in which every building gets a drawn model. 200 repeats give a range.
- **Range, percentile:** the 5th percentile is the value that 5 results in 100 fall below. A range from the 5th to
  the 95th leaves 5 in 100 out on each side. "Held the truth 8 in 10" means the true value fell inside 8 times in 10.
- **Tie:** models equally like a building; all are kept, so a building described only by its use has hundreds.
- **Calibration, factor:** scaling results to a known count or total; the factor is what they are multiplied by.
- **Parcel record:** what a tax file gives: use, floor area, year built, stories, homes. No heating details.

**To start building,** the first wave needs decision 9 with A1 and settings 1 to 5, 18, 21 and 23. The rest can
follow (section 14).

## Changes since the first draft

Two independent reviews have been answered. The first (verdict "approve with named changes") led to the second
draft; the second (verdict "ready for the owner with named changes") led to this one. No finding of either review
was rejected. Where the architect goes beyond a reviewer or qualifies a finding, it is said at the end of each list.

### This round: what was wrong in the second draft, and is corrected

1. **The accuracy of one commercial building was stated for models picked with equal chance** (finding N1). One
   commercial model can stand for many real buildings, so a real building picked at random is a model picked by
   sample weight. The second draft made this correction for groups of a hundred and not for one building, and did
   not say so. Picked by weight, one commercial building's electricity is typically 17 to 34% off, not 21 to 24%,
   and each place's figure is uncertain by 5 to 10 points because a few models carry most of the weight
   (Philadelphia's 1,753 models carry the information of about 65). Without a floor area it is 160 to 230% off, not
   about 75%. A building's range held the truth "about 9 in 10" for homes only: for commercial buildings 79 to 94%.
   Every single-building statement was run again by weight: decisions 1, 3, 6, 13, 18 and 19, sections 5.2, 5.4, 5.6,
   10.1 and 10.3, and the limits for the owner. Homes do not change: every home model of a place has the same weight.
2. **Decision 17 was not put fairly** (N2). The draft did not say that the owner had already passed over drawing
   different homes per building on 2026-12-24. Its test of option (c) drew the "true" homes the way (c) works, so
   (c) could not fail it. "Within about 8%" and "plus or minus 16%" described that case only: in a harder test, homes
   that share one building's systems, (c)'s range held the true annual energy 23 to 46% of the time. Section 8.1 is
   rewritten, with a fourth option.
3. **The pass marks would have been met by a method with no skill** (N3), and the draft did not tell the owner that
   on a parcel record matching gives about the same annual energy as a type average. One mark could not be tested at
   all under decision 18(b). Section 15 is rewritten.
4. **The calibration rules were incomplete** (N4). The state-sales switch had no formula. The range test came before
   the count factor, so a total equal to the model after counts drew a warning. The text refused a case its own
   script accepted (a sector that is all uploads). Three cases divided by zero. Nothing said whether a count of homes
   includes empty ones, or what happens to the other factors when one is outside the limits. Section 9.2 is rewritten
   and its examples grow from 7 to 20.
5. **"The same formula serves any breakdown" was false** (N5). With one random number per repeat the parts of a
   total did not add up to it (by -14% to +10% in a community of 40 buildings, -5% to +4% in 300), a part could go
   negative, and the range of the peak above the switch was not defined. Section 7.4 step 5 is replaced.
6. **"The hours shown always add up to the annual figure shown" was false for gas** (N6). A third of homes and a
   fifth of commercial buildings that show a gas figure have an example model with no gas. Section 10.1 now has a
   rule for every case.
7. **"Every dependency is listed" was false** (N7). S2-15a needed rules and decisions scheduled later; S2-7b was to
   measure peaks before S2-9 built them; S2-13a covered routes whose code did not exist yet; S2-12 and S2-10 lacked
   listed needs; decision 9 was listed for wave 4 though S2-2 sets it in wave 1; the "one owner" of calibration came
   two waves after the first code that had to scale; and no story owned section 4.4. Section 14 is corrected.
8. **One building had two ranges** (N8): from its candidates in 5.4 and 10.1, from the 200 repeats in 7.3. **Decision
   3(d) had no cut-off** and could show a narrower range when less was known (N9). **A small described community was
   defined twice** (N10). One rule each now: 7.3, decision 3(e), 7.4.
9. **Wording.** "Homes use 12 to 22% less than modelled" should be 11 to 18% less (the model is 12 to 22% above
   sales). The limits for the owner gave 21 to 24% for "use and size known", which is wrong for a home on a parcel
   record (29 to 34%). The commercial figures of 7.4 came from resampling whole models, not NREL's groups as 7.2
   requires (rerun: no material change). A single house is shown at about 93% of a lived-in house, and the screen
   did not say why.
10. **Found by the architect while answering.** The hundred commercial buildings of the peak table (10.3) were
    picked with equal chance; rerun by weight. And a described commercial community, worked out the obvious way
    (each model's energy per square foot times the average floor area), held the true total only 2 to 49% of the
    time, because small models use more per square foot; 7.4 now says how it must be done (done properly: 80 to 92%).

**What else changed this round:** a front page; a plain summary at the head of sections 5, 7 and 9; the decisions
split into six for the owner's judgement and a group of settings; the reviewers' views moved to a table of their own;
decision 3 has one range rule for every building; decision 17 has option (d); decisions 25 and 26 are new; the new
trial scripts read the data root and can be run again (16.3).

**Where the architect goes beyond the second review or qualifies it:**

- *Finding N5.* The second reviewer's remedy is an independent random number for each finest part. The architect proposes
  something simpler that needs no formula: share out each group's buildings among its candidates by chance (decision
  25). It is the building-by-building method done in one step, so parts add up, nothing goes negative and the peak
  has its range. Both were measured and hold the truth equally often (7.4). The second reviewer has not seen it.
- *Finding N2.* The second reviewer's form (the mix for the figure and the peak, the one-home range for annual energy) is
  adopted as option (d), and carried into the repeats so that the peak's range is covered too: in each repeat the
  building has the shape of the mix at the level of one drawn home. Measured: 8.1.
- *Finding N3.* The second reviewer's table was at equal chance. By weight, matching on a parcel record is level with the
  type average in two places for commercial buildings, better in three and worse in one; the conclusion stands.
- *Finding N6.* The remedy is adopted. The owner should know how often it applies: for 35 to 57% of buildings that
  show a gas figure, the gas hours are an average, not the example's (10.1).
- No finding is disputed.
- Decision 17(d) inside the repeats, decisions 25 and 26, the rewritten 9.2 and the new pass marks have **not been
  seen by either reviewer**.

### The first round: what was wrong in the first draft, and was corrected in the second

1. **"The vacancy rule already removes part of the gap to utility sales."** It removes none. It keeps stage 2's
   totals equal to stage 1's, which would otherwise be 7.6 to 9.6% higher (8.3, 9.4, 16.1).
2. **The range of a small described community or census-tract community** left out the chance element of single
   buildings and held the truth only 38 to 53% of the time for 100 buildings (7.1, 7.4).
3. **The hours of one building did not add up to its annual figure** (7.3, 10.1, decision 19; completed for gas in
   this round).
4. **Decision 17 said annual energy would stay "as approved".** It cannot, if decision 6 is taken as recommended
   (8.1).
5. **The accuracy tables described the wrong figure:** the error of the one drawn model, not of the expected value
   that is shown (5.6).
6. **The count factor did not add up when some buildings had uploaded data** (9.2, decision 20).
7. **"A hundred buildings are within 4 to 7%, whatever is known."** True for electricity, not for gas (5.6).
8. **"Use only: a hundred commercial buildings 33 to 57% off."** Mostly an effect of picking models with equal
   chance. By weight: 16 to 18% (5.6).
9. **"Richmond, Alexandria and Cuyahoga County were not used to set the lines."** For commercial buildings Richmond
   and Alexandria mostly reuse Washington's models. The independent checks are Cuyahoga County and Maryland (5.6).
10. **"77 to 87% of fully described homes are close."** The trial scripts did not use the distance rule the text
    stated. Under it: 66% in Washington, 82 to 85% in Philadelphia, Cuyahoga County and Maryland, 40% in Richmond, 23%
    in Alexandria (5.1, 5.6, 16.3).
11. **"Fewer candidates are a little nearer for one building."** True only of the drawn model (5.4).
12. **"One apartment building's peak is about two and a half times too high."** Against homes alike on paper it is
    about twice (8.1).
13. **"The peak moves by the calibration factor."** Only when no building has uploaded data (9.5).
14. **Two acceptance checks contradicted the design** (S2-9, S2-5).
15. **"13,524 commercial models"** counted some twice: 11,872 different ones (5.2). **"The scripts are kept outside
    the repository":** they are in it (16.3).

The first round also added gas beside electricity, groups picked by weight, decisions 18 to 24, assumptions A1 to A4,
the first reviewer's judgement of real-building accuracy (5.7), the split of S2-7 and S2-15, and a first check
against real buildings after wave 2.

## Decisions for the owner: the full list

The front page sorts these into six for the owner's judgement and a group of settings. This is the full list, in
number order, with the options and what each changes. Decisions 1 to 13, 17 to 23, 25 and 26 change numbers a user
would see. Decisions 14 to 16 are permissions and structure. Decision 24 sets how the check against real buildings is
judged. "Rec." is the architect's recommendation. The two reviewers' views are in the table that follows. Numbers 1
to 24 are as in the second draft. Single-building figures are for buildings picked by weight (glossary) unless marked.

| # | Decision | Options | Rec. | What it changes |
|---|---|---|---|---|
| 1 | **How much each building detail counts in the match score** (5.2) | (a) Weights worked out from the data: how much each detail explains of energy use in the five states. (b) Every detail counts the same. (c) Weights set by hand | (a) | Which model each building gets. For a commercial building with every detail known, (a) was better than (b) in all four places tried: 20 to 34% off against 25 to 38%. With a parcel record, and for homes, they are equal |
| 2 | **Homes: where close, fair and loose begin** (5.6) | (A) close below a score of 0.10, fair below 0.33, loose from 0.33. (B) the same, but fair ends at 0.20, so a parcel record without heating fuel is loose | A | The label on every home and the shares by label on every total. No energy figure. Typical error by label: 17 to 21%, 25 to 27%, 32 to 38% |
| 3 | **How many candidates, and which range a single building shows** (5.4, 5.6) | (a) 1 candidate. (b) 5. (c) 20; range from the 5th to the 95th percentile of the candidates. (d) 20; lowest to highest where a building has about 20 candidates, 5th to 95th where many tie (the second draft's recommendation; **withdrawn:** it had no cut-off). (e) 20; range from the 2.5th to the 97.5th percentile of the candidates, for every building | (e) | How wide every building's range is and what is said beside it. Under (e) the range held the true value 91 to 95% of the time for homes ("about 9 in 10") and 79 to 94% for commercial buildings ("between 8 and 9 in 10"). Under (c): 82 to 86% and 74 to 83%. With 5 candidates: 56 to 69%. Width under (e) for a fully described building: about -47% to +72% of the figure for a home, -50% to +58% for a commercial building |
| 4 | **Whether a model is scaled to the real building's size** (5.5) | (a) Commercial: the model's energy per square foot times the real floor area. Homes: the modelled home as it is, chosen for its size. (b) Scale both. (c) Scale neither | (a) | Every annual and hourly figure. Scaling homes by floor area made totals 1 to 6% too high in the trial; not scaling commercial made them 3 to 5% too low |
| 5 | **Where models may come from** (5.3) | (a) The place itself; wider (county, then ComStock's sampling region, then state) only when the place has too few models of that use (decision 23), and marked. (b) Always the whole state. (c) The place only | (a) | Matching Philadelphia homes to the rest of Pennsylvania moved the electricity total by -5% with all details known and by +3 to +13% with details missing, and the gas total by +11% and by -15 to -24% |
| 6 | **What figure is shown as the answer** (7.3, 10.3) | (a) Annual energy and the average hourly shape: the expected value. Peak: the middle of the peaks from 200 repeats. The chart's highest hour is then below the peak shown, and the screen says so. (b) One draw for everything. (c) The expected value for everything. (d) As (a), but the chart is one repeat scaled to the annual figure (not measured) | (a) | Peaks. An average of candidates is too smooth: for 10 homes its peak was 23 to 25% below the true peak. One draw gives a different answer on every seed and is further off for one building: 27 to 31% against 19 to 23% for a home, 24 to 37% against 17 to 34% for a commercial building |
| 7 | **When to stop drawing a model per building and work by group** (7) | Switch at 500, 2,000 or 10,000 buildings per sector, or never | 2,000 | Speed, and whether a single building's result is stored. With decision 25(a) the group method is the same chance method done in bulk, so figures and ranges should not jump; S2-7b and S2-9 measure it before the switch is trusted (7.5) |
| 8 | **Empty homes** (8.3) | (a) Match to lived-in models only, then lower each residential building's energy by the vacancy rate of its census tract. The user can set a building's rate. (b) Ignore vacancy. (c) Let whole buildings come out empty by chance | (a) | Under (a) a place's total equals stage 1's. Under (b) it would be 7.6 to 9.6% above. **Neither brings homes closer to utility sales.** Under (c) a 200-home building could be drawn as wholly empty |
| 9 | **Floor area of one apartment, when only the building's is known** (8.2) | (a) Building floor area times 0.85, divided by the number of homes, marked estimated. (b) No allowance for corridors and stairs (1.00). (c) Ask the user every time | (a) | Which modelled home an apartment building gets. **There is no evidence for 0.85.** If the true share is 15% away from it, the electricity of a place's apartment buildings is off by 3 to 7%, in one direction |
| 10 | **Calibration limits** (9.3) | A factor is applied when it lies between: (a) 0.5 and 2.0, with a warning whenever the known total lies outside the model's own range. (b) 0.8 and 1.25. (c) No limit | (a) | Whether a total such as "homes use 11 to 18% less than modelled" (factor 0.82 to 0.89) is applied quietly, applied with a warning, or refused. The test is made after the count factor (9.2) |
| 11 | **Should the model offer the state's utility sales as a correction** (9.4) | (a) Offered for homes, off unless the user turns it on, labelled. Never for commercial buildings. (b) On by default. (c) Not offered: only a caution | (a) | Turned on, every home without uploaded electricity data is multiplied by the state's ratio: 0.88 in DC, 0.82 in Maryland. The gap is only partly explained, and it is measured for a state, not a neighbourhood |
| 12 | **Metered data: gaps and other years** (11.3) | Gaps: (a) up to 2 hours filled from the neighbours, longer gaps from the modelled shape, more than 10% missing treated as monthly totals, more than half refused. (b) refuse any gap. Year: (a) moved by up to 3 days so weekdays line up with 2018. (b) by calendar date. (c) refuse other years | (a), (a) | The hours a metered building contributes to a total, and whether its weekends fall on the model's weekends |
| 13 | **Footprints with no use** (4.4) | (a) No figure for the single building ("use unknown"); the group gets a share of its census tract's energy, by footprint area (assumption A2). (b) The model guesses each building's use from its size and the tract's counts, marked as a guess | (a) | Under (b) every footprint gets a number that rests on a guess. In the trial a commercial building matched without its use was typically 48 to 66% off. 46% of DC's footprints have no use |
| 14 | **Public city files in cloud sessions** (14, 15) | Allow downloading public footprints, parcel records, energy benchmarking files and census tract boundaries to the data root, never committed. Or the owner supplies them | Allow | Without them: no tract can be found from a position (S2-12, wave 2), four test places are checked on NREL data only, and neither check against real buildings can run |
| 15 | **A background map** (13.5) | (a) None by default: footprints on a plain background. (b) A public map service | (a) | A map service is told which area the user is looking at. It changes no number |
| 16 | **The old sampling engine** (13.1) | (a) Stage 2 does not use `community_load/synthetic`; it stays for the existing screens until stage 2 screens replace them. (b) Re-point it at the stock layer first | (a) | Under (a) a described community is worked out by the same method as a real one. The old engine's runs keep their own numbers |
| 17 | **Apartment buildings** (8.1). **On 2026-12-24 the owner kept "one modelled home times the number of homes" and passed over drawing different homes per building. Options (c) and (d) reopen that** | (a) One drawn home for all homes inside each repeat; the annual figure shown is the expected value (decision 6). (a*) The approved rule to the letter: annual energy and hours from the one drawn home. (c) A mix of up to 20 drawn homes for the figure, the shape, the peak and the range. (d) The mix for the figure, the shape and the peak; the range of annual energy is one home's range times the number of homes, as under (a) | (d). The design builds (a) until the owner says otherwise | One building of 50 homes. Peak shown against the true peak: (a) 2.0 times, (c) and (d) 1.0 to 1.1. Annual figure: the same under (a), (c), (d). How often the range held the true annual energy when the homes share the building's systems: (c) 23 to 46%, (a) and (d) 92 to 100%. **Given up under (c) and (d):** one traceable NREL model behind each apartment building, and a settled rule |
| 18 | **Commercial buildings: two labels or three** (5.6) | (a) Three, as for homes: close below 0.03, fair below 0.06, loose from 0.06 or when use or floor area is unknown. (b) Two: "fair" when use and floor area are known, "loose" otherwise | (b) | The label on every commercial building. Close and fair did not differ reliably in six places: electricity 20 to 33% against 19 to 37%. Loose does: 82 to 102%. Gas separates them somewhat (27 to 39% against 31 to 48%), so the prompt to add heating fuel stays |
| 19 | **One building's hourly profile** (10.1) | Electricity: (a) the drawn model's profile, scaled so its hours add up to the annual figure shown; the peak given separately as the middle of the candidates' peaks. (b) The average of the candidates' profiles. (c) The drawn model's profile unscaled, with its own annual energy beside the expected value. Gas and other fuels: (g1) as (a) where the drawn model has the fuel and needs scaling by no more than 2 either way, else the average of the candidates that have it. (g2) always that average. (g3) no gas hours where the drawn model has none, and say so | (a) with (g1) | Electricity, highest hour of the profile against the true peak, Washington: (a) typically 42 to 49% off for homes, 24 to 31% commercial; (b) 48 to 54% too low for homes. Gas: under (g3) one building in three to five shows a gas figure with no gas hours and its hours are missing from every total. Under (g1) the average is used for 35 to 57% of buildings |
| 20 | **Calibration when the known values conflict** (9.2, 9.5) | (a) A community total and sector totals that disagree: refuse, or let one win. (b) The state-sales switch on and a total from the user: the user's total wins, or refuse both. (c) Counts by use and by tract at once: one way of cutting only, or fit both. (d) A known total that includes buildings the model has no figure for: not applied until resolved, or applied with a warning. (e) The calibrated peak: worked out in each repeat, or the uncalibrated peak times the factor. (f) A count factor and an energy factor each inside the limits whose product is outside: warn, or refuse | (a) refuse. (b) the user's total wins. (c) one way of cutting. (d) not applied until resolved. (e) in each repeat. (f) warn | Which factor every building without uploaded data is multiplied by. (e): with 20 of 100 homes uploaded the short cut is 4% low, with 50 it is 15% low (the second reviewer's measurement) |
| 21 | **The census mix as a guide where a detail is blank** (5.3) | (a) Built, switched off until S2-12 has tested it; the owner is then asked. (b) Switched on from the start. (c) Not built | (a) | Which model a building gets wherever a detail is blank. Not tested. Every figure in this document is without it |
| 22 | **An empty home's energy as a share of a lived-in home's** (8.3) | (a) Measured for each place and each fuel. (b) Measured for each place, electricity's share used for every fuel. (c) 0.30 everywhere | (a) | Residential gas and electricity totals, by up to 1.2%. In Alexandria an empty home uses 31% of the electricity but 16% of the gas |
| 23 | **How few models make a pool too small** (5.3) | (a) Fewer than 30 models of the building's use, as stage 1 uses before it prints a range. (b) A lower limit, such as 10. (c) Never widen | (a) | Whether a building is matched to models from outside its place. In the test places 30 widens the pool for grocery and health care in Alexandria (14 models each), small apartment houses in Alexandria (12), attached houses in Richmond (27) and mobile homes |
| 24 | **Pass marks for the check against real buildings** (15) | (a) The second reviewer's: matching at least as good as the type average on the same buildings, and better where heating is known; one building typically within 40%; a hundred at random within 15%, street by street within 20%; each building type within 25%; ranges hold 70% or 80% of the time as worded; labels tested by hiding details. (b) The second draft's: one building within 60%, a hundred within 25%, labels 5 points apart. (c) No marks | (a) | What happens to the labels, the wording and the method when the check reports. Marks (b) would be met by one average for every building (5.6), so they test NREL's models, not the matching |
| 25 | **How the range is worked out by group** (7.4). New | (a) Counts by chance: in each repeat a group's buildings are shared out among its candidates by one draw. (b) A formula with an independent random number for each finest part (the second reviewer's remedy). (c) The second draft's formula with one random number: **withdrawn**, its parts do not add up | (a) | The range of every total, breakdown and peak above the switch and for census-tract communities. (a) and (b) held the true total equally often, 75 to 91% over twelve cases (7.4). Only (a) gives the peak a range and makes breakdowns add up without a floor at zero |
| 26 | **A described community below the switch** (7.1, 7.4). New | (a) A list of notional buildings, as many as the description says of each use; each draws from all the place's models of its use, reweighted to the edited shares. (b) The buildings split into cells by use, period and fuel, with a rounding rule | (a) | Ranges and peaks of described communities. Under (a) the edited shares hold on average, not exactly in every repeat. Measured: the range held the true total 84 to 95% of the time for homes and 80 to 92% for commercial buildings |

**The reviewers' views.** R1 is the first reviewer (on the first draft), R2 the second (on the second draft).

| # | R1 | R2 |
|---|---|---|
| 1 | Agrees. The gain is nil for homes and modest for commercial; do not present the weights as finely tuned | Agrees. Add that a type average does as well on a parcel record (done: 5.6) |
| 2 | Agrees for homes | Agrees. Reproduced |
| 3 | Agrees with 20; proposed the lowest to highest | Agrees with 20; disagreed with (d) as written and proposed (e). Has not seen the final wording |
| 4, 5 | Agrees with the reasoning; alternatives not rerun | Agrees by reasoning; not rerun |
| 6 | Agrees with (a); asked that the hours add up | Agrees with (a) |
| 7 | Agrees for annual energy; cannot tell for peaks | The same; the peak's range was undefined above the switch (now decision 25) |
| 8 | Agrees | Agrees. Reproduced |
| 9 | Cannot tell: no evidence for 0.85 | Cannot tell: no evidence, and the design says so |
| 10 | Agrees, provided the arithmetic is settled | Agrees with (a); test the range after counts (done) |
| 11 | Agrees; the caution matters more now | Agrees; needed its formula (done: 9.4) |
| 12 | Agrees by reasoning; nothing tested | Agrees by reasoning; nothing tested |
| 13 | Agrees | Agrees. Common: 46% of DC footprints have no class |
| 14 | Agrees; needed by wave 2 | Agrees; also needed for tract boundaries |
| 15, 16 | Agrees | Agrees |
| 17 | Recommended (c) | Agrees with (c) for figure, shape and peak; **disagrees with its range**; proposed what is now (d). Has not seen (d) carried into the repeats |
| 18 | Proposed two labels | Agrees with (b). Gas does separate: keep the prompt to add heating fuel |
| 19 | Raised the problem | Agrees with (a) for electricity; disagreed for gas and proposed (g1) |
| 20 | Listed these as undefined | Agrees with (a) to (e); measured (e). Has not seen (f) |
| 21 | Listed as an untested choice | Agrees with (a). Untested |
| 22 | Proposed one share per fuel | Agrees. Alexandria's 16% reproduced |
| 23 | No view | Agrees. A consistent limit; no evidence for 30 itself; could be a default |
| 24 | Asked for pass marks to be agreed beforehand | **Disagreed with the second draft's numbers;** proposed (a) |
| 25 | Found the gap (the range of small communities) | Found the fault in the formula and proposed (b). Has not seen (a) |
| 26 | Not seen | Proposed (a) as the simplest. Has not seen it measured |
| A1 | Not seen | Cannot tell. The effect is right (3.3 against 4.0 m is +21%). Height is on 55% of DC footprints and stories on 21%, so it will be used often |
| A2 | Not seen | Cannot tell. Prefers area times stories where heights exist (adopted) |
| A3 | Not seen | Cannot tell: not measured |
| A4 | Not seen | Agrees |

**Assumptions that change numbers.** Each is a setting, marked estimated wherever it is used, and can be changed
later without rework. The owner is asked to confirm or replace each.

| # | Assumption | Where it applies | Its effect | Alternative |
|---|---|---|---|---|
| A1 | **3.3 m per story,** to turn a building's height into stories (4.1) | Only when a file gives a height and no number of stories. Floor area is then footprint area times stories. In DC's footprint file 55% of footprints have a height and 21% have stories, so it will be used often | For a commercial building, energy is in proportion to floor area, so an error passes straight through: if stories are really 4 m high, the building's energy is about 20% too high. For a home the effect is smaller. No evidence for 3.3 m; not measured `[verify]` | A different height for homes and for commercial buildings; or no estimate, and the building is loose |
| A2 | **Part of a census tract is shared out by footprint area times stories** where the file gives a height or stories for the tract's footprints, else by footprint area (4.4) | Census-tract communities, and footprints with no use (decision 13), when a box takes part of a tract | By footprint area alone a box holding the tract's tall buildings gets too small a share. Not measured | Footprint area alone; or the count of buildings |
| A3 | **A mixed-use building is matched on its main use only** (4.1) | Shops under flats, and the like, unless the user splits the record | The other use's energy is replaced by the main use's for that floor area. Not measured | Split by the floor areas in the file where it gives them |
| A4 | **The number of buildings, where only homes or floor area are known** (7.4) | Described communities given in homes; census-tract communities | Changes ranges and peaks, not annual energy: the same homes in fewer buildings are less certain and, under option (a) of decision 17, peak higher | The user states the number of buildings |

Also for the owner to confirm, because they are stated limits and not choices:

- **A single building is never known well.** In the trial its electricity is typically 19 to 24% off for a home whose
  heating is known, 29 to 34% for a home on a parcel record, and 17 to 34% for a commercial building whose use and
  floor area are known. A commercial building without a floor area is typically 160 to 230% off. One building in ten
  is more than 55 to 110% off. Gas is worse: 20 to 55% for a building that uses gas.
- **The trial's errors are a floor.** In the first reviewer's judgement, which is not a measurement, a hundred
  uncalibrated real homes should be expected 10 to 25% off, not 2 to 5%, and one real building 40 to 60% off. The
  first measured answer comes from S2-15a after wave 2, and for commercial buildings only.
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

### 4.4 When only the census mix is known, and footprints with no use

With tract tables alone, or footprints that say nothing about use, there is no honest figure for a single building.
This is common, not a corner case: in DC's footprint file 46% of the footprints have no use class. The tract's own
figures are used for the group:

- **Homes:** the census count of homes in the tract by building type (the stage 1 decision: counts from the census),
  with the mix of year built and heating fuel from the census where the file is on disk, and energy per home from
  ResStock models reweighted to that mix (7.4).
- **Commercial buildings:** ComStock places its floor area by census tract, so the tract's own rows are used, joined on
  both the 2010 and the 2020 tract codes as stage 1 requires.
- **Part of a tract** (a box over some footprints): the tract's figures times the selected share of the tract's
  footprints, measured by footprint area times stories where the file gives a height or stories for the tract's
  footprints, else by footprint area alone. This share is an estimate and is shown as one (assumption A2).

**A selection that mixes buildings with a use and footprints without one** (new: the second draft gave no rule, and no
work package owned this section). Buildings with a use are matched one by one. Footprints without a use are handled
tract by tract: their share is their size (as in the last bullet) divided by the size of all the tract's footprints
in the loaded file, and their energy is that share of the tract's figures. The two parts are added and are shown
separately: "212 buildings matched; 181 footprints with no use, estimated from their census tracts". The second part
has no per-building results, enters the hourly total with the tract's average shape, and takes its range from the
group method (7.4).

What this rule assumes, and says beside the figure: that the footprints without a use are like the tract's average.
Where a file labels its commercial buildings and leaves houses blank, that is false, and the second part carries too
much commercial energy. The alternative, the tract's figures minus the buildings that do have a use, needs every
building of the tract loaded and can come out negative; it is not proposed. S2-7b measures the rule on DC by hiding
the use of footprints that have one and comparing the result with their building-by-building total.

**Who builds it.** S2-7a shows "use unknown: give the use to get a figure for this building", counts such footprints
and their area in every result, and leaves them out of the total with a sentence saying so. S2-7b owns the tract
share and adds it to the total (section 14). Under option (b) of decision 13, S2-7a would guess a use instead.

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

**In plain words.** Each real building is compared with every modelled building of its place, detail by detail, and
gets a score: 0 is a twin. Its 20 nearest models are its candidates; their average is its annual energy and their
spread its range. Tested by hiding each model in turn and matching it to the rest: one building's electricity is
typically 17 to 34% off and a hundred together 2 to 7%; on a parcel record the annual figure is no better than an
average for the building type; gas is much worse than electricity.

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

**One rule for the spread (corrected after the first review).** The spreads are fixed numbers, shipped beside the weights. For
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
value, 7.3). One commercial building is picked by sample weight (5.6 explains why); round brackets hold the 5th to
95th percentile of that figure when the models are resampled, square brackets the equal-chance figure the second
draft gave. First entry: all details known. Second: a parcel record.

| | One building, typical error | Total of 100 picked by weight, typical error |
|---|---|---|
| DC commercial: weights from data | 21% (17 to 25) [21%] / 24% (20 to 30) [22%] | 4% / 5% |
| DC commercial: all equal | 27% (22 to 34) [25%] / 25% (19 to 32) [23%] | 5% / 5% |
| DC commercial: same use, then nearest floor area | 24% (20 to 31) [22%] / 24% (20 to 32) [22%] | 5% / 5% |
| Philadelphia commercial: weights from data | 34% (24 to 43) [22%] / 31% (25 to 43) [24%] | 7% / 7% |
| Philadelphia commercial: all equal | 38% (30 to 48) [26%] / 37% (28 to 53) [24%] | 10% / 7% |
| Philadelphia commercial: same use, then nearest floor area | 31% (27 to 45) [24%] / 31% (26 to 45) [24%] | 7% / 7% |
| Cuyahoga County commercial: weights from data | 30% (22 to 33) [21%] / 34% (28 to 37) [25%] | 5% / 5% |
| Cuyahoga County commercial: all equal | 38% (29 to 45) [26%] / 28% (23 to 38) [25%] | 11% / 5% |
| Cuyahoga County commercial: same use, then nearest floor area | 29% (23 to 39) [25%] / 29% (23 to 39) [25%] | 5% / 5% |
| Maryland commercial: weights from data | 20% (17 to 24) [21%] / 28% (22 to 31) [23%] | 5% / 5% |
| Maryland commercial: all equal | 25% (22 to 28) [27%] / 27% (23 to 29) [24%] | 10% / 5% |
| Maryland commercial: same use, then nearest floor area | 24% (20 to 26) [23%] / 24% (18 to 26) [23%] | 5% / 5% |
| DC homes: weights from data / all equal | 22% / 22% (all details); 32% / 33% (parcel) | 3% / 3%; 4% / 4% |
| Philadelphia homes: weights from data / all equal | 22% / 22%; 33% / 34% | 3% / 3%; 4% / 4% |

For homes, picking by weight changes nothing: every home model of a place has the same weight.

**How much to read into the weights** (the first reviewer's point, accepted). They are sound and repeatable, but they are not
finely tuned, and should not be presented as if they were:

- For homes they buy nothing over equal weights.
- For commercial buildings the gain is modest, and only when every detail is known: the data's weights beat equal
  weights in all four places, by 4 to 8 points, which is inside the uncertainty of each by-weight figure. With a
  parcel record no rule is reliably best, and one as simple as "same use, then nearest floor area" does as well. The
  0.80 in effect says "same use always wins".
- The weights answer "what explains energy use", not "what gives the best match", and they were worked out for
  electricity and all fuels. Worked out for gas alone, heating fuel would weigh 0.32 for homes, not 0.15, and building
  use 0.61 for commercial buildings, not 0.80 (the first reviewer's figures). This is one reason gas is matched worse than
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
- The candidates also give the building its **range** (10.1): from the 2.5th to the 97.5th percentile of their
  energy, each candidate counted by its chance (decision 3, option e). This is the only source of a single building's
  range (7.3).

**Why 20.** In the trial, electricity, all details known. Homes: Washington and Philadelphia. Commercial buildings:
Washington, Philadelphia, Cuyahoga County and Maryland, picked by weight, with the equal-chance figures of the second
draft in square brackets.

| Candidates | One building, typical error of the expected value: homes / commercial | The same for the one drawn model | Homes: range held the true value (5th to 95th / 2.5th to 97.5th / lowest to highest) | Commercial: the same | Range of a total of 100 held the true total (draws only) |
|---|---|---|---|---|---|
| 1 | 26 to 27% / 25 to 36% [22 to 25%] | 27 to 29% / 24 to 37% [23 to 25%] | no range possible | no range possible | not possible |
| 5 | 23% / 22 to 31% [20 to 22%] | 28 to 30% / 23 to 38% [24 to 25%] | 68 to 69% for all three | 56 to 64% / 58 to 67% / 60 to 69% [62 to 69%] | 68 to 83% |
| 20 | 22% / 20 to 34% [21 to 22%] | 30% / 27 to 37% [27 to 28%] | 82% / 91 to 92% / 91 to 92% | 77 to 81% / 79 to 87% / 83 to 93% [80 to 82% / 86 to 87% / 91 to 92%] | 71 to 87% |
| 50 | 22 to 23% / 20 to 32% [22 to 24%] | 31% / 30 to 41% [29 to 31%] | 88 to 89% / 93% / 96 to 97% | 79 to 87% / 85 to 91% / 90 to 97% [85 to 87% / 90 to 92% / 96 to 97%] | 67 to 83% |

Three things follow. The figure shown, the expected value, is as near with 20 candidates as with 5. With 5 the range
is far too narrow. And for commercial buildings picked by weight every range holds the truth less often than at equal
chance, by 2 to 9 points: the second draft's "91 to 92%" for the lowest to highest was an equal-chance figure.

**One range rule for every building (decision 3, option e; changed after the second review).** The first reviewer
proposed showing the lowest to the highest of the 20 candidates. The second draft adopted that only "where the
building has its 20 or so candidates" and kept the 5th to 95th where many models tie. The second reviewer showed two
faults: the cut-off was left to a builder's guess (a parcel record gives up to 36 candidates in DC and 69 in
Philadelphia), and at the cut-off the range could narrow as knowledge fell. The rule now proposed is the second
reviewer's: **the 2.5th to the 97.5th percentile of the candidates, for every building, whatever is known.** With 20
candidates of similar weight it is the lowest to the highest; with hundreds of tied candidates it trims the two wild
ends; there is no step between. 5.6 gives how often it holds the truth and how wide it is.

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

**Equal chance and by weight.** NREL gives each model a sample weight: the number of real buildings it stands for.
"Equal chance" counts every model once. "By weight" counts it as often as the buildings it stands for, which is how
a real building picked at random would fall. For homes the two are the same, because every home model of a place has
the same weight. For commercial buildings they are not: a few models of small buildings stand for most of the
buildings. By weight, DC's 1,662 commercial models carry the information of about 111, Philadelphia's 1,753 of about
65, Cuyahoga County's 1,655 of about 68 and Maryland's 1,839 of about 131; the ten heaviest models stand for 20 to
30% of the buildings. So by-weight figures for commercial buildings are the right ones to quote and are also
uncertain, by 5 to 10 points each.

**Four things changed in this table after the first review, and one after the second.**

1. **It reports the figure that will be shown.** Annual energy is shown as the expected value over the candidates
   (decision 6). The first draft's table gave the error of the one drawn model, which is larger (in brackets below).
2. **Gas is beside electricity.** Gas is calibrated (decision 10) and shown, and it is matched much worse.
3. **A hundred buildings are picked as a real place would be,** by sample weight. The first draft picked models with
   equal chance, but one commercial model can stand for many real buildings, so that flattered some rows and
   distorted others. Homes hardly change.
4. **Distances use the five-state spread** (5.1). Scores moved a little; errors hardly at all.
5. **One commercial building is given by weight too** (second review, finding N1). The second draft made correction 3
   for groups and not for single buildings, and did not say so. The by-weight table comes first; the large table
   after it keeps the equal-chance figures for one building, as a record and because homes do not change.

**One commercial building, picked by weight** (20 candidates, the expected value). Brackets: the 5th to 95th
percentile of the figure when the models are resampled.

| Place | Known | Electricity: typical error | 9 in 10 within | The same at equal chance | Gas, a building that uses gas: typical error | The same at equal chance |
|---|---|---|---|---|---|---|
| DC | All details | 21% (17 to 25) | 66% | 21% | 27% (22 to 41) | 39% |
| | Parcel record | 24% (19 to 30) | 59% | 22% | 50% (36 to 57) | 56% |
| | Use only (no floor area) | 172% (105 to 200) | above 1,000% | 74% | 86% | 80% |
| | Footprint, no use | 48% (38 to 63) | 209% | 37% | 82% | 72% |
| Philadelphia | All details | 34% (25 to 43) | 92% | 22% | 40% (37 to 47) | 43% |
| | Parcel record | 31% (26 to 45) | 82% | 24% | 48% (39 to 49) | 51% |
| | Use only (no floor area) | 186% (145 to 242) | 866% | 76% | 89% | 82% |
| | Footprint, no use | 54% (41 to 74) | 185% | 40% | 63% | 65% |
| Cuyahoga County | All details | 30% (22 to 33) | 77% | 21% | 29% (28 to 37) | 36% |
| | Parcel record | 34% (28 to 37) | 79% | 25% | 30% (25 to 33) | 45% |
| | Use only (no floor area) | 157% (98 to 195) | 817% | 70% | 90% | 78% |
| | Footprint, no use | 62% (48 to 91) | 249% | 35% | 71% | 55% |
| Maryland | All details | 20% (17 to 24) | 56% | 21% | 43% (33 to 52) | 40% |
| | Parcel record | 28% (22 to 30) | 56% | 23% | 46% (36 to 55) | 59% |
| | Use only (no floor area) | 232% (179 to 287) | 688% | 72% | 56% | 82% |
| | Footprint, no use | 54% (44 to 60) | 209% | 37% | 59% | 68% |
| Richmond (mostly Washington's models) | All details / parcel record | 17% (10 to 24) / 19% (11 to 26) | 68% / 58% | 22% / 22% | 23% / 42% | 40% / 61% |
| Alexandria (mostly Washington's models) | All details / parcel record | 22% (16 to 26) / 22% (18 to 28) | 67% / 60% | 24% / 23% | 29% / 53% | 40% / 52% |

How to read it:

- **With use and floor area known, one commercial building is typically 17 to 34% off,** not 21 to 24%. It is
  higher than at equal chance in Philadelphia and Cuyahoga County and level in Washington and Maryland. The brackets
  are wide; the direction is what matters.
- **Without a floor area the figure shown is typically 160 to 230% off, about three times too high.** The models
  that stand for most buildings are small, and the average of all models of a use is much larger than they are. Here
  the one drawn model is nearer than the average (69 to 85% off). This is why such a building is labelled loose and
  its screen says "size unknown: this could be several times off".
- **Without a use** (a footprint with its size): 48 to 66% off, not 37 to 40%.
- **Gas** is nearer by weight than at equal chance with all details known (23 to 43%), and about the same on a
  parcel record (30 to 53%).

**Result by what is known, one building picked with equal chance** (20 candidates, weights from data, average of five
seeds). The rows for homes are also their by-weight figures. For commercial buildings use the table above for one
building; the columns for a total of 100 are by weight in both.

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
the reverse. All fuels together, one building, the figure shown: 20 to 21% typical for homes when use and size are
known, and 15 to 25% for commercial buildings by weight (four places).

**How the hundred are picked matters for commercial buildings.** With equal chance instead of by weight, the same
figures are: electricity with use and size known, 3 to 5% typical (9 in 10 within 8 to 12%); gas 9 to 29% typical (26
to 56%), worst in Philadelphia; and "use only", 35 to 55% typical, almost all of it a one-sided error (-33% and -58%)
that is +9% and +2% when picked by weight (the first reviewer's figures). The first draft's "use only: 33 to 57%" was
mostly this effect.

**What this shows.**

1. **One building is never known well.** With every detail known and a near twin among the models, the electricity
   shown for a single home is typically 19 to 23% off, and one home in ten is more than 55 to 71% off. For a
   commercial building picked by weight it is typically 17 to 34% off, and one in ten is more than 56 to 92% off. Two
   buildings alike on paper differ this much in the models, because of who uses them and how.
2. **Groups are known much better, for electricity.** A hundred buildings picked by weight are typically within 2 to
   5% for homes, whatever is known (9 in 10 within 6 to 12%), and 4 to 7% for commercial buildings with a use and a
   floor area (9 in 10 within 11 to 16%).
3. **Gas is known much worse.** For one building that uses gas the figure is typically 20 to 55% off. A parcel record
   says nothing about heating, so the drawn model has gas where the building has none, or the reverse, for 24 to 41%
   of buildings. A hundred buildings are typically within 3 to 11% for homes, and 8 to 17% for commercial buildings.
4. **For homes, heating fuel is the detail worth asking for.** A parcel record alone leaves a home's electricity 29 to
   34% off; adding only the heating fuel brings it to 21 to 24%, and halves the share of homes given gas wrongly. The
   screens should ask for it first.
5. **For commercial buildings, use and floor area are what matter.** Without a floor area a single building is
   typically 160 to 230% off and a hundred together 16 to 18%. Heating and age add little for electricity. They
   matter for gas: 23 to 43% with them against 30 to 53% without.
6. **On a parcel record, matching is about as good as an average for the building type** (next table).

**What matching adds over a plain average** (new after the second review, finding N3). Three ways to give a building
an annual figure, tested on the same models: matching; the average of the building's type (for a commercial
building, the type's average energy per square foot times the building's floor area); and one average for every
building. Electricity, by weight, one building / a hundred together, typical error.

| | Matching, parcel record | Average for the type | One average for every building | Matching with heating known |
|---|---|---|---|---|
| DC homes | 32% / 4% | 33% / 4% | 40% / 5% | 22 to 24% / 3% |
| Philadelphia homes | 33% / 4% | 36% / 4% | 37% / 4% | 22 to 24% / 3% |
| Cuyahoga County homes | 31% / 5% | 33% / 5% | 33% / 5% | 19 to 22% / 2 to 3% |
| Maryland homes | 34% / 4% | 38% / 4% | 44% / 5% | 21% / 2 to 3% |
| DC commercial | 24% (20 to 30) / 5% | 29% (27 to 35) / 5% | 38% / 6% | 21% / 4% |
| Philadelphia commercial | 31% (25 to 44) / 7% | 30% (23 to 40) / 7% | 51% / 12% | 34% / 7% |
| Cuyahoga County commercial | 34% (28 to 37) / 5% | 31% (26 to 38) / 5% | 50% / 9% | 30% / 5% |
| Maryland commercial | 28% (22 to 31) / 5% | 28% (23 to 31) / 5% | 46% / 9% | 20% / 5% |

- **With a parcel record, matching gives about the same annual electricity as the type average:** 31 to 34% against
  33 to 38% for a home, 24 to 34% against 28 to 31% for a commercial building, and the same for a hundred. For annual
  electricity the method then has little skill beyond knowing the type and the size.
- **Its gain comes when heating is known** (homes: 19 to 24%), **and for gas.** On a parcel record a gas-using
  commercial building is typically 30 to 50% off by matching against 50 to 65% by the type average, and a home 22 to
  55% against 31 to 55%.
- **What matching adds that an average cannot:** an hourly profile for the building; breakdowns by fuel and by use of
  energy; a figure that improves at once when the user adds a heating fuel or corrects a detail; and a range that
  reflects how alike the candidates are.
- **What follows for the screens.** For a building labelled fair or loose the annual figure is described as "typical
  for a building of this type and size", not as a match to this building. The pass marks compare matching with the
  type average on real buildings (section 15).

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
shown). Homes, with the drawn model's error in brackets:

| Place | Fully described homes labelled close | Close: electricity; gas | Fair: electricity; gas | Loose: electricity; gas |
|---|---|---|---|---|
| DC | 66% | 20% (28%); 30% | 26% (34%); 39% | 34% (43%); 54% |
| Philadelphia | 82% | 21% (30%); 25% | 27% (36%); 30% | 35% (44%); 40% |
| Richmond (369 models) | 40% | 17% (27%); 27% | 26% (36%); 48% | 37% (48%); 62% |
| Alexandria (284 models) | 23% | 20% (24%); 40% | 26% (35%); 43% | 33% (40%); 53% |
| Cuyahoga County | 85% | 19% (26%); 21% | 25% (32%); 24% | 32% (41%); 34% |
| Maryland (3,000 of 9,000) | 85% | 20% (28%); 33% | 26% (34%); 46% | 38% (47%); 57% |

Commercial buildings, by weight, with the equal-chance figure of the second draft in square brackets:

| Place | Fully described buildings labelled close | Close: electricity; gas | Fair: electricity; gas | Loose: electricity; gas | Use and floor area known (close and fair together): electricity; gas |
|---|---|---|---|---|---|
| DC | 77% [84%] | 21% [21%]; 27% [39%] | 25% [22%]; 41% [53%] | 82% [59%]; 88% [76%] | 24%; 41% |
| Philadelphia | 81% [76%] | 33% [22%]; 39% [40%] | 37% [23%]; 44% [50%] | 100% [62%]; 89% [75%] | 35%; 42% |
| Richmond | 73% [79%] | 20% [21%]; 29% [42%] | 19% [22%]; 38% [54%] | 90% [61%]; 84% [76%] | 19%; 35% |
| Alexandria | 75% [74%] | 20% [23%]; 29% [40%] | 23% [23%]; 48% [49%] | 93% [57%]; 99% [76%] | 22%; 41% |
| Cuyahoga County | 81% [84%] | 27% [21%]; 29% [34%] | 33% [24%]; 31% [43%] | 102% [58%]; 86% [71%] | 31%; 31% |
| Maryland | 86% [79%] | 22% [22%]; 39% [39%] | 22% [22%]; 47% [56%] | 96% [60%]; 76% [75%] | 22%; 44% |

A hundred buildings of one label, picked by weight, electricity, typical error: homes 2% close, 3 to 4% fair, 4 to 5%
loose; commercial 4 to 6% close, 5 to 7% fair, 13 to 17% loose.

**Which places are independent checks (corrected).** The lines were set on Washington and Philadelphia and tested on
the same data there. The first draft called Richmond, Alexandria and Cuyahoga County places "not used to set the
lines". That is right for homes. For commercial buildings it is not: 1,256 of Richmond's 1,410 commercial models and
1,052 of Alexandria's 1,101 are Washington's own models, so those two rows repeat Washington's. The independent
checks for commercial buildings are Cuyahoga County and Maryland (added by the first reviewer). Both agree, so the
conclusion stands on two places, not three. The weights and blank costs come from all five states, so no place is
wholly independent of them; they barely differ by state.

**What the table says about the labels.**

- **Homes: three labels do tell buildings apart,** in all six places: 17 to 21%, 25 to 27%, 32 to 38% for electricity.
- **Commercial: close and fair are not reliably different.** By weight, close is 20 to 33% and fair 19 to 37%. Within
  a place the gap is 0 to 6 points, in one place it runs the wrong way, and each figure is uncertain by more than the
  gap. Only loose differs, and by weight it differs more than the second draft said: 82 to 102%, not 57 to 62%. The
  first reviewer judges three labels not honest for commercial buildings and proposes two; the second agrees. That is
  **decision 18**. Gas does separate somewhat (27 to 39% against 31 to 48%), so the prompt to add the heating fuel
  stays on commercial buildings too.
- **Fewer fully described homes are close than the first draft said** (corrected in the second draft). Under the
  stated distance rule: 66% in Washington (the first draft said 77%), 82% in Philadelphia, 85% in Cuyahoga County and
  Maryland, 40% in Richmond (42%) and 23% in Alexandria (32%). The cause is a small pool: with 284 models a near twin
  often does not exist.

Option B of decision 2 (fair ends at 0.20 for homes) would call a parcel record without heating fuel loose. That is
truer to the electricity errors (32 to 33% against 24%) but would label nearly every real file loose and stop the
label from telling buildings apart. Under A the screen says instead what to add: "add heating fuel to improve this
match".

**The ranges of one building** (decision 3; all details known and a parcel record; six places; how often the range
held the true value):

| | 5th to 95th of the candidates | 2.5th to 97.5th (option e, recommended) | Lowest to highest |
|---|---|---|---|
| Homes, electricity | 82 to 86% | 91 to 93% | 91 to 94% |
| Homes, gas (homes that use gas) | 79 to 91% | 89 to 95% | 90 to 96% |
| Commercial, electricity, by weight | 74 to 83% | 79 to 88% | 83 to 95% |
| Commercial, electricity, equal chance (the second draft's basis) | 77 to 82% | 83 to 87% | 91 to 92% |
| Commercial, gas, by weight | 75 to 85% | 77 to 87% | 78 to 91% |

With less known (footprint and use, use only, nothing) the 2.5th to 97.5th held the truth 92 to 95% of the time for
homes and 83 to 94% for commercial buildings by weight. So under option (e) the wording is **"about 9 in 10" for a
home and "between 8 and 9 in 10" for a commercial building**, for electricity; for a commercial building's gas,
"about 8 in 10". The second draft's "about 9 in 10" for commercial buildings rested on equal-chance figures.

The range of a **total** is a different thing (7.3): the 5th to 95th percentile of the 200 repeats. For totals of 2
to 100 buildings picked by weight, on a parcel record, it held the true total 84 to 91% of the time for homes and 78
to 87% for commercial buildings (Washington and Philadelphia): "about 8 in 10".

How wide the three ranges are, for the median building, relative to the figure shown (electricity; Washington and
Philadelphia averaged; commercial buildings by weight):

| Known | Candidates (median) | 5th to 95th | 2.5th to 97.5th | Lowest to highest |
|---|---|---|---|---|
| Homes, all details | 20 | -40% to +49% | -48% to +72% | -48% to +72% |
| Homes, parcel record | 21 to 22 | -53% to +78% | -60% to +118% | -60% to +119% |
| Homes, footprint and use | 29 to 55 | -55% to +93% | -61% to +125% | -65% to +146% |
| Homes, use only | 600 to 1,400 (every model of that use) | -59% to +99% | -63% to +135% | -75% to +350% |
| Homes, nothing | every model | -65% to +118% | -71% to +170% | -81% to +700% |
| Commercial, all details | 20 | -46% to +54% | -50% to +58% | -53% to +63% |
| Commercial, parcel record | 21 | -47% to +60% | -49% to +71% | -54% to +79% |
| Commercial, use only (no floor area) | 200 to 260 | -85% to +290% | -89% to +520% | -92% to more than +1,700% |
| Commercial, nothing | every model | -97% to +400% | -97% to +770% | -98% to more than +3,500% |

The 2.5th to 97.5th is the lowest to highest where a building has its 20 candidates, and stays usable where ties
bring in hundreds, with no step between. It widens as knowledge falls in every place tried, with one exception that
is level: in Washington the upper end for a home is +107% on a parcel record and +102% with use only.

### 5.7 What the trial does not show

- **It compares models with models.** A real building differs from every model in ways the models do not hold. Real
  errors will be larger: **the trial's errors are a floor.** S2-15a and S2-15b measure them against real buildings'
  reported annual energy.
- **What to expect instead (the first reviewer's judgement, not a measurement).** For homes one part is measured: the
  models run 12 to 22% above utility sales, and that part does not cancel in a group. The first reviewer therefore expects
  a hundred uncalibrated real homes to be 10 to 25% off, not 2 to 5%, and one real building 40 to 60% off, not 17 to
  34%. Both ranges are the first reviewer's judgement. The architect has no evidence against them and no better figure.
  They should be read beside every table in this section.
- **The groups were picked at random.** A real street has similar buildings with similar habits, so its errors do not
  cancel as well as a random hundred's do.
- **Totals in the trial cannot show a bias of the models themselves.** Stage 1 found homes' electricity 12 to 22% above
  utility sales. Matching inherits that in full (8.3, 9.4).
- **The typical error hides a tail.** One building in ten is further off than the "9 in 10 within" column, and that
  column is 60 to 100% for electricity and higher for gas.
- **Peaks** were tried for Washington only (10.3).
- **The census prior** of 5.3 was not tried.
- **The alternatives of decision 4 and decision 5** were rerun by the architect (5.3, 5.5) but by neither reviewer.
- **The ranges will hold real buildings less often than they held the models.** The second reviewer added scatter to
  the truth until the typical error reached 40 to 60%: the 5th-to-95th range then held 39 to 51% of commercial
  buildings and 50 to 72% of homes, and the lowest to highest 48 to 63% and 63 to 87%. "About 9 in 10" should be
  expected to be withdrawn after the first check against real buildings (section 15).
- **By-weight figures for commercial buildings are themselves uncertain** by 5 to 10 points (5.6).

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

**In plain words.** One building is matched by itself. A community is its buildings added up, and the whole
calculation is repeated 200 times, each building getting one of its candidates by chance each time; the spread of the
200 totals is the range, and the middle of the 200 peaks is the peak. From about 2,000 buildings, buildings alike are
handled as one group to save time, by the same chance method.

### 7.1 Three sizes, one method

| Size | Method | What the user gets |
|---|---|---|
| One building | Matched by itself (section 5) | Its matched model, label, annual energy with a range, and an hourly profile presented as an example of a building like this |
| Tens to about 2,000 buildings per sector | Each building matched by itself; totals from 200 repeats | Per-building results, totals with ranges, shares by label |
| More than about 2,000 (to a city of 200,000) | By group: buildings alike in their known details share one set of candidates. In each repeat the group's buildings are shared out among those candidates by chance (7.4, decision 25) | Totals, breakdowns and peaks with ranges. Any single building can still be opened and is then matched by itself |

The switch (decision 7) is counted per sector, because homes and commercial buildings are matched separately.

**The method depends on size only, not on how the community was defined (corrected after the first review).** The first draft
sent every described community and every census-tract community through the group method, whatever its size, and
the group method's range left out the chance element of single buildings. The first reviewer tested this on communities of
100 buildings: the stated range held the true total 38 to 53% of the time, where building by building it held 85 to
92%. The draft's own example, 300 rowhouses and 40 shops, fell in that case. Now:

- A described or census-tract community **below the switch** is turned into a list of notional buildings and worked
  out building by building (7.2), exactly like a real file. Its ranges and its peaks then come from draws, as
  decision 6 requires. 7.4 says exactly what a notional building is (decision 26); the second draft defined it twice.
- **Above the switch** every community is worked out by group, and the range always includes the chance element of
  single buildings (7.4, step 5).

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
- **The hours shown always add up to the annual figure shown** (corrected after the first review; the first draft showed a
  single building's annual energy as the expected value and its hours from the one drawn model, which do not add up).
  For a total, the average hourly shape adds up by construction. For one building see 10.1 and decision 19. The
  one stated exception is a fuel for which neither the candidates nor the pool have stored hours (10.1); it is
  counted in every result.
- **The highest hour of the average shape is below the peak shown,** because an average of possibilities is smoother
  than any one of them. For 10 homes it is about 25% below, for 100 homes about 5%, for 10 commercial buildings 2 to
  4% (10.3). The screen says so beside the chart: "average of the possible profiles; the peak is given separately".
  The alternative, charting one repeat scaled to the annual figure, is option (d) of decision 6.
- **The range of a total** (two buildings or more): the 5th to 95th percentile of the 200 repeats, as stage 1 gives
  its ranges. It joins the two chance elements properly, because both happen inside each repeat: which models NREL
  happened to simulate, and which candidate a building got. In the trial it held the true total 78 to 91% of the
  time for 2 to 100 buildings picked by weight: "about 8 in 10" (5.6).
- **The range of one building** (one rule, corrected after the second review): always the 2.5th to 97.5th percentile
  of its candidates' values (5.4, 10.1), whether the building is opened by itself, inside a community, or is the
  whole community. The second draft took "the range of any figure" from the repeats here and a building's range from
  its candidates in 5.4 and 10.1, so a community of one building had two ranges. The repeats are never used for the
  range of a single building, and a community of one building shows that building's range.
- **From one building to two** the rule changes. Measured on the same samples: one building's range held the truth
  87 to 94% of the time for homes and 79% for commercial buildings; a pair's range 84 to 90% and 78 to 80%. So how
  far the range can be trusted does not jump; its width falls, as it should when a second building is added. Using
  the 2.5th to 97.5th percentile for totals too would hold the truth more often (85 to 96%), but a place's total
  must carry the same range in stage 1 and stage 2, and stage 1's is the 5th to 95th by the owner's decision of
  2026-12-24. Not proposed.

### 7.4 By group (above the switch, described communities, census tracts)

1. **Group.** Buildings with the same known details form a group. Floor area, stories and number of homes are put in
   bands first (floor area in steps of 10%).
2. **Match the group** once, as one building would be (candidates and chances as in 5.4).
3. **Reweight.** Each model receives a weight for the community: for homes, the group's number of homes times the
   model's chance in that group, added over groups; for commercial buildings, the group's floor area times the chance,
   divided by the model's floor area.
4. **Add up.** Annual energy is the weights times the models' energy. The hourly load is the same weights times the
   stored hourly profiles (`microgrid.profiles.load_weighted_total`).
5. **Range (changed after the second review; decision 25).** 200 repeats. Each repeat resamples the models (step 1 of
   7.2) and then **shares out each group's buildings among the group's candidates by chance**: for a group of n
   buildings whose candidates have chances p1, p2, ..., one draw gives the number of buildings that get each
   candidate (the counts add up to n; statisticians call it a multinomial draw). The repeat's weights are those
   counts, sized as in step 3, and its annual energy, breakdowns and hourly load follow from them as in step 4. The
   range of any total or breakdown is the 5th to 95th percentile of the 200 results, and the peak is the middle of
   the 200 peaks, exactly as below the switch.

   This is the building-by-building method done in one step: giving n like buildings one candidate each by chance and
   counting how many got each candidate is the same thing as drawing the counts directly. So nothing is approximated
   except the banding of step 1, every breakdown adds up to its total inside every repeat, nothing can go negative,
   and the peak has a range above the switch. The cost is one draw per group instead of one per building.

   **What it replaces.** The second draft added the chance element by a formula with one random number per repeat
   ("total = sum of n x m + z x square root of the sum of n x s2") and said the same formula served any breakdown.
   The second reviewer showed that it does not: square roots do not add, so the parts of a total missed it, a small
   part could go negative, and no part was defined for the peak. The second reviewer's remedy, an independent random number
   for each finest part with a floor at zero, is option (b) of decision 25. It repairs the breakdowns but still gives
   the peak no range.

**Measured** (split-half test as the first reviewer's: a community taken by weight from one random half of a place's
models, matched on a parcel record to the other half; 80 splits of 150 repeats; commercial models resampled within
NREL's groups, as 7.2 requires). How often the range held the true electricity total, with its half-width; then how
often the ranges of the parts by building use held theirs; then how far the parts' sum was from the total inside one
repeat under the second draft's formula.

| Community | Buildings | Total held: second draft's formula / reviewer's formula / counts by chance | Half-width | Parts by use held: the same three | Second draft's formula: parts' sum minus the total, inside one repeat |
|---|---|---|---|---|---|
| DC homes | 40 | 88% / 88% / 86% | 14% | 85% / 84% / 85% | -14% to +10% |
| | 100 | 82% / 82% / 82% | 10% | 86% / 84% / 84% | -9% to +7% |
| | 300 | 81% / 81% / 81% | 6% | 81% / 82% / 81% | -5% to +4% |
| Philadelphia homes | 40 | 88% / 89% / 88% | 14% | 88% / 86% / 87% | -14% to +10% |
| | 100 | 84% / 82% / 84% | 9% | 82% / 84% / 82% | -8% to +7% |
| | 300 | 79% / 84% / 81% | 6% | 81% / 81% / 81% | -5% to +4% |
| DC commercial | 40 | 86% / 85% / 88% | 17% | 80% / 80% / 81% | -11% to +8% |
| | 100 | 82% / 82% / 84% | 12% | 82% / 81% / 80% | -8% to +6% |
| | 300 | 85% / 84% / 82% | 8% | 81% / 80% / 81% | -5% to +4% |
| Philadelphia commercial | 40 | 89% / 86% / 91% | 21 to 23% | 79% / 81% / 78% | -19% to +13% |
| | 100 | 78% / 78% / 75% | 16% | 84% / 82% / 83% | -16% to +12% |
| | 300 | 84% / 84% / 84% | 11% | 78% / 77% / 77% | -10% to +9% |

Under either formula a part came out negative in up to 0.7% of repeats before any floor; with counts by chance none
can.

With 80 splits each percentage is good to about 5 points. All three hold the true total about 8 times in 10, the
same as building by building, and that is what is said beside the range. The second draft's formula was right for
the total and wrong for its parts. The test is harsh on purpose: the "real" buildings come from a different half of
the models than the pool. (The second draft's table of this test resampled whole commercial models, not NREL's
groups; the second reviewer found, and this run confirms, that it makes no material difference.)

**A described community** ("300 rowhouses and 40 small shops in Richmond, more of them heated by electricity than
usual") starts from the place's own mix. It must say how many **buildings** it has of each use, not only how many
homes, because the range and the peak depend on it: "200 apartments" in 4 buildings is less certain than in 40. Where
the user gives only homes, the number of buildings is estimated from the place's typical homes per building for that
use, rounded to a whole number, and shown as estimated (assumption A4).

**One definition (decision 26; the second draft had two, and one of them produced fractions of buildings).**

1. *Reweight.* The user's edits to the shares of building use, period built and heating fuel are met by reweighting
   the place's models until each edited share is met (a standard method that adjusts one share after another,
   repeatedly, until all hold). A share that no model in the pool can supply is refused with the reason. Shares that
   cannot hold together (every home heated by electricity, and every home with a gas boiler) are refused too: if
   after 100 rounds any edited share is still more than half a point from its target, the description is refused,
   the shares that could not be met are named, and nothing changes.
2. *Notional buildings.* The community is a list of buildings, as many of each use as the description says. Nothing
   else is known about a notional building. **Its candidates are all the place's models of its use, and their chances
   are the reweighted weights.** Buildings are not split by period and fuel, so no fractions arise.
3. *Work it out* building by building below the switch and by group above it. The edited shares then hold on average
   over the repeats, not exactly in each one: with 300 rowhouses and "60% electric heat", a repeat has 60% give or
   take about 3 points. The range is a little wider for it.
4. *Commercial buildings need a size.* The description gives each use's number of buildings and, if the user has it,
   its total floor area. Each notional building takes its drawn model **as it is**, floor area included; where a
   total floor area is given, the use's energy is then scaled to it. It must not be done the other way, each model's
   energy per square foot times the average floor area: small models use more per square foot and are drawn as often
   as large ones, and in the trial that range held the true total only 2 to 49% of the time.

Measured in the same split-half test, with only the number of buildings of each use described (and for commercial
buildings each use's floor area): the range held the true total 84 to 94% of the time for homes, 86 to 95% when the shares of
heating fuel were described as well, and 80 to 92% for commercial buildings.

**Census tracts only** is the same thing with the shares taken from the census tables and the count of homes from
the census (4.4). There the number of residential buildings is estimated from the census's size bands (homes divided
by the middle of the band, rounded), and the number of commercial buildings is the sum of the ComStock weights of the
tract's rows, rounded; both are marked estimated (assumption A4). They affect ranges and peaks, not annual energy.

### 7.5 Continuity at the switch

- **The answer does not jump.** The expected value of 7.3 and the weighted sum of 7.4 are the same arithmetic, apart
  from the 10% bands.
- **The range does not jump (changed after the second review).** Both sides run the same resampling of models and
  the same draw of candidates: one building at a time below the switch, one group at a time above it (7.4, step 5).
  The only difference left is the banding of step 1. Before any correction the first reviewer measured the two
  ranges at 2,000 buildings as plus or minus 4.3% against 4.0% for DC homes and 5.3% against 4.6% for DC commercial
  buildings; the chance element of single buildings, which closes that gap, is plus or minus 1.5 to 2.1% for 2,000
  homes and 2.3 to 2.5% for 2,000 commercial buildings (the first reviewer's figures).
- **Peaks: defined the same way on both sides, not yet demonstrated.** With decision 25(a) the peak above the switch
  is the middle of the repeats' peaks, each repeat being a draw, as below it. (In the second draft it was the peak of
  the reweighted average profile, which is somewhat low, and it had no range.) That the two sides agree at 2,000 is
  now expected but has not been measured. Before the switch is trusted, one community is worked out at 500, 1,000,
  2,000 and 5,000 buildings by both methods, once for a community with a few very large buildings and once for one
  that is mostly apartment buildings. **S2-7b** measures annual energy and the width of its range; **S2-9**, which
  builds hourly results, measures the peak, its hour and the width of the peak's range (the second draft gave all of
  it to S2-7b, before peaks existed). Annual energy must agree within 1%, the peak within 2%, and each range's width
  within a fifth. If the peak does not, the switch moves up until it does, and the owner is told.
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

**Decision 17, put again after the second review.**

*What the owner has already decided.* The decision log of 2026-12-24 records: "Multifamily stays one modeled unit
times the unit count. The overstated peak is stated on every result", with the alternative considered "Draw
different units per building; switchable" and the reason "Owner's choice". Options (c) and (d) below are close to the
alternative that was passed over. The second draft said only that they "amend an approved decision". **The owner is
being asked again about something already decided, and is free to answer as before.**

*Why ask again: what is new since 2026-12-24.*

1. The overstated peak has been measured; on 2026-12-24 it had no size. For one building of 50 homes it is about
   twice (1.1 to 3.2 times); for five such buildings together 1.7 times; for twenty 1.2; for a hundred 1.05. So it
   matters for a site with one or a few apartment buildings and fades in a neighbourhood.
2. Decision 6, if taken as recommended, already makes the annual figure of an apartment building the average of 20
   modelled homes times the number of homes. What is left of the approved rule is what happens inside each repeat,
   and that sets the peak and the range, not the annual figure.
3. Two independent reviewers measured the options, and both recommend a mix for the figure and the peak.

*What was wrong with the second draft's case for (c).* Its test built the "true" building by drawing each of the 50
homes from the building's own candidates. That is how (c) works, so (c) could not fail it: its 0.99 for annual energy
and its "plus or minus 16%" followed by construction. The second reviewer repeated the test with a harder truth: 50
homes that are twins of one real home, sharing its heating fuel, systems and age, while the match still sees only a
parcel record. That is one plausible case, not a measurement; real buildings lie somewhere between the two tests.
The architect has run both again (`r2_3.py`). One building of 50 homes, the figure shown divided by the true one,
median (5th to 95th percentile):

| | Homes drawn from the building's candidates (the second draft's test) | Homes that share the building's systems (the second reviewer's test) | The second reviewer's own run of that test |
|---|---|---|---|
| Peak, (a): middle of repeats | 2.00 (1.29 to 3.22) | 1.99 (1.10 to 4.09) | 2.07 (0.91 to 4.10) |
| Peak, (a*): the one drawn home | 2.18 (0.65 to 5.80) | 2.13 (0.61 to 7.03) | 1.97 (0.53 to 5.97) |
| Peak, (c): middle of repeats | 1.08 (0.82 to 1.32) | 1.04 (0.65 to 2.00) | 1.01 (0.55 to 1.96) |
| Peak, (d): middle of repeats | 1.03 (0.74 to 1.32) | 0.99 (0.59 to 2.11) | not seen |
| Annual figure shown, (a), (c) and (d) alike | 1.00 (0.91 to 1.11) | 0.99 (0.71 to 1.69) | 0.96 (0.67 to 1.67) |
| Annual figure, (a*) | 0.94 (0.47 to 1.73) | 0.99 (0.40 to 2.31) | 0.95 (0.41 to 2.19) |
| How often the range held the true annual energy: (c)'s own range | 96 to 99% | **27 to 32%** | 24% |
| The same: one home's range times the number of homes, (a) and (d) | 100% | 98 to 100% | 95% |
| How often the range of the peak held the true peak: (c) | 91% | **59%** | not measured |
| The same: (d) | 100% | 95 to 97% | not seen |

Where two percentages are given, the first is for a 5th-to-95th range and the second for a 2.5th-to-97.5th.

Other sizes, the two tests in turn:

| Homes in the building | Peak (a) | Peak (c) | Peak (d) | (c)'s own range held the annual energy | (d)'s range of the peak held the peak |
|---|---|---|---|---|---|
| 3 (a building of 2 to 4 homes) | 1.33 / 1.32 | 1.01 / 1.02 | 0.91 / 0.93 | 89 to 94% / 60 to 70% | 98 to 100% / 91 to 95% |
| 10 | 1.69 / 1.71 | 1.00 / 1.01 | 0.97 / 0.95 | 88 to 92% / 39 to 46% | 99% / 90 to 97% |
| 50 | 2.00 / 1.99 | 1.08 / 1.04 | 1.03 / 0.99 | 96 to 99% / 27 to 32% | 100% / 95 to 97% |
| 200 | 2.06 / 2.20 | 1.13 / 1.09 | 1.09 / 1.06 | 100% / 23 to 28% | 100% / 95 to 97% |

*What this shows.*

- **(c) and (d) give the best central figure for the peak, in both tests.** (a) is about twice too high in both.
- **(c)'s range is not safe.** If the homes of a building share its systems, the range holds the true annual energy
  one time in four to one time in two, and the true peak six times in ten. The second draft's "within about 8%"
  described the easy test only.
- **(d) is safe in both tests,** and wider than needed in the easy one, where it held the truth every time. That is
  the price of not knowing how alike the homes of one real building are; the models cannot tell us.
- **Under (c) and (d) the peak drifts up with the size of the building,** from 1.00 at 10 homes to 1.13 at 200,
  because at most 20 modelled homes stand for all of them.
- **Annual energy for one building is uncertain under every option:** in the harder test the figure shown is
  anywhere from 0.7 to 1.7 times the true one.

*The options.*

| Option | An apartment building inside one repeat | Peak shown, one building of 50 homes | Range of its annual energy | Reopens the decision of 2026-12-24? |
|---|---|---|---|---|
| **(a) One home in every repeat** | One drawn home times the number of homes. The annual figure shown is still the expected value (decision 6) | About twice too high | One home's range times the number of homes | In the letter only, for the annual figure, as a consequence of decision 6 |
| **(a*) The approved rule to the letter** | The same, and the figure shown is that one drawn home's: apartment buildings become an exception to decision 6, and their figures move with the seed | 1.9 to 2.2 times, anywhere from 0.6 to 7 | The same | No |
| **(c) A mix** | Up to 20 freshly drawn homes, each standing for an equal share of the building's homes | 1.0 to 1.1 | The mix's own: too narrow if the homes share systems | **Yes** |
| **(d) The mix's shape at one home's level** (the second reviewer's form) | The hourly shape of that mix, scaled so that the building's annual energy in the repeat is one drawn home's times the number of homes | 1.0 to 1.1 | One home's range times the number of homes, as (a) | **Yes** |

The first draft's (b), a mixed shape with the one drawn home's annual energy as the figure shown, stays withdrawn.

*Option (d) defined, so that no builder has to guess.*

- **The figure shown** is the expected value over the candidates, times the number of homes, times the vacancy
  factor: as for every other building.
- **In each repeat** two draws are made from the building's candidates: one home for the level, and m homes for the
  mix, where m is the number of homes, or 20 if the building has more. The hourly profile is the sum of the m
  profiles times (number of homes divided by m), then multiplied so that it adds up to the level home's annual
  energy times the number of homes. So inside a repeat the hours add up to that repeat's annual figure.
- **The peak shown** is the middle of the repeats' peaks; its range is their 5th to 95th percentile. **The range of
  the building's annual energy** is the one rule of 7.3: the 2.5th to 97.5th percentile of one home's candidates,
  times the number of homes.
- **In a total** the building enters each repeat as above, so the range of a total carries the full one-home
  uncertainty of every apartment building in it. By group (7.4) the same two draws are made for each building of the
  group.
- **The hourly example on the building's screen** (10.1) is one mix of up to 20 drawn homes, scaled to the figure
  shown.
- **Details "from the matched model".** There is no single matched model. The screen shows the mix ("20 modelled
  homes: 12 heated by gas, 8 by electricity; built 1960 to 1999") and can list them.
- **Buildings of 2 to 4 homes** follow the same rule with m equal to the number of homes (first row of the table).

*What the owner gives up by choosing (c) or (d).* One traceable NREL model behind each apartment building: the screen
can no longer say "this building is modelled as NREL home number N, fifty times over". A rule that was settled, is
simple to explain and matches stage 1. And under (d) a wide range: for a building on a parcel record, about -60% to
+120% of the annual figure.

*What the owner gives up by keeping (a).* A single apartment building's peak stays about twice too high. The result
says so, with the size, as approved. That matters in stage 4 for sizing equipment on a site with one or a few
apartment buildings. Nothing is lost for annual energy, and nothing for a neighbourhood of a hundred buildings.

*Recommendations.* The first reviewer: (c). The second reviewer: (c) for the figure, the shape and the peak, with
(a)'s range for annual energy, which is (d). The architect: (d). **The work packages build (a) until the owner
decides.** (d) is a contained change in S2-7a (the repeat) and S2-9 (the profile).

For several buildings together the options draw closer. Five buildings of 50 homes: (a) 1.7 times, (c) 0.98 to
1.03. Twenty: (a) 1.2 times, (c) 1.00 to 1.01. A hundred: (a) 1.05 times, (c) 1.00. All of these compare with homes
that are alike on paper; against a random mix of DC apartment homes (the first table of this section) option (a) is
2.4 to 2.6 times too high.

### 8.2 The floor area of one home (decision 9)

Models are matched on one home's floor area. For a single-family home that is the building's. For an apartment
building it is the building's floor area, times the share that lies inside the homes, divided by the number of
homes. The share proposed is 0.85 (corridors, stairs and plant rooms take the rest). **There is no evidence for
0.85.** It is the architect's round figure; no source was consulted and nothing on disk supports it. It is marked
`[verify]`, and the value it produces is marked estimated. The user can enter a home's floor area instead.

What an error does (the first reviewer's measurement, parcel record): if a home's floor area is misjudged by 15%, the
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

**A single house on its own screen (added after the second review).** For one house the factor gives a figure that
matches neither state: with a tract rate of 10% it shows about 93% of a lived-in house's energy, where the house is
either lived in (100%) or empty (about 30%). The figure is right on average over many houses, which is what a total
needs. The screen says so: "allows for a 1 in 10 chance that this home is empty (the rate of its census tract)", and
one click sets the home to lived in or to empty, which is the building's own rate of 0 or 1 that decision 8 allows.

**What the rule does, and what it does not (corrected after the first review).** Stage 1's totals already contain the empty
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

**In plain words.** If the user knows a real total (how many homes, or a year's electricity for the area), the
model's figures are multiplied by one factor so that they add up to it. Uploaded meter data are never changed; only
the buildings without them are scaled. A factor below 0.5 or above 2 is not applied: it usually means the total and
the model do not cover the same buildings.

Approved: calibrate to known counts and known annual energy, report the factor, do not reshape the hourly curve.

### 9.1 What is held

| Held | When |
|---|---|
| **Uploaded energy data** of a building (section 3, rules 5 and 6) | Always. Calibration never changes it |
| **The census count of homes** by tract | For described communities and census-tract communities, per the stage 1 decision (counts from the census, mix and energy per home from ResStock). For a building file the file's own counts stand, and the census count is shown beside them as a check |
| **Counts the user gives**, by building use, or by census tract, or for each use in each tract (one way of cutting per sector: 9.2) | When given |
| **Annual totals the user gives**, per fuel (electricity, gas), for the whole community or per sector | When given. This includes a utility's total for the area where the user has one |

### 9.2 The arithmetic (rewritten after each review)

The first draft's count factor did not add up when some buildings had uploads. The second draft repaired that and
left gaps the second reviewer listed: no formula for the state-sales switch, the range test placed before the count
factor, a case the text refused and the script accepted, three divisions by zero, no rule for what a count of homes
means, and no rule for what happens to the other factors when one is outside the limits. This section replaces both.
Where a rule had to be chosen and the choice changes numbers, it is in decision 20; the rule written here is the
recommended one. The reference for every rule is `docs/validation/s2-design-trials/r2_5.py`: it is the arithmetic of
this section as one function, and it runs the examples below. Text and script were checked against each other case
by case.

**Terms.** For one fuel, E(b) is a building's modelled annual figure after matching, sizing and the vacancy factor
(the expected value, 7.3). U(b) is its uploaded figure for that fuel, if it has one. A building is **uploaded for a
fuel** if it has data for that fuel (an electricity upload does not fix its gas). A building **has an upload** if it
is uploaded for any fuel. n(b) is what it counts as: its number of homes if residential, 1 if commercial. A **set**
is the buildings a known total covers: the community, or one sector.

**Everything is worked out afresh from the whole set of held values** each time any of them changes. No factor is
ever applied on top of an earlier factor. This is what makes the result independent of the order in which the user
gave the values.

**The order of working is fixed:** (1) uploads; (2) counts; (3) which totals apply; (4) energy factors; (5) limits
and the range test, on the figures after counts; (6) hourly values.

1. **Uploads stand.** A building uploaded for a fuel takes U(b) for that fuel. A building that has an upload stands
   for itself: its count factor is 1, for every fuel.
2. **Counts.** For a building use c with a known count N(c), let M(c) be the modelled count of that use and M_U(c)
   the part of it in buildings that have an upload. Then

   a(c) = (N(c) - M_U(c)) / (M(c) - M_U(c))

   and every building of that use without an upload stands for a(c) buildings, for every fuel. The count then
   closes: M_U + a x (M - M_U) = N. With a complete building file a(c) should be 1; if it is not, the difference is
   reported and the user chooses whether to apply it. A count factor outside 0.5 to 2.0 is not applied unless the
   user insists (9.3), and the rest of the calculation goes on with a(c) = 1.

   **A count of homes means all homes, empty ones included,** because the vacancy factor of 8.3 is already in E(b).
   The census count of homes is of that kind. A user who has a number of *households* (occupied homes) enters it in
   a separate field, and N = households / (1 - the vacancy rate). Entering occupied homes as the count of homes
   would lower energy twice (example 16), so the screen names the two fields plainly.
3. **Which totals apply,** for each fuel:
   - a community total alone: one factor for the community;
   - sector totals alone: one factor per sector that has one; the other sector is not calibrated and is marked so;
   - a community total and one sector total: the other sector's total is the difference, and is shown;
   - a community total and both sector totals: they must agree within 0.5%, else refused (decision 20a). When they
     agree, the result closes on the **sector** totals, so the community figure can differ from the community total
     entered by up to 0.5%, and the difference is shown (example 19);
   - a sector with no building in the community cannot take a total: refused;
   - the state-sales switch (9.4): applies to homes' electricity only when none of the above gives homes'
     electricity a total. A total of the user's wins and the switch is shown as set aside (decision 20b).
4. **Energy.** For a fuel with a known total T over a set:

   k = (T - sum of U(b) over buildings uploaded for the fuel) / (sum of a(b) x E(b) over the others)

   Every building in the set that is not uploaded for the fuel has its annual figure for that fuel, and each of its
   hourly values, multiplied by a(b) x k. The total then closes: uploads + k x the others = T. Electricity and gas
   are calibrated separately. Fuels with no known total are not changed by k (they are by a); "all fuels" is the sum
   of the fuels after calibration.

   **The state-sales switch is a ratio, not a total:** with the state's ratio r (0.88 in DC), every home not
   uploaded for electricity is multiplied by r, as if k = r. The total becomes uploads + r x the rest. It is not
   pinned to a known value, so it keeps its range (9.5).
5. **Limits and the range test** (9.3) are applied to each factor separately, **after counts**: the shown factor k is
   tested against 0.5 to 2.0, and T is compared with the 5th to 95th percentile of the set's total as modelled after
   the count factor, uploads included. (The second draft tested before counts, so a total exactly equal to the model
   after counts drew a warning: example 13.) **A factor outside the limits is not applied; every other count and
   total still is,** and the result lists which were applied and which were not (example 17). Where a building's
   count factor and energy factor are each inside the limits but multiply to less than 0.5 or more than 2.0, both
   are applied with a warning that names the product (decision 20f; example 18).
6. **Hourly values.** In every hour: uploaded buildings' own hours, plus k times the others' modelled hours (times
   a). The hours of the calibrated total therefore add up to T. The shape of the modelled part does not change.
7. **Both sets of figures are kept.** Every result shows the figure before calibration, the factors, and the figure
   after.

**Cases that must be defined.** Each is refused or resolved as below, with a message; a refusal changes nothing.

| Case | Rule | Message (in substance) |
|---|---|---|
| Uploads add up to as much as the known total or more, and some buildings have no upload (1,000 known, 1,200 uploaded) | **Refused** | "Your uploaded data add up to 1,200 MWh, more than your total of 1,000. The total and the uploads cannot cover the same buildings or the same year" |
| T - uploads is positive but small, so k is below 0.5 | The limit of 9.3 applies: not applied | As 9.3 |
| **Nothing to scale:** every building in the set is uploaded for the fuel, or the buildings that are not have no modelled energy for it (a gas total for homes none of which is modelled with gas; this was a division by zero) | No factor exists. If T is within 0.5% of the uploads' sum, **accepted** and reported. Otherwise **refused** | "All figures in this set are uploaded data; they add up to 1,200 and your total is 1,200." Or: "There is nothing to scale: uploads add up to 1,200, your total is 1,300" |
| A sector that is all uploads, inside a community total (the second draft's text refused this; its script accepted it) | That sector is as the row above; the other sector is calibrated to the difference | "Shops: all uploaded, 1,200. Homes taken as 2,200 - 1,200 = 1,000" |
| A known count below the count that has uploads (N < M_U) | **Refused** | "You gave 15 shops, but 20 shops have uploaded data" |
| A known count equal to the count that has uploads (N = M_U; the factor is 0) | Outside the limits of 9.3: **not applied.** If the user insists, the buildings without uploads count for nothing, and an energy total then meets "nothing to scale" | "Your count would leave no room for the 20 shops without uploaded data" |
| A known count for a use with no building in the community | **Refused** | "There is no building of this use to scale. Add or describe them" |
| Every building of the use has an upload, and N differs from M | **Refused** | "All 20 have uploaded data, so a count of 25 cannot be met by scaling" |
| A known total of zero or less | **Refused** | "A total must be above zero" |
| **A community total and totals for every sector, same fuel, that disagree** by more than 0.5% (decision 20a) | **Refused**; the user drops one | "Homes 2,400 and commercial 5,000 add up to 7,400; your community total is 6,500" |
| A community total and a total for one sector | The other sector's total is the difference. If that sector has no building, or the difference is not above its uploads, refused | Shown: "commercial total taken as 6,500 - 2,400 = 4,100" |
| A sector total only | That sector is calibrated; the other is not, and is marked so | |
| **The state-sales switch (9.4) is on and the user gives a total that covers homes' electricity** (decision 20b) | **The user's total wins.** The switch is shown as set aside. The two are never multiplied together | "Your own total is used; the state-wide ratio is not applied as well" |
| **Counts given both by building use and by census tract** (decision 20c) | **One way of cutting per sector:** by use, or by tract, or the full table of use within tract. Counts along both edges without the full table are refused | "Give counts by use, or by tract, or for each use in each tract" |
| **The known total includes buildings the model has no figure for** ("not modelled", or use unknown) (decision 20d) | Calibration asks. If the user says the total includes them, it is **not applied** until the user either enters a figure for those buildings (treated as uploads) or removes them from the total. The user may insist; every result then says their energy has been spread over the other buildings. Footprints with no use that carry a tract share (4.4) do have a figure and are scaled like any other | "Your total includes 12 buildings (180,000 ft2) the model has no figure for" |
| **Inside a repeat, the amount to be scaled is zero** (every drawn model of the set lacks the fuel) though it is not zero for the expected values | That repeat takes the shown factor's figures (the expected values times k) for that set and fuel. Counted and reported if it happens in more than 1 repeat in 100 | none |

**What the limits of 9.3 test.** They test the factor that is shown: k (or a) worked out on the expected values.
Inside the repeats the factor is worked out again (9.5) and is not tested again.

**The arithmetic closes, and the order does not matter: worked examples** (made-up numbers; every line is printed by
`r2_5.py`).

| Example | Working | Result |
|---|---|---|
| 1. Counts with uploads. 100 shops modelled, 20 of them with uploads, 120 shops known | a = (120 - 20) / (100 - 20) = 1.25 | 20 + 80 x 1.25 = **120** shops |
| 2. Energy with uploads. The same 100 shops: 20 uploads of 60 MWh, 80 modelled at 50 MWh, known electricity 5,000 MWh | k = (5,000 - 1,200) / 4,000 = 0.95 | 1,200 + 0.95 x 4,000 = **5,000** |
| 3. Both together | a = 1.25, so the others model 80 x 1.25 x 50 = 5,000; k = (5,000 - 1,200) / 5,000 = 0.76 | **120** shops and **5,000** MWh; uploads unchanged |
| 4. Uploads above the total. Known 1,000, uploads 1,200 | T - uploads is negative | Refused. With known 1,300: k = 0.025, not applied (9.3) |
| 5. Two sectors, two fuels. 300 rowhouses (30 with electricity uploads) and 40 shops (3 with uploads). Known: 330 rowhouses; electricity 6,500 for the community and 2,400 for homes; gas 1,500 for shops | a(rowhouse) = (330 - 30) / (300 - 30) = 1.111; shops' electricity = 6,500 - 2,400 = 4,100; k = 0.826 (homes, electricity), 0.929 (shops, electricity), 1.062 (shops, gas) | Electricity 2,400 + 4,100 = **6,500**; shops' gas **1,500**; **330** rowhouses; homes' gas takes the count factor only; every upload unchanged |
| 6. Order. Example 5 with the buildings shuffled 50 times and the three totals given in each of their 6 orders | 300 runs | Every building's figures identical to 9 digits |
| 7. Totals that disagree. Example 5 plus "shops' electricity 5,000" | 2,400 + 5,000 = 7,400, not 6,500 | Refused |
| 8. An upload for one fuel only. 100 shops, 20 with gas uploads, 120 known, electricity 5,000 | The 20 count as themselves (a = 1) though their electricity is modelled; a = 1.25 for the rest; k = 5,000 / 6,000 = 0.833, applied to all 100 shops' electricity | **120** shops, **5,000** MWh, gas uploads unchanged |
| 9. A sector that is all uploads. Homes modelled 1,000; all 20 shops uploaded (1,200); community 2,200 | Shops: nothing to scale, 1,200 = 1,200, accepted. Homes: 2,200 - 1,200 = 1,000, k = 1.00 | **2,200**. With community 2,300 the shops would need 1,300: refused |
| 10. Nothing to scale. Gas total 500 for homes none of which is modelled with gas | The amount to scale is zero | Refused, with the reason. No division by zero |
| 11. One sector absent. Community 1,300 and homes 1,000, no shops in the community | The difference of 300 belongs to no building | Refused |
| 12. A count equal to the uploads. 40 shops, 20 uploaded, 20 known | a = 0, outside the limits | Not applied. If the user insists, a later electricity total for shops meets "nothing to scale" |
| 13. The range test comes after counts. 100 shops model 5,200; 120 known gives 6,200; total given 6,200 | a = 1.25, k = 1.00 | Applied, "inside the model's range". Tested before counts it would have drawn a warning |
| 14. The state-sales switch with uploads. 100 homes at 10 MWh, 30 of them uploaded at 12, ratio 0.88 | 30 x 12 + 0.88 x 70 x 10 | **976**; the total keeps its range |
| 15. The switch on, and the user's own total for homes of 900 | k = (900 - 360) / 700 = 0.771 | **900**; the ratio is set aside, not multiplied in |
| 16. Occupied homes or all homes. 100 homes, 10% empty, an empty home at 30%: each modelled at 8.0 x 0.93 = 7.44; true total 744 | "90" entered as the count of homes: a = 0.9. Entered as households: N = 90 / 0.9 = 100, a = 1 | **669.6**, 10% too low, against **744** |
| 17. One factor outside the limits. Example 5 with the community's electricity given as 20,000 | Electricity factor 2.91 | Electricity not applied; the count of 330 rowhouses and shops' gas 1,500 still are |
| 18. Two factors inside the limits whose product is not. 100 shops, 190 known, electricity 3.61 times the model | a = 1.9, k = 1.9 | Applied, with the warning "together these multiply each shop's energy by 3.61" (decision 20f) |
| 19. Totals that agree within 0.5%. Homes 1,000, shops 1,005, community 2,000 | Closes on the sector totals | **2,005**, shown beside the 2,000 entered |
| 20. A total of zero | | Refused |

### 9.3 Limits, and what is said (decision 10)

| The known total is | What happens | What the result says |
|---|---|---|
| Inside the model's own 5th to 95th range (of the same set of buildings, after the count factor, uploads included) | Applied | "Calibrated to your total: factor 0.96. Your total is within the model's range" |
| Outside that range, factor between 0.5 and 2.0 | Applied, with a warning | "Calibrated: factor 0.82. Your total is outside the model's range. Either the model is off for this place, or the total does not cover the same buildings" |
| Factor below 0.5 or above 2.0 | **Not applied.** The uncalibrated figures stand | "Your total is 3.8 times the modelled figure. A factor this large usually means the two do not cover the same things." Then the usual causes: a different boundary, buildings missing from the file, kinds of building the model does not have, loads that are not buildings (street lighting), a unit slip (kWh and MWh). The user may apply it anyway; every result then carries "calibrated by a factor of 3.8 at the user's instruction" |

The same limits apply to count factors. Each factor is tested by itself; one that fails is left out and the others
are still applied (9.2, step 5).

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
- **The vacancy rule of 8.3 removes none of it** (corrected after the first review; the first draft said it "already removes
  part of it"). The ratio was measured on totals that already contain the empty homes, and the rule reproduces
  those totals. So the 1.12 to 1.22 stands in full in stage 2, nothing is applied twice, and there is nothing left
  for S2-8b to measure on this point. The "empty homes about 3%" above is stage 1's explanation of part of the gap; it
  is not a reduction.
- For **commercial** buildings the gap to sales is mostly coverage: ComStock has no models for a quarter of
  commercial floor area, and utilities count things that are not buildings. An exact model would reach about 68% of
  sales. Scaling modelled buildings up to the sector's sales would load the missing buildings' energy onto the ones
  present. The design never offers that; if a user enters a total and calls it a sector total, the warning says this.

Proposed for homes: the screen shows the state's ratio as a caution in any case, and offers "scale homes'
electricity to state utility sales" as a switch that is off until the user turns it on. Turned on, every home that
is not uploaded for electricity is multiplied by the state's ratio (0.88 in DC, 0.82 in Maryland, 0.89 in
Pennsylvania, Virginia and Ohio); homes with uploaded electricity are left alone, so the community's total is
uploads + ratio x the rest (9.2, step 4; example 14). It is reported like any calibration. Because the gap stands in full, the caution matters more than
the first draft implied: an uncalibrated total of homes' electricity should be read as probably 12 to 22% high.
If the user also gives a total of their own, that total wins (9.2, decision 20b).

### 9.5 Uncertainty after calibration

- A total calibrated to a known total has no range: "set to your total". The uncalibrated total keeps its range.
- **A total scaled by the state-sales switch keeps its range,** multiplied through: the ratio is a correction of
  level, not a known value for this community. The ratio's own uncertainty (stage 1 gives DC's as 1.09 to 1.18
  against sales) is stated beside it and is not folded into the range.
- Everything below the total keeps a range: the factor is worked out again inside each of the 200 repeats, so the
  split by building, by use and by hour varies while the total stays put.
- **The calibrated peak** (decision 20e) is worked out inside each repeat, on that repeat's calibrated hours (the
  uploads' own hours plus that repeat's factor times the modelled hours), and the middle of the 200 is shown. It is
  not the uncalibrated peak times k: uploads are not scaled. The second reviewer measured the short cut on 100 DC
  homes calibrated to a total 15% below the model: with no uploads it gives the same peak (ratio 1.00); with 20
  homes uploaded it is 4% low (0.96); with 50 uploaded, 15% low (0.85).
- Calibration corrects the level. It does not correct the split between buildings, the split between hours, or
  the timing of the peak, and results say so.

## 10. Hourly profiles

### 10.1 A building's profile and its range

- **An example, scaled to the figure shown (decision 19; corrected after the first review).** The building's annual figure is
  the expected value over its candidates (7.3). Its hourly profile is the drawn model's stored profile (8,760 hours
  of 2018, by fuel and by heating, cooling, water heating and other uses), sized (floor area over the model's floor
  area for commercial buildings; number of homes times the vacancy factor for homes), and then **multiplied, fuel by
  fuel, so that its hours add up to the annual figure shown.** Then times the calibration factor, if any. The first
  draft left out the last scaling, so the hours on a building's screen did not add up to the annual figure beside
  them.
- **What the scaling does to the profile's end uses.** The split between heating, cooling and the rest inside the
  hourly view is the example model's. The annual breakdown by end use shown on the same screen is taken from the same
  scaled profile, so the screen is consistent with itself, and is marked "from the example model". A community's
  breakdown by end use is the expected value and is therefore not exactly the sum of its buildings' screens.
- **Gas and other fuels: a rule for every case (decision 19; corrected after the second review).** The second draft
  showed "no hourly example" where the drawn model had none of a fuel that the annual figure showed. That broke its
  own promise that the hours add up to the figure shown, and it is common: of buildings that show a gas figure, the
  example model has no gas for 32 to 33% of homes and 17 to 23% of commercial buildings (Washington). The scaling
  can also be extreme: on a parcel record the factor for a home's gas runs from 0.3 to 5 (5th to 95th percentile),
  against 0.55 to 2.3 for electricity. The rule, fuel by fuel:

  | The annual figure shown for the fuel | The drawn model | Hourly values shown |
  |---|---|---|
  | Above zero | Has the fuel, and the scaling factor is between 0.5 and 2 | The drawn model's hours, scaled: as for electricity |
  | Above zero | Has none of it, or the factor is outside 0.5 to 2 | The chance-weighted average of the hourly profiles of the candidates that have the fuel, scaled to the figure shown, marked "average of similar buildings, not one example" |
  | Above zero | No candidate has stored hours for the fuel (possible for the minor fuels) | The average shape of the pool's models of the building's use, scaled, marked. Failing that too: the annual figure only, with "no hourly shape for this fuel". This is the one exception, it is counted in every result, and the hourly total says how much annual energy it lacks |
  | Zero (no candidate has the fuel, or uploaded data say zero) | Any | Zero in every hour. A drawn model's own gas is not shown |

  This is option (g1), the second reviewer's remedy. How often the second row applies: for 47 to 57% of homes and
  35 to 50% of commercial buildings that show a gas figure. So for gas the hourly view is an average about half the
  time, and the screen says which it is. Measured, the highest gas hour against the true one, gas-using buildings
  on a parcel record: homes typically 42% off for a scaled example where one exists (none for 31% of homes), 52% for
  the average, 48% under (g1); commercial buildings 73%, 64% and 66%. No rule is good: an average is too smooth (39
  to 45% low for homes) and an example scatters. (g2), always the average, is simpler and about as accurate. For
  electricity the factor is outside 0.5 to 2 for 12% of homes on a parcel record; the electricity rule is left as it
  is, and the screen gives the factor.
- **In a total** nothing of this arises: inside a repeat each building has its drawn model's hours and its drawn
  model's annual energy, fuel by fuel, and the total's hourly profile is the expected value (10.2).
- **The peak shown for one building** is the middle of its candidates' peaks, sized the same way; it is not read off
  the example. In the Washington trial it was typically 33 to 40% off for homes and, by weight, 23 to 27% for
  commercial buildings (19 to 26% at equal chance), with no lean either way. The example's own highest hour is
  typically 42 to 49% off for homes and 24 to 31% for commercial buildings.
- **The chart's highest hour is not the peak shown.** The example's highest hour, after scaling, is typically 1.0
  times the peak shown but anywhere from 0.5 to 2.8 times for a home and 0.7 to 1.8 times for a commercial building.
  The screen draws the peak shown as a line across the chart and says: "the peak is a typical value for buildings
  like this; the chart is one example".
- **Why not the average of the candidates' profiles** (option b of decision 19). It adds up without any scaling, but
  it is far too smooth for one home: its highest hour was 48 to 54% below the true peak. For commercial buildings
  it was 4 to 17% below.
- **Its annual range** is the one rule of 7.3: the 2.5th to 97.5th percentile of its candidates' energy, each counted
  by its chance and sized the same way (decision 3, option e). It held the true value 91 to 95% of the time for
  homes and 79 to 94% for commercial buildings by weight (5.6).
- **Replaced by an hourly or 15-minute upload** (section 3, rule 5), or **scaled by a coarse one** (rule 6): for
  monthly bills each billing period's modelled hours are multiplied so they add up to the bill (a period that spans
  two months is split by days); one annual total multiplies the whole year. The modelled profile is kept beside it.
- **A single building's profile is an example, not a forecast.** In the trial (10.3) the example's peak was typically
  24 to 49% off and its peak hour 2 to 4 hours off. The screen says "a building like this one", and gives no range on
  single hours.
- **An apartment building** follows the same rules with whatever decision 17 settles: under (a) the example is one
  unit model times the number of homes, scaled; under (c) and (d) it is a mix of up to 20 drawn unit models, scaled
  (8.1).

### 10.2 Adding up a selection

Hour by hour, on the stored clock, for each fuel and use: the sum of the buildings' profiles (below the switch, per
repeat) or the weighted sum of model profiles, with each repeat's weights (above it: 7.4, step 5). The profile shown for a total is the average over the
candidates (7.3), which adds up to the annual total shown; it is not the sum of the single buildings' example
profiles, and the screen does not present it as such. Uploaded buildings enter with their own hours. Electricity is
shown before solar, as stored; solar that a model happens to have is reported separately and not netted off.

### 10.3 Peaks: what the trial shows (Washington, 20 candidates, electricity)

Run again after the second review (`r2_2.py`): buildings and groups picked by weight, under the stated distance
rule. The second draft's table mixed two scripts, and its columns for 100 commercial buildings were picked with
equal chance.

| | One building: the peak shown (middle of the candidates' peaks) typically off by | One building: the example's highest hour off by | 100 buildings: peak (middle of the repeats) typically off by | 9 in 10 within | Lean | The peak's range held the true peak (5th to 95th / 2.5th to 97.5th) |
|---|---|---|---|---|---|---|
| Homes, all details | 33% | 42% | 6% | 16% | -3% | 80% / 84% |
| Homes, parcel record | 40% | 49% | 9% | 21% | -1% | 84% / 91% |
| Commercial, all details | 23% (18 to 28) | 24% | 3% | 8% | 0% | 92% / 95% |
| Commercial, parcel record | 27% (24 to 31) | 31% | 4% | 10% | 0% | 88% / 92% |

The hour of day of one building's peak was 2 to 4 hours off in the first draft's run (`peak.py`); it was not run
again, and no peak hour is stated for a single building (12.3).

For a hundred buildings the peak from draws shows little lean (between -3% and +0.4%). A blend of candidates instead
of draws put the peak of 10 homes 23 to 25% too low, and of 10 commercial buildings 4% too low. This is the evidence
for decision 6. The first reviewer's own measurement agrees: the blend is 46% too low for one home, 25% for 10 and 5%
for 100; the middle of repeated draws is within 3% for 10 and for 100; for 10 commercial buildings the blend is 2 to
4% low.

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
| One building, annual | Label (close, fair, loose; for commercial buildings two labels under decision 18); the range from its candidates, 2.5th to 97.5th percentile ("about 9 in 10" for a home, "between 8 and 9 in 10" for a commercial building: decision 3, option e); for a fair or loose label, "typical for a building of this type and size"; origin of every detail; whether the pool was widened; for a home, the allowance for an empty home (8.3) |
| One building, hourly | "An example of a building like this, scaled to the annual figure", or for gas "average of similar buildings" (10.1). No range on single hours, no claim about the peak hour |
| A total, annual | Range from 200 repeats, 5th to 95th percentile ("about 8 in 10"); shares of buildings and of energy by label; counts of edited, uploaded, widened and not-modelled buildings, and of footprints with no use; factor if calibrated |
| A total, hourly and its peak | Range on the peak from the repeats; the cautions of 10.4 |
| Any breakdown | As stage 1: the number of distinct models behind it, "no range: fewer than 30 models" where that holds |

### 12.2 What the range covers, and what it does not

**Covered:** that NREL simulated these models and not others (stage 1's method), and that a building could have been
given another of its candidates. Both are in each repeat, so they are joined, not added afterwards.

**Not covered, and said beside every range:** how far the models are from real buildings; the bias against utility
sales; what ComStock leaves out; the early commercial peak and borrowed weather; common areas of apartment buildings;
errors in the user's own file. The trial also found the ranges somewhat narrow even for what they do cover: a total's
5th-to-95th range held the truth about 8 times in 10, not 9, and a commercial building's range 79 to 94% of the time
(5.6, 7.4). Beside every range the result also says that it is a floor: real buildings will fall outside it more
often than the models did, perhaps 4 to 8 times in 10 inside it and not 8 or 9 (5.7).

### 12.3 Where words replace a number

| Situation | What is shown |
|---|---|
| A building with no use | "Use unknown: no figure for this building" (decision 13). In a total: counted, with its area, and estimated as a group from its census tract (4.4) |
| A fuel with no hourly shape among the candidates or the pool | The annual figure, "no hourly shape for this fuel" (10.1) |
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

**Changed after the first review:** S2-7 is split in two; S2-15 is split so that a first check against real
buildings runs after wave 2; S2-12 is rated critical; the architecture test's rows are added in wave 1; one module
owns the applying of calibration factors; S2-9 comes before community calibration; two acceptance checks that
contradicted the design are corrected (S2-5, S2-9).

**Changed after the second review,** which found that "every dependency is listed" was not true:

- **S2-15a covers commercial buildings only.** Apartment buildings need the homes rules of section 8 (the unit model,
  the floor area of a home, vacancy) and decisions 9, 17 and 22, all later. Their first check is in S2-15b.
- **Calibration is split.** S2-8a is the arithmetic of 9.2 as a module with no knowledge of communities, built in
  wave 3. Everything that scales a figure by a count or energy factor goes through it from the start: the census
  count in S2-7b, and no result code written before community calibration multiplies by a factor of its own. S2-8b,
  in wave 7, is calibration of a community.
- **The peak half of 7.5 moves to S2-9,** which builds peaks. S2-7b measures the annual half.
- **S2-13a is narrowed** to routes whose code exists after S2-7a; describing a community, hourly profiles, edits,
  uploads and calibration are in S2-13b.
- **S2-12 needs decision 14** (census tract boundaries are public files to download) and S2-2. **S2-10 needs S2-3.**
- **Decision 9 is needed before wave 1** (S2-2 holds it as a setting).
- **Section 4.4 has an owner:** S2-7b (the tract share for footprints with no use), with S2-7a counting them.

| # | Story | Scope | Write scope | Needs | Rating | Acceptance on real data |
|---|---|---|---|---|---|---|
| S2-1 | Footprint reading | Bring over the shapefile reader and its tests from the other branch unchanged; add pyproj and pyshp; a footprint's area in ft2 | `src/microgrid/geo/`, its tests, `pyproject.toml`, `uv.lock` | none | Standard | The DC footprint file and the shapefile test layers read; a layer in a state-plane coordinate system lands inside DC's boundary box; a layer with no `.prj` is refused |
| S2-2 | Ontology version 2, the building record, and the layering rows | The five new concepts; shipped profiles re-issued for version 2; `Value`, `BuildingTable`, origins and notes; `derive` (floor area from footprint, vintage from year, a home's floor area; assumptions A1 and decision 9 as settings). **The rows of `tests/test_architecture.py` for all four new packages** (13.1), written now, so that `buildings`, `matching` and `metered` are checked from their first commit; a rule for a package that does not exist yet passes | `src/microgrid/ontology/`, `src/microgrid/mapping/profiles/`, `src/microgrid/buildings/{record,derive}.py`, `tests/test_architecture.py`, tests | none | Critical | All five states' stock tables rebuild under version 2 with totals unchanged to the last digit; every derived value carries origin "estimated" and a note; the architecture test is shown to fail on a forbidden import placed in each new package in turn |
| S2-5 | Matching | `matching` whole: distances with the fixed five-state spreads, score, blanks, pools and tiers, candidates with ties, seeded draws, labels (three for homes; two or three for commercial as decision 18 settles); `weights.yaml` holding weights, blank costs, spreads, thresholds, the number of candidates, the 30-model limit and the switch for the census prior; `scripts/derive_match_settings.py`, which reproduces the weights and the trial tables of section 5 from the stock tables | `src/microgrid/matching/`, the script, tests | none (works on tables) | Critical | The script reproduces section 5's weights within 0.01; the error tables of 5.6 within 2 points for DC and Philadelphia, for electricity and for gas, for the expected value and for the drawn model, with groups picked by weight; the share of fully described buildings labelled close within 3 points (homes: DC 66%, Philadelphia 82%, Richmond 40%, Alexandria 23%, Cuyahoga County 85%, Maryland 85%); and prints the same tables for all six places. One building's draw is unchanged when other buildings are added; the same seed gives the same result twice; a building's score is unchanged when its pool is widened |
| S2-3 | Input adapters and merging | `from_footprints`, `from_table` for list, SEED and parcel; `merge` with the order of preference, "also reported", joins by id and by position, many-to-one rows; import and merge reports | `src/microgrid/buildings/{adapters,merge}.py`, `src/microgrid/mapping/profiles/seed_export.yaml`, tests | S2-1, S2-2 | Critical | DC footprints become records with every origin set; with decision 14, DC and Philadelphia parcel files join to footprints with every unjoined row listed and none dropped |
| S2-11 | Metered data reader | `metered` whole: interval CSV, Green Button, bills, annual; units, clock, gaps, year; the reader's report | `src/microgrid/metered/`, tests | S2-2 (the architecture rows) | Critical | A stored DC model profile, written out as 15-minute local time with summer time and end stamps, comes back hour for hour; the same with gaps punched in follows decision 12 and counts every filled hour; a real Green Button file from a test place's utility reads (`[verify]`, needs a sample from the owner) |
| S2-12 | Census tracts | `housing_units` for tracts; tract lookup from a position, from tract boundary files; vacancy rate by tract; the census prior tables; the number of buildings from the census's size bands (assumption A4); missing checks from `geo/acs.py` compared and added | `src/microgrid/reference/`, tests | S2-2, S2-5 (its trial is the test bed for the prior), **decision 14** (tract boundaries and census tables are public files to download; without it the owner supplies them) | **Critical** (it sets numbers: home counts, vacancy by tract, the prior) | Tract counts add up to the county's for all five places; tract vacancy rates, weighted by homes, give the place's rate within one point; the prior, tried in the leave-one-out trial with heating fuel hidden, is reported as better, equal or worse than no prior for DC and Philadelphia, for electricity, for gas and for the share of buildings given gas wrongly. The prior stays switched off unless decision 21 says otherwise |
| S2-15a | **First check against real buildings** (a validation run, not a build) | **Commercial buildings only.** Annual electricity and gas. One benchmarking file (DC), loaded through S2-3 and matched by S2-5 alone: the expected value over the candidates and their range, which need nothing from `place`. Matching beside the type average on the same buildings; the tables of section 15; compared with the pass marks of decision 24. Apartment buildings in the file are counted and set aside for S2-15b | `scripts/stage2_first_outside_check.py`, `docs/validation/s2-15a-first-outside-check.md` | S2-3, S2-5, decision 14, decision 24 | Critical | The report states each pass mark as met or missed, with its sampling error, and the owner is told before wave 4 starts, while weights, labels and wording are still cheap to change |
| S2-8a | **Calibration arithmetic** | 9.2 as one module of pure arithmetic: count factors, which totals apply, energy factors, the state-sales ratio, limits, every refusal, the report of what was and was not applied. It takes tables of buildings with their figures and knows nothing of communities, repeats or hours. **The one owner of applying factors:** the only code in stage 2 that multiplies a figure by a count or energy factor | `src/microgrid/place/calibrate.py`, tests | S2-2 | Critical | Examples 1 to 20 of 9.2 reproduced to the digit; each refusal gives its message and changes nothing; the shuffle test of example 6; uploads untouched by any factor; a test fails if any other module of `place` multiplies by a count or energy factor |
| S2-4 | Column proposals | `propose_mapping`, `confirm_mapping`, the two lists; reuse of confirmed profiles | `src/microgrid/buildings/{propose,column_names.yaml,value_names.yaml}`, tests | S2-3 | Standard | On the DC footprint attributes, and with decision 14 on two cities' parcel files: share of columns proposed correctly is reported; nothing unconfirmed reaches a record |
| S2-10 | Override store | `OverrideLog`, validation, replay, undo, match keys and stored matches | `src/microgrid/buildings/overrides.py`, tests | S2-2, S2-3 (it replays over loaded records), S2-5 | Critical | On 1,000 DC buildings: edit, undo, undo-all return records and matches byte for byte; the loaded file's checksum never changes; an edit to one building changes no other building's match |
| S2-7a | A community, building by building | `place`: `Community` (open, sources, selection, a building's view, edit), each building matched by itself, repeats, the expected value and the ranges of 7.2 and 7.3, the homes rules of section 8 (the vacancy factor with one share per place and fuel; decision 17 as settled; the single-house note of 8.3), counts by label, the annual result. Footprints with no use: "use unknown", counted with their area in every result, left out of the total with a sentence saying so (4.4). It multiplies by no count or energy factor | `src/microgrid/place/{community,individual,homes,result}.py`, tests | S2-3, S2-4 (sources are added through confirmed column mappings), S2-5, S2-10 (`edit` writes the log and reuses stored matches), S2-12 | Critical | A box of about 50 and 500 DC footprints; the annual figure does not move with the seed; one building's result is unchanged when others are added; lived-in models times the vacancy factor give stage 1's totals for each of the six places and each fuel within 0.1% (the table of 8.3); a community of one building shows that building's own range (7.3); one building opened or edited inside the target of 13.6 |
| S2-7b | A community, by group | `place`: the group method of 7.4 with counts by chance (decision 25); described communities and census-tract communities, as notional buildings (decision 26); the census count of homes, applied through S2-8a's module; **the tract share for footprints with no use (4.4)**; the switch; the annual half of the measurements of 7.5; performance | `src/microgrid/place/grouped.py`, `src/microgrid/place/describe.py`, tests | S2-7a, S2-8a, S2-12 | Critical | A box of about 5,000 DC footprints, and all of DC's; the whole of each place by group reproduces stage 1's annual totals, fuel by fuel, when every detail is blank (within 0.5%); the split-half test of 7.4 reproduced for DC and Philadelphia at 100 and 300 buildings (the range holds the truth within 10 points of the table); every breakdown adds up to its total inside every repeat; annual energy and the width of its range at 500, 1,000, 2,000 and 5,000 for the two communities named in 7.5; the tract share of 4.4 tested by hiding the use of DC footprints that have one, the result reported beside their building-by-building total; 200,000 buildings inside the targets of 13.6, or the shortfall reported |
| S2-9 | Hourly results | Section 10: a building's profile for electricity and for gas (decision 19), `attach_upload`, sums, peaks from repeats below and above the switch, **the peak half of the measurements of 7.5**, coarse uploads scaling the shape, cautions as records with their figures, the export test. **It applies no calibration factor** (S2-8a's module does, when S2-8b calls it) | `src/microgrid/place/{hourly,cautions}.py`, tests | S2-7b, S2-11 | Critical | Commercial: all of DC by group equals `load_weighted_total` on stage 1's weights hour for hour when details are blank. Homes (corrected): it equals `load_weighted_total` on the lived-in models' weights times the vacancy factor hour for hour; its annual total equals stage 1's total of all homes within 0.1%; and against stage 1's hourly total of all homes, empty ones included, every hour is within 5% and the average difference within 2% (measured: -3.5% to +2.4%, average 1.3%). The hours of every building and every total add up to the annual figure shown, for every fuel, and every building without hours for a fuel it shows is counted (10.1). The peak, its hour and the width of its range at 500, 1,000, 2,000 and 5,000 buildings by both methods (7.5). The borrowed-weather share for each place equals the published table (DC 46%, Richmond 9%); every export carries every caution; Maryland says "no hourly profiles stored" |
| S2-8b | Calibration of a community | The rest of section 9: held values on a community, `Community.calibrate`, the factor worked out again in each repeat (with the zero rule of 9.2), the calibrated peak, the state-sales switch, hourly values, reports. Every multiplication goes through S2-8a's module | `src/microgrid/place/calibration.py`, tests | S2-7b, S2-8a, S2-9 | Critical | The examples of 9.3 reproduced for all five states; the shuffle test of example 6 on 1,000 DC buildings; the hours of a calibrated total add up to the known total; a factor of 3.8 refused; the second reviewer's measurement of the calibrated peak reproduced (short cut 1.00, 0.96 and 0.85 of the per-repeat peak with 0, 20 and 50 of 100 homes uploaded, within 0.03); the switch with uploads gives uploads + ratio x the rest; with the vacancy rule in place the ratio of homes' electricity to state sales is stage 1's, state by state (the check of H1) |
| S2-13a | API: communities, sources, selection, buildings, annual results | Only the routes of 13.5 whose code exists after S2-7a: create and open a community, add a source with its confirmed column mapping, select, read one building, read annual results. Not in it: describing a community, hourly profiles and peaks, edits, uploads, calibration | `api/`, `api/openapi.json`, generated web types | S2-4, S2-7a | Critical (security review) | End to end on a box of 500 DC footprints through the running API; no value of a user's file in any log line |
| S2-13b | API: description, hourly, edits, undo, uploads, calibration | The rest of 13.5: describing a community, hourly profiles and peaks, edits and undo, uploads, calibration | `api/`, `api/openapi.json`, generated web types | S2-7b, S2-8b, S2-9, S2-10, S2-11, S2-13a | Critical (security review) | End to end on the whole DC footprint file; a hostile upload set (wrong type, oversize, path tricks, a zip bomb) is refused; deleting a community removes its uploads |
| S2-14a | Web: map and selection | MapLibre map, loading in a background thread, click and box selection, column confirmation, a building's annual figure | `web/src/features/map/`, `web/src/features/sources/` | S2-13a | Standard | 352,355 DC footprints load inside the target; a box returns the same buildings as the server |
| S2-14b | Web: the building | Selector wheel, details with origins, edit, profile view, upload, undo | `web/src/features/building/` | S2-13b | Standard | The eight points of section 3 walked through on one DC building, each with a browser test; the hours on the profile view add up to the annual figure beside them |
| S2-14c | Web: community results | Calibration panel, totals with ranges and labels, cautions, downloads | `web/src/features/community/` | S2-13b | Standard | Every figure on screen equals the API's; every caution of 10.4 is visible |
| S2-15b | Check against outside truth, in full | Section 15, with apartment buildings checked for the first time | `scripts/stage2_outside_checks.py`, `docs/validation/s2-15-outside-checks.md` | S2-7a (the homes rules), S2-8b, S2-9, S2-15a, decision 14, decision 24 | Critical | Section 15, with each pass mark of decision 24 stated as met or missed |
| S2-16 | Report and documents | A community report from `reports`; reference pages for the building record, matching, calibration, metered data; a runbook | `src/microgrid/reports/`, `docs/reference/`, `docs/runbooks/` | S2-8b, S2-9 | Standard | The same command gives a report for each test place with only the place changed |

**Waves** (at most three builders at once; never two `api/` stories together; never two builders in `place/`):

| Wave | Stories | Why together |
|---|---|---|
| 1 | S2-1, S2-2, S2-5 | No dependencies; separate folders. S2-2 adds the layering rows for every new package |
| 2 | S2-3, S2-11, S2-12 | All need only wave 1; separate folders |
| 3 | S2-10, S2-4, S2-8a (and S2-15a) | Three builders in separate folders; S2-8a is the only one in `place/`. S2-15a is a validation run on what waves 1 and 2 built, not a build; its result reaches the owner before `place` is built on the matching |
| 4 | S2-7a | Alone in `place/` |
| 5 | S2-7b, S2-13a | S2-13a needs only S2-7a and S2-4; one `api/` story |
| 6 | S2-9, S2-14a | S2-9 alone in `place/`; the map needs only S2-13a |
| 7 | S2-8b | Alone in `place/` |
| 8 | S2-13b, S2-15b, S2-16 | One `api/` story; separate folders otherwise |
| 9 | S2-14b, S2-14c | Separate folders of `web/` |

Nine waves, as in the second draft. The apartment part of S2-15b's annual check needs only S2-7a and may be run by
the lead after wave 4 if apartment buildings matter early. The lead may run S2-16's reference pages earlier where a
wave has room.

**When each decision is needed.**

| Before wave | Decisions | Because |
|---|---|---|
| **1** | **1, 2, 3, 4, 5, 18, 21, 23; 9 and assumption A1** | The first eight are S2-5's settings. Decision 9 and A1 are settings in S2-2's `derive`. All ten are settings in a file: a later change of mind costs a rerun, not a rebuild |
| 2 | 12, 14 | S2-11; S2-12's tract boundaries and S2-15a's files |
| 3 | 24, 10, 20 | The pass marks S2-15a reports against; the limits and the conflict rules that S2-8a builds |
| 4 | 6, 8, 13, 16, 17, 22, assumption A3 | S2-7a: the figure shown, the homes rules, footprints with no use, mixed use |
| 5 | 7, 25, 26, assumptions A2 and A4 | S2-7b: the switch, the group method, described communities, tract shares |
| 6 | 15, 19 | The map of S2-14a; S2-9's profiles |
| 7 | 11 | The state-sales switch in S2-8b |

Of the six decisions that are the owner's judgement (front page), only decision 9 is needed before wave 1, and it can
be accepted at 0.85 and changed later. Decisions 14 and 24 come before waves 2 and 3, 13 and 17 before wave 4, and 11
before wave 7.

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

S2-15a runs steps 1 to 3 after wave 2 on one file, for annual energy and for commercial buildings only, before
anything is built on the matching. S2-15b runs all of it at the end, apartment buildings included, with calibration
and hourly results in place.

1. Load each benchmarking file as a building list through the SEED-style path, with its energy columns set aside.
2. Match every building three times: from the details in the file; with only use and floor area; and with floor
   area hidden. Work out the type average for each building as well (5.6: the average energy per square foot of the
   place's models of its use, times its floor area).
3. Compare the matched annual electricity and gas, and the type average, with what was reported: per building, by
   property type, by label, and for random and for street-by-street groups of 10 and 100. Every figure is reported
   with its sampling error (the 5th to 95th percentile when the buildings are resampled).
4. Report the same tables as section 5.6, side by side with the trial's, and two things the trial cannot show: the
   overall bias by building type, and whether the ranges hold the reported value as often as they claim.
5. Report what share of benchmarked buildings fall in kinds the models do not have.

**Limits of this check, to be stated in its report:** benchmarked buildings are large, so small commercial buildings
and nearly all houses are not tested; the figures are reported by owners and contain errors; multifamily buildings
report whole-building energy including common areas, which the unit model lacks (8.4), so that gap will show up as a
bias and is partly expected; nothing here tests hourly shape. A check of hourly shape needs metered interval data from
a consenting building owner, which the owner would have to supply.

**Pass marks (decision 24; replaced after the second review).** The first draft gave this check no pass mark. The
second draft proposed three numbers of the architect's: one building within 60%, a hundred within 25%, labels 5
points apart. The second reviewer showed they do not test the matching. A method with no skill would meet them: in
the trial, one average for every building is typically 33 to 51% off for one building and 4 to 12% for a hundred
(5.6). And the label mark could not be tested for commercial buildings at all, because the benchmarking file gives
use and floor area for every building, so under decision 18(b) every one of them carries the same label.

**What the owner should expect.** The benchmarking file gives roughly what a parcel record gives. On a parcel record
the trial found matching level with the type average for annual electricity (5.6). So the likely outcome of the
first mark below is "equal", for electricity. Matching's gain should show for gas, and where the file gives heating.
If it shows nowhere, annual figures are described as type averages on every screen; the method still supplies the
hourly shape and the response to edits.

Option (a), recommended: the second reviewer's marks. They apply to buildings whose use and floor area are in the
file, uncalibrated, for electricity and separately for gas. Missing a mark does not stop the build; it triggers the
action named. Every mark is judged with its sampling error: "missed" means missed by more than that.

| What is measured | Pass | If missed |
|---|---|---|
| **Matching against the type average,** on the same buildings: typical error of one building, and of a hundred | Matching is at least as good; and better where the file gives the heating fuel or system | The annual figure is described as "typical for the type and size" everywhere, the labels above loose are withdrawn for that sector, and the owner decides whether matching is kept for annual energy or for the hourly shape only |
| One building, typical error | 40% or less (the middle of the first reviewer's expectation of 40 to 60%, for buildings whose use and floor area are known) | A single building's annual figure is shown as a range only; the owner decides whether the method needs changing |
| A group of 100: typical error | 15% or less picked at random; 20% or less street by street | "Groups are known much better" is withdrawn from screens and documents and replaced by the measured figure; the owner decides on the method |
| Total by building type against the reported total (types with 30 or more buildings) | Within 25% | A caution naming the type and the size of the gap. Beyond 50%: the type is treated as not modelled until the owner decides |
| How often a building's stated range holds the reported value | At least 70% where the wording is "about 8 in 10" or "between 8 and 9 in 10"; at least 80% where it is "about 9 in 10" | The wording becomes the measured share, and the owner is asked whether to widen the range. **Expect a miss:** the second reviewer's stress test puts these at 4 to 8 in 10 (5.7) |
| **Labels,** tested by hiding details, since the file's buildings all carry one label: the error with use and floor area against the error with floor area hidden; and, where the file gives heating, with it against without | With floor area hidden the typical error is at least twice as large (the trial: three to five times). With heating known, gas is at least 5 points better | "Loose" is redefined or withdrawn; the prompt to add the heating fuel is dropped for that sector |

Option (b): the second draft's marks (60%, 25%, 5 points). Easier to meet; they would show that NREL's models are
not wildly off for these buildings and say nothing about the matching. Option (c): no marks, report only.

The numbers 40%, 15%, 20% and 25% are the second reviewer's judgement, not measurements, and are the owner's to
change.

Whatever the outcome, the measured figures replace "not yet checked against metered buildings" on every screen.

**What S2-15 leaves untested even when it passes** (the first reviewer: necessary but not sufficient): houses and small
shops, because benchmarking covers large buildings only; peaks and the hourly shape; described and census-tract
communities; the vacancy rule; calibration; any place other than the one or two with a benchmarking file; and whether
the files' year matches 2018 weather.

## 16. Risks, and what this design does not do

### 16.1 Risks

| Risk | Consequence | What the design does about it |
|---|---|---|
| The trial flatters the method (models against models) | Real errors larger than section 5's. The first reviewer's judgement: a hundred uncalibrated homes 10 to 25% off, one building 40 to 60% | A first check after wave 2 (S2-15a) with pass marks agreed beforehand (decision 24); the full check S2-15b; every screen says "not yet checked against metered buildings" until then |
| Gas is matched much worse than electricity (5.6) | A gas-using building typically 20 to 55% off; a hundred commercial buildings 8 to 17% off; gas given to buildings that have none; for about half of buildings the gas hours are an average, not an example (10.1) | Gas errors are reported beside electricity everywhere; the screens ask for heating fuel first; gas peaks are marked untested |
| One apartment building's peak about twice too high under the approved rule (8.1) | Wrong sizing in stage 4 for small sites with one large residential building | Stated with its size on every such result; decision 17, where options (c) and (d) bring the typical figure to 1.0 to 1.1 times the true peak but reopen a decision the owner made on 2026-12-24 |
| Homes' electricity above utility sales | Totals 12 to 22% high unless calibrated. The vacancy rule does not reduce this (8.3; the first draft listed it here as a remedy, wrongly) | The caution on every result, and the offered correction (decision 11) |
| Commercial peak too early; borrowed weather | Battery and solar value in stage 4 biased | Cautions with the selection's own figures; no correction, as decided on 2026-12-27 |
| Census prior untested | Might not help, or might hurt, where the tract mix is unlike the pool | Switched off until S2-12 has measured it (decision 21) |
| The peak at the switch is not demonstrated (7.5) | A jump in the peak between 1,999 and 2,001 buildings | The two sides now use the same chance method (decision 25); S2-9 measures both at four sizes on two kinds of community before the switch is trusted |
| The range of one apartment building rests on an assumption about how alike its homes are (8.1) | Under option (c) the range held the true annual energy 23 to 46% of the time when the homes share systems. Under (a) and (d) it is safe and wide | Option (d) recommended; said beside the range; not measurable from the models |
| By-weight figures for commercial buildings rest on few heavy models (5.6) | Each single-building figure is uncertain by 5 to 10 points; comparisons between weights, labels and methods are weaker than they look | Brackets beside every such figure; S2-5 reproduces them within the brackets, not to the point |
| On a parcel record matching is no better than a type average for annual electricity (5.6) | The method's claim for annual energy is thin where little is known | Said on the screens; the first pass mark of decision 24 tests it on real buildings |
| The ranges will hold real buildings less often than stated (5.7) | "About 9 in 10" may be 4 to 8 in 10 | Pass mark; the wording becomes the measured share |
| Footprints with no use are estimated from their census tract's average (4.4) | Too much commercial energy where a file leaves houses blank; 46% of DC's footprints have no use | Shown as a separate part of every total; tested in S2-7b by hiding known uses |
| Three designs of this round are unreviewed: option (d) of decision 17 inside the repeats, counts by chance (decision 25), the rules of 9.2 | An error in them reaches the build | Each has a script and a measured test here; the build's two independent reviews of S2-7a, S2-7b and S2-8a are told to start from them |
| Small pools (Alexandria: 284 home models; Richmond: 369) | Fewer close matches; totals rest on few models | Labels show it; stage 1's "fewer than 30 models" and "carried by few models" marks apply to stage 2 breakdowns |
| Hourly profiles stored for five places only | A widened match, or any other place, needs downloads | Fetch on demand; plain message otherwise |
| The 0.85 share and 3.3 m per story have no evidence behind them | 0.85 wrong by 15%: apartment buildings' electricity off by 3 to 7%, all in one direction. 3.3 m wrong: a commercial building whose floor area is estimated from its height is off in proportion | Marked estimated, `[verify]`, editable; decision 9 and assumption A1. S2-15 tests them only for large buildings |
| The shipped column and value lists are thin at first | Poor proposals on a new city's file | The user still confirms everything; lists grow by code change |
| City-scale performance not measured | Targets of 13.6 may not be met. Counts by chance (decision 25) cost one draw per group in each repeat, more than a formula | S2-7b reports against each target. The first API story is built on S2-7a alone, so a shortfall at city scale surfaces in wave 5, beside it and not before it |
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

The scripts and their outputs are in the repository, in `docs/validation/s2-design-trials/`.

**The scripts of this round (`r2_*.py`) can be run again.** They read the data root directly (the setting
`MICROGRID_DATA_ROOT`, default `/home/user/microgrid-data`) through `microgrid.stock`, keep a cache of the stock
tables in the system's temporary folder (or the folder named by `S2_TRIAL_CACHE`), and hold the weights and blank
costs in `r2_core.py`. From the repository's root: `uv run python docs/validation/s2-design-trials/r2_1.py`. The
first run builds the cache (some minutes); `r2_1.py`, `r2_2.py` and `r2_4.py` then take 10 to 30 minutes each.
Each output is saved beside its script as `.out`.

| Script | What it produced |
|---|---|
| `r2_core.py` | Shared code: the stated distance rule, candidates, chances, picking by weight, resampling within NREL's groups |
| `r2_1.py` | One building at equal chance and by weight, electricity and gas, with brackets; how often the three ranges hold; their widths; the type average and one average for all (5.6) |
| `r2_2.py` | Labels by weight in six places; the number of candidates; the weights; all fuels; peaks (10.3); ranges of totals of 1 to 100 buildings (7.3) |
| `r2_3.py` | Apartment buildings under both tests and options (a), (a*), (c), (d) (8.1); the scaling of the example for gas and electricity (10.1) |
| `r2_4.py` | The split-half test of the three group methods, their parts, and described communities (7.4) |
| `r2_5.py` | The calibration arithmetic of 9.2 as one function, and examples 1 to 20 |

**The earlier scripts** are a record. They read the stock tables from, and wrote intermediate files to, a scratch
folder (`/tmp/claude-0/s/860392299053/scratchpad/s2-design/`) that does not survive the session, so they do not run
as they stand. S2-5 rewrites the trial as `scripts/derive_match_settings.py` with tests, and its acceptance check is
that it reproduces the tables here.

| Scripts | What they produced | Status |
|---|---|---|
| `weights.py`, `lmg.py` | The weights of 5.2 | Stand. The first reviewer's own calculation agrees to three decimals |
| `loo4.py` (first part) | The blank costs of 5.2, from the five states | Stand |
| `loo.py`, `loo3.py`, `loo4.py`, `loo5.py`, `peak.py` | The first draft's tables in 5.2 to 5.6 and 10.3 | **Superseded.** They divided distances by the place's own spread. `peak.py` still supplies the hour-of-day figure of 10.3 |
| `mfpeak.py` | The first table of 8.1 (against a random mix of homes) | Stands |
| `rev_core.py`, `rev1.py`, `rev2.py`, `rev6.py`, `rev7.py` | The second draft's tables of 5.2 to 5.6 | Stand for homes and for groups; **superseded for one commercial building** (equal chance) by `r2_1.py` and `r2_2.py` |
| `rev3.py` | The range of a small community by the second draft's formula (7.4) | Superseded by `r2_4.py` |
| `rev4.py` | One building's profile (10.1); apartment buildings (8.1); the hourly check of S2-9 | The apartment test is superseded by `r2_3.py`; the hourly check stands |
| `rev5.py` | The calibration examples; vacancy by place and fuel (8.3); uses with fewer than 30 models (5.3) | The calibration part is superseded by `r2_5.py`; the rest stands |

The reviewers' own scripts, written from the design's text, are in `docs/validation/s2-design-review-scripts/` and
`docs/validation/s2-design-review-2-scripts/`.

Details of the trial a builder needs: lived-in homes only (`tenure` not `vacant`); ComStock models counted once per
place with their rows' weights added; models with zero electricity or zero total energy left out; numeric details
compared on logarithms and divided by the pooled five-state spread; gas errors for one building over buildings that
use gas; five seeds (100 to 104) of numpy's default generator, averaged; groups of 100 drawn 600 times, without
repeats when picked with equal chance and with repeats when picked by weight; ranges of totals from 200 groups with
200 repeats. In the `r2` scripts: one building "by weight" is every model's error weighted by its sample weight;
brackets come from 300 resamplings of the models by weight; a model's chance of being drawn as a candidate is in
proportion to its weight.

### 16.4 Assumptions and things not verified

- The 0.85 share of an apartment building's floor area inside its homes, and 3.3 m per story: assumptions with no
  evidence (decision 9, assumption A1).
- SEED export column names; Green Button field handling; what the DC and Philadelphia benchmarking files hold; whether
  2018 is among their years: not checked.
- NREL's comparison of ComStock with DC meters is for an earlier release (as stage 1 recorded).
- The census prior, the continuity of peaks at the switch, and every "not measured" target in 13.6: untested.
- The weights were worked out with floor area, stories and homes cut into eight equal-sized bands each. The first reviewer
  tried four and twenty bands: the order of the details did not change; commercial floor area moved between 0.09
  and 0.14.
- Real-building accuracy: nothing in this document measures it.
- Neither reviewer reran the alternatives of decisions 4 and 5; the architect's reruns of them (5.3, 5.5) are
  unreviewed.
- **Not seen by any reviewer:** option (d) of decision 17 as carried into the repeats; counts by chance (decision
  25); the measurement of described communities (decision 26); the rewritten 9.2 with examples 8 to 20; the gas rule
  of 10.1 as measured; the new pass marks as worded; the tract share for footprints with no use (4.4), which is also
  unmeasured.
- Peaks: Washington only, electricity only; gas peaks measured for one building only (10.1). The hour of day of a
  building's peak comes from the superseded script.
- The split-half tests of 7.4 use 80 splits; each percentage is good to about 5 points.
- The second reviewer's test of apartment homes that share systems is one plausible case, not a measurement of real
  buildings.
- Maryland's rows in 5.6 use 3,000 of its home models, drawn at random.
- For decision 17, the comparisons are with a random mix of DC apartment homes, or with homes alike on paper. How
  alike the homes of one real building are is not known from the models.
- The pass marks of decision 24 are the second reviewer's judgement (option a) or the architect's (option b).
- What the reviewers could not judge and why: decision 9 (no evidence either way), the peak at the switch (not
  measured), decision 12 (nothing tested).
