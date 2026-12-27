# Stage 2 design: from a file or a description to a community

Status: **DRAFT for owner approval** (2026-12-27). Sections 2 and 3 record decisions the owner has already made and are
unchanged. Everything else is the architect's proposal. Nothing here is built. Choices that change a number a user
would see are not made in this document: they are listed first, as decisions for the owner.

Measured results quoted below come from trials on the real NREL tables for the five test places, run with throwaway
scripts (section 16). They compare models with models, not models with real buildings (section 5.7).

## Decisions for the owner

Decisions 1 to 13 and 17 change numbers a user would see. Decisions 14 to 16 are permissions and structure. "Rec." is
the architect's recommendation. The evidence is in the section named.

| # | Decision | Options | Rec. | What it changes |
|---|---|---|---|---|
| 1 | **How much each building detail counts in the match score** (5.2) | (a) Weights worked out from the data: how much each detail explains of energy use in the five states. (b) Every detail counts the same. (c) Weights set by hand | (a) | Which model each building gets. For commercial buildings (a) is clearly better than (b) (one building's error 27% against 32 to 34%). For homes the two are equal in the trial |
| 2 | **Where close, fair and loose begin** (5.6) | Homes: (A) close below 0.10, fair below 0.33, loose from 0.33. (B) the same, but fair ends at 0.20, so a parcel record without heating fuel is loose. Commercial: close below 0.03, fair below 0.06, loose from 0.06 or when use or floor area is unknown | A | The label on every building and the shares by label on every total. No energy figure. Under A: close means all details known and a near twin exists; fair means use and size are known; loose means use only, or less |
| 3 | **How many nearest models a building draws from** (5.4) | 1, 5 or 20 | 20 | With 5 a single building is slightly nearer (27% against 31% for DC homes) but its stated range is too narrow: it held the true value 62 to 76% of the time, where 90% was the aim. With 20: 80 to 83%. With 1 there is no range |
| 4 | **Whether a model is scaled to the real building's size** (5.5) | (a) Commercial: the model's energy per square foot times the real floor area. Homes: the unit model as it is, chosen for its size. (b) Scale both. (c) Scale neither | (a) | Every annual and hourly figure. Scaling homes by floor area made totals 3 to 5% too high in the trial; not scaling commercial made them 3 to 4% too low and raised the typical error of a group of 100 from 4 to 5% to 8 to 9% |
| 5 | **Where models may come from** (5.3) | (a) The place itself; wider (county, then ComStock's sampling region, then state) only when the place has fewer than 30 models of that building use, and marked. (b) Always the whole state. (c) The place only, never wider | (a) | Matching Philadelphia homes to the rest of Pennsylvania moved the electricity total by -5% with all details known and by +5 to +13% with details missing |
| 6 | **What figure is shown as the answer** (7.3, 10.3) | (a) Annual energy and the average hourly shape: the expected value over all candidates. Peak demand: the middle value of the peaks from 200 repeated draws. (b) One draw. (c) The expected value for everything | (a) | Peaks. A blend of candidates is too smooth: for 10 DC homes its peak was 23 to 25% below the true peak. One draw alone gives a different answer on every seed |
| 7 | **When to stop drawing a model per building and work by group** (7) | Switch at 500, 2,000 or 10,000 buildings per sector, or never | 2,000 | Above the switch, results no longer move with the seed. At 2,000 the chance element is about plus or minus 2 to 3%, below the sampling range NREL's own tables carry (DC homes: plus or minus 4%) |
| 8 | **Empty homes** (8.3) | (a) Match to lived-in models only, then lower each residential building's energy by the vacancy rate of its census tract (an empty home uses about 30% of a lived-in one). The user can set a building's rate. (b) Ignore vacancy. (c) Let whole buildings come out empty by chance | (a) | Residential totals fall about 7 to 9% against (b) in DC, Philadelphia and Cuyahoga County. Under (c) a 200-unit building could be drawn as wholly empty |
| 9 | **Floor area of one apartment, when only the building's is known** (8.2) | (a) Building floor area times 0.85, divided by the unit count, marked as estimated. The 0.85 is an assumption `[verify]`. (b) No allowance for corridors and stairs (1.00). (c) Ask the user every time | (a) | Which unit model an apartment building gets. Floor area is the detail that counts most for homes |
| 10 | **Calibration limits** (9.3) | A factor is applied when it lies between: (a) 0.5 and 2.0, with a warning whenever the known total lies outside the model's own range. (b) 0.8 and 1.25. (c) No limit | (a) | Whether a total such as "homes use 12 to 22% less than modelled" (factor 0.82 to 0.89) is applied quietly, applied with a warning, or refused |
| 11 | **Should the model offer the state's utility sales as a correction** (9.4) | (a) Offered for homes, off unless the user turns it on, labelled. Never for commercial buildings. (b) On by default. (c) Not offered: only a caution | (a) | Turned on, every home's electricity in DC falls 12% (factor 0.88), in Maryland 18% (0.82). The gap is only partly explained, and it is measured for a state, not a neighbourhood |
| 12 | **Metered data: gaps and other years** (11.3) | Gaps: (a) up to 2 hours filled from the neighbours, longer gaps from the modelled shape, more than 10% missing treated as monthly totals, more than half refused. (b) refuse any gap. Year: (a) moved by up to 3 days so weekdays line up with 2018. (b) by calendar date. (c) refuse other years | (a), (a) | The hours a metered building contributes to a total, and whether its weekends fall on the model's weekends |
| 13 | **Footprints with no use** (4.4) | (a) No figure for the single building ("use unknown"); the group's total comes from the census tract's mix, shared out by footprint area. (b) The model guesses each building's use from its size and the tract's counts, marked as a guess | (a) | Under (b) every footprint gets a number that rests on a guess. In the trial a commercial building matched without its use was 44 to 51% off |
| 14 | **Public city files in cloud sessions** (14, 15) | Allow downloading public footprints, parcel records, energy benchmarking files and census tract boundaries to the data root, never committed. Or the owner supplies them | Allow | Without them the acceptance checks for Philadelphia, Richmond, Alexandria and Cleveland use NREL data only, and the outside check (S2-15) cannot run |
| 15 | **A background map** (13.5) | (a) None by default: footprints on a plain background. (b) A public map service | (a) | A map service is told which area the user is looking at. It changes no number |
| 16 | **The old sampling engine** (13.1) | (a) Stage 2 does not use `community_load/synthetic`; it stays for the existing screens until stage 2 screens replace them. (b) Re-point it at the stock layer first | (a) | Under (a) a described community is worked out by the same method as a real one. The old engine's runs keep their own numbers |
| 17 | **Apartment buildings: the hourly shape** (8.1). This touches the approved "one unit model times the unit count" | (a) As approved: one model for all homes in every hour; the overstated peak is stated with its size. (b) Annual energy as approved, but the hourly shape from a mix of the building's candidate unit models | (b). The design builds (a) until the owner says otherwise | Measured in DC: under (a) the peak of one 50-home building is typically 2.6 times that of 50 different homes; for 20 such buildings together 1.2 times; for 100, 1.05 times |

Also for the owner to confirm, because they are stated limits and not choices: a single building is uncertain by 25 to
45% even with the best match (5.6); results are for 2018 weather only; and the trial behind decisions 1 to 7 has not
yet been checked against real buildings (S2-15 does that).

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
| Stories | `stories` | Optional | Source. Else estimated from height (height divided by 3.3 m, an assumption `[verify]`) |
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
records that share the building. The model does not split it itself.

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
  footprint area. This share is an estimate and is shown as one.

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
| `floor_area`, `stories`, `dwelling_units` | The difference of the logarithms, divided by the spread of that detail in the five states (from the 5th to the 95th percentile), and at most 1. So 1,000 against 2,000 ft2 counts the same as 10,000 against 20,000 |
| A detail the real building does not have | A fixed **cost of a blank**: the average distance between two buildings picked at random from the five states. So not knowing a detail costs as much as an average mismatch, as rule 3 of section 3 requires ("blanks make the match looser") |

Homes are compared on a home's own floor area (8.2). Homes are matched only with ResStock models and commercial
buildings only with ComStock models. Tenure is not a matching detail; empty homes are handled in 8.3.

**The score** of a building against a model is the sum of each distance times that detail's weight. Weights add up to
1, so the score runs from 0 (a twin) towards about 0.5 (homes) or 0.7 (commercial) when nothing is known.

### 5.2 The weights (decision 1)

**Proposal: let the data set them.** For each sector, ask how much of the difference in energy use between models each
detail explains, in the tables of all five states (62,109 lived-in homes; 13,524 commercial models). Energy use means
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

**Does it help?** In the leave-one-out trial (5.6), with all details known and 20 candidates:

| | One building, electricity, typical error | Total of 100, all fuels, typical error |
|---|---|---|
| DC commercial, weights from data / all equal | 27% / 32% | 5% / 7% |
| Philadelphia commercial | 27% / 34% | 6% / 17% |
| DC homes | 31% / 29% | 4% / 4% |
| Philadelphia homes | 31% / 31% | 3% / 3% |

The weights, the blank costs, the thresholds of 5.6 and the number of candidates live in one shipped file,
`src/microgrid/matching/weights.yaml`, with the evidence beside each figure, and a script reproduces them from the
tables (S2-5). They change only when the evidence does, like `coverage.yaml` in stage 1.

### 5.3 The pool (decision 5)

The pool is the set of models a building may be matched to.

1. **The place's own models first.** Homes: ResStock models of the community's county or named city. Commercial:
   ComStock models with rows in the community's tracts or county; a model's weight is the sum of its rows there.
2. **Wider only when needed.** If the place has fewer than 30 models of the building's use (the same limit stage 1
   uses before it prints a range), the pool grows to the county, then for ComStock to NREL's sampling region inside the
   state, then to the state. It never leaves the state (the owner's decision of 2026-12-24).
3. **A widened match is marked** on the building and counted in every total ("412 of 9,300 buildings were matched to
   models from outside the place").

**Evidence for staying local** (trial with 5 candidates). Philadelphia's 2,416 lived-in homes, matched to Pennsylvania
models from outside the city: a single home is matched as well as before, but the city's total drifts, because homes elsewhere in the state are
larger and heated differently.

| Philadelphia homes matched to | All details known: electricity total | Parcel record only | Use only |
|---|---|---|---|
| Philadelphia's own models | +0.2% | -0.7% | 0.0% |
| The rest of Pennsylvania | -5.4% | +5.1% | +12.8% |
| All of Pennsylvania together | -1.9% | +4.6% | +9.1% |

**Sample weights.** NREL gives every model a weight: how many real buildings it stands for. Among a building's
candidates, a model is drawn in proportion to its weight. So where the real building's details are blank, the draw
follows the place's own mix.

**The census mix as a prior.** Where a detail is blank and the census has a tract table for it (building type, year
built, heating fuel), each candidate's chance is multiplied by the tract's share of the candidate's value divided by
the pool's share of it. A parcel record with no heating fuel in a tract that the census says is 80% gas is then drawn
mostly from gas-heated models. This step is designed but **not yet tested**: the trial had no tract to hide (S2-12
tests it).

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
- The candidates also give the building its **range**: the 5th to 95th percentile of their energy (10.1).

**Why 20.** In the trial, for Washington and Philadelphia:

| Candidates | One building: typical electricity error, homes / commercial | Building's range held its true value (aim: 90%) | Range of a total of 100 held the true total (aim: 90%) |
|---|---|---|---|
| 1 | 26 to 29% / 23 to 24% | no range possible | not measured |
| 5 | 27 to 30% / 25 to 27% | 62 to 76% | 74 to 87% |
| 20 | 31% / 27% | 80 to 83% | 76 to 90% |
| 50 | 31% / 30% | 85 to 89% | 71 to 92% |

Fewer candidates are a little nearer for one building and give ranges that are too narrow. With 20 the ranges are
still somewhat narrow: about 8 in 10, not 9 in 10. That is what will be said beside them.

### 5.5 Size: what is scaled (decision 4)

- **Commercial building:** the matched model's energy per square foot times the real building's floor area, hour by
  hour. If the floor area is unknown the model is used as it is and the match is loose.
- **Home:** the matched unit model as it is. Floor area is the detail with the largest weight, so the model is already
  about the right size, and a home's energy does not grow in step with its area.

| Trial with 5 candidates, all details known | Electricity total of all | Total of 100: typical error |
|---|---|---|
| DC commercial, scaled by floor area / not scaled | +0.9% / -3.1% | 4% / 9% |
| Philadelphia commercial, scaled / not scaled | -0.8% / -3.9% | 5% / 8% |
| DC homes, not scaled / scaled | 0.0% / +4.9% | 3% / 5% |
| Philadelphia homes, not scaled / scaled | +0.2% / +3.4% | 4% / 4% |

### 5.6 The leave-one-out trial, and close, fair and loose (decision 2)

**The trial.** Each model of a place is treated in turn as a real building whose energy we happen to know. Some of
its details are hidden, it is matched to the place's other models, and the match's energy is compared with its own.
Hidden details follow the inputs: all details known; a parcel record (use, floor area, period built, stories, homes);
a parcel record plus heating fuel; a footprint with a use; use only; nothing. Four more rounds hide each detail at
random to fill the scores in between. "Typical error" is the median: half the buildings are nearer, half further.
"9 in 10 within" is the error that nine buildings in ten stay under.

**Result by what is known** (20 candidates, weights from data; electricity unless stated):

| Place, sector | Known | Score | One building: typical error | One building: 9 in 10 within | Total of 10: typical | Total of 100: typical | Total of 100: 9 in 10 within | All fuels, one building: typical |
|---|---|---|---|---|---|---|---|---|
| DC homes (1,134) | All details | 0.06 | 31% | 82% | 13% | 4% | 9% | 29% |
| | Parcel record and heating fuel | 0.19 | 33% | 85% | 11% | 4% | 10% | 27% |
| | Parcel record | 0.27 | 41% | 123% | 14% | 5% | 14% | 30% |
| | Footprint and use | 0.30 | 41% | 124% | 17% | 5% | 13% | 31% |
| | Use only | 0.40 | 42% | 136% | 18% | 6% | 14% | 35% |
| | Nothing | 0.50 | 48% | 176% | 20% | 7% | 15% | 59% |
| Philadelphia homes (2,416) | All details | 0.04 | 31% | 86% | 11% | 4% | 9% | 28% |
| | Parcel record and heating fuel | 0.18 | 33% | 95% | 12% | 4% | 10% | 26% |
| | Parcel record | 0.26 | 42% | 126% | 17% | 5% | 13% | 28% |
| | Footprint and use | 0.30 | 42% | 129% | 16% | 5% | 12% | 30% |
| | Use only | 0.40 | 44% | 147% | 16% | 6% | 14% | 39% |
| | Nothing | 0.50 | 46% | 156% | 18% | 6% | 14% | 52% |
| DC commercial (1,662) | All details | 0.02 | 27% | 84% | 13% | 4% | 12% | 25% |
| | Parcel record | 0.045 | 30% | 85% | 14% | 5% | 13% | 27% |
| | Footprint and use | 0.047 | 30% | 80% | 14% | 5% | 12% | 28% |
| | Use only (no floor area) | 0.074 | 85% | 307% | 50% | 33% | 51% | 86% |
| | Footprint, no use | 0.68 | 44% | 133% | 19% | 8% | 18% | 49% |
| | Nothing | 0.70 | 91% | 336% | 63% | 56% | 69% | 92% |
| Philadelphia commercial (1,753) | All details | 0.02 | 27% | 83% | 13% | 7% | 21% | 26% |
| | Parcel record | 0.045 | 30% | 84% | 16% | 5% | 13% | 25% |
| | Footprint and use | 0.048 | 32% | 88% | 14% | 6% | 13% | 26% |
| | Use only (no floor area) | 0.074 | 86% | 191% | 62% | 57% | 70% | 84% |
| | Footprint, no use | 0.68 | 51% | 132% | 28% | 10% | 21% | 54% |
| | Nothing | 0.70 | 90% | 130% | 80% | 76% | 84% | 89% |

**What this shows.**

1. **One building is never known well.** With every detail known and a near twin among the models, a single
   building's electricity is typically 27 to 31% off, and one in ten is more than 80% off. Two buildings alike on paper
   differ this much in the models, because of who uses them and how.
2. **Groups are known much better.** A hundred buildings together are typically within 4 to 7%, whatever is known, as
   long as commercial buildings have a use and a floor area.
3. **For homes, heating fuel is the detail worth asking for.** A parcel record alone leaves a home's electricity 41 to
   42% off; adding only the heating fuel brings it to 33%. The screens should ask for it first.
4. **For commercial buildings, use and floor area are what matter.** Without floor area a single building is 85% off
   and even a hundred together are 33 to 57% off. Heating and age add little: 27% against 30%.

**Proposed thresholds.** The score moves in steps, because each missing detail adds its fixed cost. The lines are put
between the steps:

| Label | Homes | Commercial | What it means in practice |
|---|---|---|---|
| **Close** | Score below 0.10 | Score below 0.03 | All or nearly all details known, and the nearest models are near twins |
| **Fair** | 0.10 to below 0.33 | 0.03 to below 0.06 | Use and size known; heating or other details missing, or no near twin |
| **Loose** | 0.33 or more | 0.06 or more, **or use unknown, or floor area unknown** | Use only, or less |

For homes, a unit count that had to be estimated for an apartment building also makes the match loose, because the
count multiplies the result.

**The labels checked on all five places** (pooled over all the rounds above; electricity):

| Place, sector | Close: one building / total of 100 | Fair | Loose |
|---|---|---|---|
| DC homes | 29% / 3% | 35% / 5% | 43% / 8% |
| Philadelphia homes | 30% / 3% | 36% / 4% | 44% / 6% |
| Richmond homes (369 models) | 24% / 2% | 35% / 5% | 47% / 7% |
| Alexandria homes (284 models) | 27% / too few | 35% / 4% | 43% / 5% |
| Cuyahoga County homes | 25% / 3% | 32% / 5% | 41% / 7% |
| DC commercial | 27% / 4% | 29% / 5% | 73% / 23% |
| Philadelphia commercial | 28% / 6% | 30% / 5% | 75% / 38% |
| Richmond commercial | 28% / 4% | 28% / 6% | 75% / 42% |
| Alexandria commercial | 29% / 5% | 30% / 5% | 74% / 34% |
| Cuyahoga County commercial | 27% / 3% | 31% / 5% | 74% / 44% |

The lines were set on Washington and Philadelphia; Richmond, Alexandria and Cuyahoga County were not used to set them
and give the same picture. For commercial buildings close and fair are almost the same. The label that matters there
is loose. In a small pool fewer buildings are close: 42% of fully described homes in Richmond (369 models) and 32% in Alexandria
(284), against 77 to 87% in Washington, Philadelphia and Cuyahoga County.

Option B of decision 2 (fair ends at 0.20 for homes) would call a parcel record without heating fuel loose. That is
truer to the electricity errors (41% against 33%) but would label nearly every real file loose and stop the label from
telling buildings apart. Under A the screen says instead what to add: "add heating fuel to improve this match".

### 5.7 What the trial does not show

- **It compares models with models.** A real building differs from every model in ways the models do not hold. Real
  errors will be larger. S2-15 measures them against metered buildings.
- **The groups were picked at random.** A real street has similar buildings with similar habits, so its errors do not
  cancel as well as a random hundred's do.
- **Totals in the trial cannot show a bias of the models themselves.** Stage 1 found homes' electricity 12 to 22% above
  utility sales. Matching inherits that (section 9).
- **Peaks** were tried for Washington only (10.3).
- **The census prior** of 5.3 was not tried.

## 6. Missing details: summary of the rules

| Situation | What happens | Label |
|---|---|---|
| A detail is blank | Its fixed cost is added to the score; candidates are drawn by weight and the census prior | As the score says |
| Use unknown | No single-building match. The group's total comes from the tract mix (4.4) | "Use unknown" (decision 13) |
| Commercial floor area unknown and no footprint | Matched on use; the model is taken as it is | Loose |
| Apartment building, number of homes unknown | Estimated from floor area; marked estimated | Loose |
| A use ComStock has no models for (churches, theatres, repair shops, stand-alone laboratories, industry) | Not matched to "other". Listed as "not modelled", counted in every total's notes | No figure |
| Fewer than 30 models of the use in the place | Pool widened (5.3) | As the score says, and marked "wider pool" |


## 7. Method by size

### 7.1 Three sizes, one method

| Size | Method | What the user gets |
|---|---|---|
| One building | Matched by itself (section 5) | Its matched model, label, annual energy with a range, and an hourly profile presented as an example of a building like this |
| Tens to about 2,000 buildings per sector | Each building matched by itself; totals from 200 repeats | Per-building results, totals with ranges, shares by label |
| More than about 2,000 (to a city of 200,000), a described community, or census tracts only | By group: buildings alike in their known details share one set of candidates, and the models are reweighted | Totals and breakdowns with ranges. Any single building can still be opened and is then matched by itself |

The switch (decision 7) is counted per sector, because homes and commercial buildings are matched separately.

### 7.2 Building by building (below the switch)

Each building gets its 20 candidates once. A **repeat** is one full pass that (1) resamples the pool's models the way
stage 1 does for its ranges (`docs/reference/stock-ranges.md`: whole models for homes; within NREL's groups, floor area
held, for commercial), which changes the candidates' weights, and (2) draws one candidate for every building. 200
repeats are run. Repeat 0 uses the pool as it is and gives the model shown on each building.

### 7.3 The figure shown, and its range (decision 6)

- **Annual energy**, and the **average hourly shape**: the expected value, that is each candidate's value times its
  chance, added up. It does not move with the seed.
- **Peak demand** and anything else that depends on hours falling together: worked out inside each repeat; the middle
  value of the 200 is shown.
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
5. **Range.** 200 repeats of step (1) of 7.2 only. Nothing is drawn per building.

**A described community** ("300 rowhouses and 40 small shops in Richmond, more of them heated by electricity than
usual") starts from the place's own mix. The user's edits to the shares of building use, period built and heating fuel
are met by reweighting the place's models until each edited share is met (a standard method that adjusts one share
after another, repeatedly, until all hold). A share that no model in the pool can supply is refused with the reason.
The community's size then scales the weights. **Census tracts only** is the same thing with the shares taken from the
census tables and the count of homes from the census (4.4).

### 7.5 Continuity at the switch

- **The answer does not jump.** The expected value of 7.3 and the weighted sum of 7.4 are the same arithmetic, apart
  from the 10% bands.
- **The range does not jump.** Both sides run the same resampling of models. Below the switch the per-building draw
  adds its part, which shrinks as the community grows: for 100 buildings it was plus or minus 8 to 14% (9 in 10) in
  the trial, so about 2 to 3% at 2,000.
- **Peaks need a check.** Below the switch peaks come from draws, above it from the reweighted profile. S2-7 runs both
  methods on the same community of 2,000 and of 5,000 buildings; annual energy must agree within 1% and the peak
  within 2%. If the peak does not, the switch moves up until it does, and the owner is told.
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

The comparison is with a random mix of DC apartment homes; homes in one real building are more alike than that, so
the true factor is somewhat lower. Even so, for one apartment building the peak is typically about two and a half
times too high, and its annual energy is as
uncertain as a single home's. Over many buildings both effects fade. The approved decision already requires the
overstated peak to be stated on every result; with this measurement it can be stated with its size.

**Decision 17, for the owner, because it touches an approved decision.** The design builds what is approved. One
change would remove most of the overstatement without leaving "one unit model times the count" for energy: take an
apartment building's **hourly shape** from a mix of its candidates' unit models (up to 20, or as many as it has
homes), and keep the annual energy as it is. Options: (a) as approved, with the factor above stated on every result
that includes an apartment building; (b) the mix for the hourly shape. The architect would choose (b). The work
packages assume (a) until the owner says otherwise; (b) is a small change inside S2-9.

### 8.2 The floor area of one home (decision 9)

Models are matched on one home's floor area. For a single-family home that is the building's. For an apartment
building it is the building's floor area, times the share that lies inside the homes, divided by the number of
homes. The share proposed is 0.85 (corridors, stairs and plant rooms take the rest); it is an assumption, marked
`[verify]`, and the value it produces is marked estimated. The user can enter a home's floor area instead.

### 8.3 Empty homes (decision 8)

ResStock includes homes nobody lives in: 9.9% of DC's, 12.3% of Philadelphia's, 12.4% of Cuyahoga County's. An empty
home uses 28 to 31% of the electricity of a lived-in one (29 to 35% for all fuels). Whether a home is empty explains
more of its energy than any building detail, yet no building file says which homes are empty.

Proposed: match to lived-in models only. Then multiply a residential building's energy by
1 - v x (1 - 0.30), where v is the share of homes that are empty: the census tract's rate, or the place's rate from
ResStock where the census file is missing, or the figure the user gives for that building. The 0.30 is measured per
place from the stock table, not fixed. With v = 0.10 the factor is 0.93. The hourly shape is the lived-in model's.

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
| **Counts the user gives**, by building use | When given |
| **Annual totals the user gives**, per fuel (electricity, gas), for the whole community or per sector | When given. This includes a utility's total for the area where the user has one |

### 9.2 The arithmetic, in order

Write E(b) for a building's modelled annual electricity after matching, sizing and the vacancy factor, and U(b) for
uploaded data.

1. **Uploads first.** Buildings with uploaded data take U(b). They are left out of every factor below.
2. **Counts.** For each building use c with a known count N(c): a(c) = N(c) divided by the modelled count (homes for
   residential uses, buildings for commercial). Every building of that use that has no upload then stands for a(c)
   buildings. With a complete building file a(c) should be 1; if it is not, the difference is reported and the user
   chooses whether to apply it.
3. **Energy.** For a known total T of one fuel:

   k = (T - sum of U(b) over buildings with uploads) / (sum of a x E(b) over the others)

   Every building without an upload has that fuel's annual figure, and each of its hourly values, multiplied by k. A
   total given per sector gives one k per sector. Electricity and gas are calibrated separately.
4. **The hourly shape follows** by the same factor in every hour, so the peak moves by k and the shape does not
   change.
5. **Both sets of figures are kept.** Every result shows the figure before calibration, the factor, and the figure
   after.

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

### 9.4 Utility sales for a whole state (decision 11)

Stage 1 measured homes' electricity in the models at 12 to 14% above 2018 utility sales in DC, Pennsylvania, Virginia
and Ohio and 22% above in Maryland. Part is explained (empty homes about 3%, the scaling of home counts 1 to 3%); the
rest is not. Three points decide how to use it:

- It is measured for a state. Nothing shows it is the same in every neighbourhood.
- The vacancy rule of 8.3 already removes part of it. S2-8 must measure how much is left once 8.3 is in place, so the
  two are not applied twice.
- For **commercial** buildings the gap to sales is mostly coverage: ComStock has no models for a quarter of
  commercial floor area, and utilities count things that are not buildings. An exact model would reach about 68% of
  sales. Scaling modelled buildings up to the sector's sales would load the missing buildings' energy onto the ones
  present. The design never offers that; if a user enters a total and calls it a sector total, the warning says this.

Proposed for homes: the screen shows the state's ratio as a caution in any case, and offers "scale homes'
electricity to state utility sales" as a switch that is off until the user turns it on. Turned on, it is a
calibration like any other and is reported as one.

### 9.5 Uncertainty after calibration

- The calibrated total has no range: "set to your total". The uncalibrated total keeps its range.
- Everything below the total keeps a range: the factor is worked out again inside each of the 200 repeats, so the
  split by building, by use and by hour varies while the total stays put.
- Calibration corrects the level. It does not correct the split between buildings, the split between hours, or
  the timing of the peak, and results say so.

## 10. Hourly profiles

### 10.1 A building's profile and its range

- **From its model.** The building's hourly profile is the drawn model's stored profile (8,760 hours of 2018, by fuel
  and by heating, cooling, water heating and other uses), times the building's size factor: floor area over the model's
  floor area for commercial buildings; number of homes times the vacancy factor for homes. Then times the calibration
  factor, if any.
- **Its annual range** is the 5th to 95th percentile of its candidates' energy, sized the same way. In the trial this
  range held the true value 80 to 83% of the time, so it is described as "about 8 in 10".
- **Replaced by an hourly or 15-minute upload** (section 3, rule 5), or **scaled by a coarse one** (rule 6): for
  monthly bills each billing period's modelled hours are multiplied so they add up to the bill (a period that spans
  two months is split by days); one annual total multiplies the whole year. The modelled profile is kept beside it.
- **A single building's profile is an example, not a forecast.** In the trial (10.3) a single building's peak was
  typically 25 to 52% off and its peak hour 2 to 4 hours off. The screen says "a building like this one", and gives no
  range on single hours.

### 10.2 Adding up a selection

Hour by hour, on the stored clock, for each fuel and use: the sum of the buildings' profiles (below the switch, per
repeat) or the weighted sum of model profiles (above it). Uploaded buildings enter with their own hours. Electricity is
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
decision 6.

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
| One building, annual | Label (close, fair, loose), the candidates' range ("about 8 in 10"), origin of every detail, whether the pool was widened |
| One building, hourly | "An example of a building like this." No range on single hours, no claim about the peak hour |
| A total, annual | Range from 200 repeats; shares of buildings and of energy by label; counts of edited, uploaded, widened and not-modelled buildings; factor if calibrated |
| A total, hourly and its peak | Range on the peak from the repeats; the cautions of 10.4 |
| Any breakdown | As stage 1: the number of distinct models behind it, "no range: fewer than 30 models" where that holds |

### 12.2 What the range covers, and what it does not

**Covered:** that NREL simulated these models and not others (stage 1's method), and that a building could have been
given another of its candidates. Both are in each repeat, so they are joined, not added afterwards.

**Not covered, and said beside every range:** how far the models are from real buildings; the bias against utility
sales; what ComStock leaves out; the early commercial peak and borrowed weather; common areas of apartment buildings;
errors in the user's own file. The trial also found the ranges somewhat narrow even for what they do cover (about 8 in
10, not 9 in 10).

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
| The accuracy of any figure against real buildings | "Not yet checked against metered buildings" until S2-15 has run, then its result |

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
only `ontology` keeps the part that sets every number small enough to review line by line.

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

"Not measured" targets are the builders' to confirm or report back as unreachable (S2-7).


## 14. Work packages

Every story is test-first on made-up fixtures in CI, with a separate run on real data recorded in the progress log.
**Critical** stories get two independent reviews, by a fresh reviewer each time, and the lead reads the whole diff.
The test places are Washington DC, Philadelphia, Richmond, Alexandria, Cleveland (with Cuyahoga County) and Maryland.
Maryland has annual tables but no stored hourly profiles, so its checks are annual, plus the check that the missing
profiles are said plainly.

Real building files are on disk for DC only (352,355 footprints, `footprints/overture_dc_bbox.geojson`). Checks marked
"needs decision 14" need public city files downloaded first.

| # | Story | Scope | Write scope | Needs | Rating | Acceptance on real data |
|---|---|---|---|---|---|---|
| S2-1 | Footprint reading | Bring over the shapefile reader and its tests from the other branch unchanged; add pyproj and pyshp; a footprint's area in ft2 | `src/microgrid/geo/`, its tests, `pyproject.toml`, `uv.lock` | none | Standard | The DC footprint file and the shapefile test layers read; a layer in a state-plane coordinate system lands inside DC's boundary box; a layer with no `.prj` is refused |
| S2-2 | Ontology version 2 and the building record | The five new concepts; shipped profiles re-issued for version 2; `Value`, `BuildingTable`, origins and notes; `derive` (floor area from footprint, vintage from year, a home's floor area) | `src/microgrid/ontology/`, `src/microgrid/mapping/profiles/`, `src/microgrid/buildings/{record,derive}.py`, tests | none | Critical | All five states' stock tables rebuild under version 2 with totals unchanged to the last digit; every derived value carries origin "estimated" and a note |
| S2-5 | Matching | `matching` whole: distances, score, blanks, pools and tiers, candidates with ties, seeded draws, labels; `weights.yaml`; `scripts/derive_match_settings.py`, which reproduces the weights and the trial tables of section 5 from the stock tables | `src/microgrid/matching/`, the script, tests | none (works on tables) | Critical | The script reproduces section 5's weights within 0.01 and its error tables within 2 points for DC and Philadelphia, and prints the same tables for Richmond, Alexandria, Cuyahoga and Maryland; one building's draw is unchanged when other buildings are added; the same seed gives the same result twice |
| S2-3 | Input adapters and merging | `from_footprints`, `from_table` for list, SEED and parcel; `merge` with the order of preference, "also reported", joins by id and by position, many-to-one rows; import and merge reports | `src/microgrid/buildings/{adapters,merge}.py`, `src/microgrid/mapping/profiles/seed_export.yaml`, tests | S2-1, S2-2 | Critical | DC footprints become records with every origin set; with decision 14, DC and Philadelphia parcel files join to footprints with every unjoined row listed and none dropped |
| S2-11 | Metered data reader | `metered` whole: interval CSV, Green Button, bills, annual; units, clock, gaps, year; the reader's report | `src/microgrid/metered/`, tests | none | Critical | A stored DC model profile, written out as 15-minute local time with summer time and end stamps, comes back hour for hour; the same with gaps punched in follows decision 12 and counts every filled hour; a real Green Button file from a test place's utility reads (`[verify]`, needs a sample from the owner) |
| S2-12 | Census tracts | `housing_units` for tracts; tract lookup from a position; the census prior tables; missing checks from `geo/acs.py` compared and added | `src/microgrid/reference/`, tests | none | Standard | Tract counts add up to the county's for all five places; the prior, tried in the leave-one-out trial with heating fuel hidden, is reported as better, equal or worse than no prior for DC and Philadelphia |
| S2-4 | Column proposals | `propose_mapping`, `confirm_mapping`, the two lists; reuse of confirmed profiles | `src/microgrid/buildings/{propose,column_names.yaml,value_names.yaml}`, tests | S2-3 | Standard | On the DC footprint attributes, and with decision 14 on two cities' parcel files: share of columns proposed correctly is reported; nothing unconfirmed reaches a record |
| S2-10 | Override store | `OverrideLog`, validation, replay, undo, match keys and stored matches | `src/microgrid/buildings/overrides.py`, tests | S2-2, S2-5 | Critical | On 1,000 DC buildings: edit, undo, undo-all return records and matches byte for byte; the loaded file's checksum never changes; an edit to one building changes no other building's match |
| S2-7 | A community, by size | `place`: `Community`, selection, both methods of section 7, described and census-tract communities, homes rules of section 8, repeats and ranges, counts, the switch and its continuity check; performance | `src/microgrid/place/{community,individual,grouped,homes,result}.py`, `tests/test_architecture.py`, tests | S2-3, S2-5, S2-12 | Critical | A box of about 50, 500 and 5,000 DC footprints, and all of DC's; the continuity check of 7.5 at 2,000 and 5,000; the whole of each place by group reproduces stage 1's stock totals when every detail is blank (within the range); 200,000 buildings inside the targets of 13.6, or the shortfall reported |
| S2-8 | Calibration | Section 9 whole, with limits, reports, per-repeat factors; how much of the homes gap remains after the vacancy rule | `src/microgrid/place/calibrate.py`, tests | S2-7 | Critical | The worked examples of 9.3 reproduced for all five states; a factor of 3.8 refused; uploads untouched by any factor; the remaining homes gap after 8.3 reported per state |
| S2-9 | Hourly results | Section 10: building profiles, sums, peaks from repeats, coarse uploads scaling the shape, cautions as records with their figures, the export test | `src/microgrid/place/{hourly,cautions}.py`, tests | S2-7, S2-11 | Critical | All of DC by group equals `load_weighted_total` on stage 1's weights hour for hour when details are blank; the borrowed-weather share for each place equals the published table (DC 46%, Richmond 9%); every export carries every caution; Maryland says "no hourly profiles stored" |
| S2-13a | API: communities, sources, selection, buildings, results | Routes of 13.5 except edits, uploads and calibration | `api/`, `api/openapi.json`, generated web types | S2-7 | Critical (security review) | End to end on the DC footprint file through the running API; no value of a user's file in any log line |
| S2-13b | API: edits, undo, uploads, calibration | The rest of 13.5 | `api/`, `api/openapi.json`, generated web types | S2-8, S2-10, S2-11, S2-13a | Critical (security review) | A hostile upload set (wrong type, oversize, path tricks, a zip bomb) is refused; deleting a community removes its uploads |
| S2-14a | Web: map and selection | MapLibre map, loading in a background thread, click and box selection, column confirmation | `web/src/features/map/`, `web/src/features/sources/` | S2-13a | Standard | 352,355 DC footprints load inside the target; a box returns the same buildings as the server |
| S2-14b | Web: the building | Selector wheel, details with origins, edit, profile view, upload, undo | `web/src/features/building/` | S2-13b | Standard | The eight points of section 3 walked through on one DC building, each with a browser test |
| S2-14c | Web: community results | Calibration panel, totals with ranges and labels, cautions, downloads | `web/src/features/community/` | S2-13b | Standard | Every figure on screen equals the API's; every caution of 10.4 is visible |
| S2-15 | Check against outside truth | Section 15 | `scripts/stage2_outside_checks.py`, `docs/validation/s2-15-outside-checks.md` | S2-8, S2-9, decision 14 | Critical | Section 15 |
| S2-16 | Report and documents | A community report from `reports`; reference pages for the building record, matching, calibration, metered data; a runbook | `src/microgrid/reports/`, `docs/reference/`, `docs/runbooks/` | S2-9 | Standard | The same command gives a report for each test place with only the place changed |

**Waves** (at most three builders at once; never two `api/` stories together):

| Wave | Stories | Why together |
|---|---|---|
| 1 | S2-1, S2-2, S2-5 | No dependencies; separate folders |
| 2 | S2-3, S2-11, S2-12 | S2-3 needs wave 1; the other two need nothing |
| 3 | S2-4, S2-10, S2-7 | All need wave 2 or earlier; separate files |
| 4 | S2-8, S2-9, S2-13a | S2-8 and S2-9 write different files of `place`; one `api/` story |
| 5 | S2-13b, S2-14a, S2-15 | One `api/` story; the map needs only S2-13a |
| 6 | S2-14b, S2-14c, S2-16 | Separate folders of `web/` and `docs/` |

Decisions 1 to 5 are needed before wave 1 (they are S2-5's settings); 6 to 9, 13 and 17 before wave 3; 10 to 12
before wave 4, except that S2-11 in wave 2 needs 12. Decision 14 is needed before wave 2 for the fullest checks and
before wave 5 at the latest.

## 15. Checking stage 2 against outside truth (S2-15)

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

The thresholds of decision 2 and the wording "about 8 in 10" are revisited with the owner once S2-15 reports.

## 16. Risks, and what this design does not do

### 16.1 Risks

| Risk | Consequence | What the design does about it |
|---|---|---|
| The trial flatters the method (models against models) | Real errors larger than section 5's | S2-15; every screen says "not yet checked against metered buildings" until then |
| One apartment building's peak about 2.5 times too high (8.1) | Wrong sizing in stage 4 for small sites with one large residential building | Stated with its size on every such result; decision 17 |
| Homes' electricity above utility sales | Totals 12 to 22% high unless calibrated | The caution, the offered correction (decision 11), the vacancy rule |
| Commercial peak too early; borrowed weather | Battery and solar value in stage 4 biased | Cautions with the selection's own figures; no correction, as decided on 2026-12-27 |
| Census prior untested | Might not help, or might hurt, where the tract mix is unlike the pool | S2-12 measures it before S2-7 uses it; it can be switched off in `weights.yaml` |
| Small pools (Alexandria: 284 home models; Richmond: 369) | Fewer close matches; totals rest on few models | Labels show it; stage 1's "fewer than 30 models" and "carried by few models" marks apply to stage 2 breakdowns |
| Hourly profiles stored for five places only | A widened match, or any other place, needs downloads | Fetch on demand; plain message otherwise |
| The 0.85 share and 3.3 m per story are assumptions | Wrong unit sizes or story counts where the file lacks them | Marked estimated, `[verify]`, editable; S2-15 shows whether they matter |
| The shipped column and value lists are thin at first | Poor proposals on a new city's file | The user still confirms everything; lists grow by code change |
| City-scale performance not measured | Targets of 13.6 may not be met | S2-7 reports against each target before the API is built on it |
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

The figures in sections 5, 8 and 10 were produced by throwaway scripts kept outside the repository, in
`/tmp/claude-0/s/860392299053/scratchpad/s2-design/` (`weights.py`, `lmg.py`, `loo.py`, `loo3.py`, `loo4.py`,
`loo5.py`, `peak.py`, `mfpeak.py`, with their outputs beside them). That folder does not survive the session. S2-5
rewrites them as `scripts/derive_match_settings.py` with tests, and its acceptance check is that it reproduces the
tables here. Details of the trial a builder needs: lived-in homes only (`tenure` not `vacant`); ComStock models counted
once per place with their rows' weights added; models with zero electricity or zero total energy left out; numeric
details compared on logarithms and divided by the pooled five-state spread; random draws from numpy's default generator
with seed 7; groups of 10 and 100 drawn 300 times without replacement; the range tests on 200 groups with 200 redraws.

### 16.4 Assumptions and things not verified

- The 0.85 share of an apartment building's floor area inside its homes, and 3.3 m per story: assumptions.
- SEED export column names; Green Button field handling; what the DC and Philadelphia benchmarking files hold; whether
  2018 is among their years: not checked.
- NREL's comparison of ComStock with DC meters is for an earlier release (as stage 1 recorded).
- The census prior, the continuity of peaks at the switch, and every "not measured" target in 13.6: untested.
- The weights were worked out with floor area, stories and homes cut into eight equal-sized bands each; other
  bandings were not tried.
- The trial's totals use 5 candidates in two tables (5.3, 5.5) and 20 elsewhere, as marked.
- For decision 17, the comparison is with a random mix of DC apartment homes. Homes in one real building are more
  alike than that, so the true factor for one building is somewhat below 2.5.
