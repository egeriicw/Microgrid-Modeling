# Stage 1 design: the building stock layer

**Written:** 2026-12-23 by the project lead, from the owner's direction in the session of that date.
**Status:** Approved by the owner 2026-12-24 (decisions 1 and 2 in section 10). First wave started the same day.
**Relation to other plans:** the owner asked to step back from the web app and build an underlying community energy
model. This document covers stage 1 of four. The web app and API stay paused (`docs/launch-plan.md` is on hold, not
cancelled). The tested sampling engine in `src/microgrid/community_load/synthetic/` is kept and will later draw from
this layer.

## 1. The four stages, for context

| Stage | What it answers | Status |
|---|---|---|
| 1. Stock | What buildings a place has, and the energy each group uses | This document |
| 2. Place | The load of a real area, or of a mix the user edits | Outline only (section 9) |
| 3. What-if | How load changes under electrification, efficiency, solar, EVs | Not designed |
| 4. Microgrid | Solar, storage and generator sizing and economics | Not designed |

Each stage is built on the one below it. The model is generic: Washington, DC is the first test case, and no
DC-specific logic may appear in code. A second state is run in stage 1 to prove that.

## 2. What stage 1 delivers

One sentence: **load any building data into one common vocabulary, and describe the building stock of any state or
county from it, with the uncertainty stated.**

In scope:
1. A common vocabulary of building concepts (the **ontology**).
2. An **import** step that maps any data source onto that vocabulary using a saved **mapping profile**.
3. A **downloader** for the public NREL building tables, for any state.
4. A **stock table** for a state or county, and **summaries** of it by any grouping.
5. A DC stock report, and the same report for one other state.
6. Checks of the stock against outside counts (census housing units, NREL's published totals).

Not in scope for stage 1: selecting buildings on a map, shapefile loading, neighborhood-scale answers, user
calibration, upgrades, hourly profiles for the whole stock (see section 8), any web screen.

> **Correction (2026-12-28):** hourly profiles were built in stage 1 after all (S1-8), one per modelled building, for DC
> and four places: Philadelphia, Richmond, Alexandria and Cuyahoga County. They do not exist for other places. See
> [`reference/hourly-profiles.md`](./reference/hourly-profiles.md).

## 3. Terms (one meaning each)

| Term | Meaning |
|---|---|
| **Modeled building** | One row of ResStock or ComStock: a simulated building (or dwelling unit) that stands for many real ones. |
| **Weight** | The number of real buildings or dwelling units a modeled building stands for. |
| **Source pool** | The set of modeled buildings available for a place. Limited by how NREL tags location: state, county, or census microdata area. Nothing finer. |
| **Community** | What the user wants an answer for. Any size: a few houses, a neighborhood, a city, a region. Stage 2. |
| **Ontology** | The project's list of building concepts, each with a name, a unit and allowed values. |
| **Concept** | One entry in the ontology, for example `floor_area` in square feet. |
| **Mapping profile** | A saved file that connects one data source's fields and values to ontology concepts. |
| **Transform function** | A named, registered Python function a profile can call when a table cannot express the mapping. |
| **Import report** | What the import step writes: what mapped, what did not, what was filled. |
| **Stock table** | One row per modeled building in a source pool, in ontology terms, with its weight and annual energy. |

## 4. The ontology

A YAML file in the repo, loaded strictly (unknown keys fail). Each concept has: a stable key, a plain-language label,
a data type, a unit, allowed values where the concept is a category, and optional links to the matching terms in
NREL's data dictionaries and in BEDES (the US Department of Energy's standard dictionary of building terms)
`[verify: BEDES term names at build time]`.

**Start small.** The first version holds only what is needed to describe a stock and, later, to match a real building
to a modeled one:

| Concept | Type | Unit or values |
|---|---|---|
| `sector` | category | residential, commercial |
| `building_use` | category | single-family detached, single-family attached, multifamily 2 to 4 units, multifamily 5+ units, mobile home, office, retail, school, warehouse, health care, lodging, food service, other |
| `floor_area` | number | square feet |
| `dwelling_units` | whole number | units in the building |
| `stories` | whole number | above ground |
| `year_built` | whole number or band | year, or a vintage band |
| `heating_fuel` | category | electricity, natural gas, fuel oil, propane, district, other, none |
| `heating_system` | category | heat pump, furnace, boiler, electric resistance, other, none |
| `cooling_system` | category | central, room, heat pump, none |
| `water_heating_fuel` | category | as heating fuel |
| `tenure` | category | owner, renter, unknown (residential only) |
| `location` | codes | state, county, census microdata area, census tract where known |
| `weight` | number | real buildings or units represented |
| `annual_energy` | number per fuel and end use | kWh (all fuels converted, original unit recorded) |

The category lists above are a starting proposal; the exact values are fixed when the NREL dictionaries are read in
work package 1. A concept is added only when a stage needs it.

> **Correction (2026-12-28, from the code):** the shipped values differ from the table. `building_use` adds grocery. `heating_fuel` and `water_heating_fuel`
> add wood and district heating (water heating also solar thermal). `heating_system` adds district heating.
> `cooling_system` is central AC, room AC, heat pump, chiller, district cooling, other, none. `tenure` adds vacant.
> `location` is five concepts (state, county, census microdata area, tract, place). `model_id` and `vintage` are
> concepts too. `annual_energy` is a family, one concept per fuel and end use. No BEDES links are filled in. The
> definition is `src/microgrid/ontology/ontology.yaml`; see [`reference/ontology.md`](./reference/ontology.md).

The ontology absorbs two existing files, which become mapping content instead of separate registries:
`src/microgrid/community_load/building_types.yaml` and `src/microgrid/community_load/exposed_attributes.yaml`. They
stay in place and keep working until the engine is re-pointed in stage 2.

> **Correction (2026-12-28, from the code):** nothing has been absorbed yet. Both files are still separate registries and the ontology does not read them.

## 5. Mapping profiles and import

A mapping profile is one YAML file per data source. ResStock and ComStock each get a profile like any other source,
because they name the same concept differently from each other.

A profile can express, without code:
- **rename:** source field to concept
- **unit conversion:** for example square meters to square feet
- **value translation:** a lookup table from source values to allowed values
- **constants:** a fixed value for every row (for example `sector: residential` for ResStock)
- **derived fields:** a simple formula, marked as estimated in the output

> **Correction (2026-12-28, from the code):** there is no formula syntax. Logic is written as registered functions only.

Illustrative shape (not final syntax):

```yaml
profile: resstock_2025_r1
source: {product: resstock, release: 2025.1}
ontology_version: 1
fields:
  floor_area:      {from: "in.sqft..ft2", unit: ft2}
  dwelling_units:  {from: "in.geometry_building_number_units_mf", default: 1, default_is_estimate: false}
  building_use:
    from: "in.geometry_building_type_recs"
    values:
      "Single-Family Detached": single_family_detached
      "Multi-Family with 5+ Units": multifamily_5_plus
  heating_system:  {function: resstock_heating_system, inputs: ["in.hvac_heating_type", "in.hvac_heating_efficiency"]}
unmapped_values: fail        # fail | report
```

> **Correction (2026-12-28, from the code):** the example is illustrative only and would not load. For the real syntax see
> [`reference/mapping-profiles.md`](./reference/mapping-profiles.md).

**Transform functions.** Where a mapping needs logic, the profile names a function. Functions live in one module in
the repo, are registered by name, take the named input columns and return one column, and each has tests. Arbitrary
code is never accepted from a web screen or from a profile file: a profile can only name a function that is already
registered. New functions are added by a code change with a test.

**Import step.** `import_source(path, profile) -> table + report`:
1. Read the file (Parquet and CSV in stage 1; shapefile and GeoJSON in stage 2).
2. Check that every field the profile names exists. A missing field stops the import.
3. Apply the profile.
4. Validate every output column against the ontology (type, unit, allowed values).
5. Write the import report: rows in and out, per-concept coverage, every unrecognised value with its count, every
   value filled by a default or a derivation, and the profile and ontology versions used.

Nothing is dropped or filled silently. An unrecognised value either stops the import or is listed in the report,
according to the profile's setting.

> **Correction (2026-12-28, from the code):** the call is `import_file(path, profile, ontology)` (or `import_table` for a table in memory). It returns the
> table and the report; it writes no file.

## 6. The stock table and summaries

**Downloader.** Fetches the metadata-and-annual-results tables for a named state from NREL's public store, for
ResStock 2025 Release 1 and ComStock 2025 Release 3 (2018 weather), baseline only in stage 1. Records each file's size
and checksum in a manifest (the existing `src/microgrid/datasets/manifest.py` is reused). Files go under `data/`,
which is git-ignored; nothing downloaded is committed.

> **Correction (2026-12-28, from the code):** files go to a **data root** the user names (`--data-root` or `MICROGRID_DATA_DIR`), outside the repository,
> not to `data/`.

**Stock table.** The two imported tables, stacked, in ontology terms: one row per modeled building, with weight,
location codes and annual energy by fuel and end use. Written as Parquet with the import reports beside it.

> **Correction (2026-12-28, from the code):** a stock table holds **one product and one state**; the two sectors are not stacked. It is built in memory from
> the downloaded files and is not written to disk. The import reports travel with it in memory.

**Summaries.** `summarise(stock, by=[concepts], measure=...)` returns, for each group: the number of modeled
buildings behind it, the weighted count of real buildings or units, weighted floor area, annual energy by fuel and
end use, and energy intensity. Every figure carries an uncertainty estimate that reflects how many modeled buildings
are behind it, and groups resting on too few are flagged, not hidden. The method for that estimate is a methodology
choice and is listed in section 10 for the owner.

> **Correction (2026-12-28, from the code):** the function is `summarize`. Ranges cover sampling only, and some figures have none by construction
> (ComStock floor area, ResStock total home counts) or because they rest on fewer than 30 models. See
> [`reference/stock-ranges.md`](./reference/stock-ranges.md).

**Checks against outside figures.**
- Weighted dwelling units against the census count for the state and county.
- Weighted annual electricity and gas against NREL's published state totals for the same release.
- Differences are reported with their size, not smoothed away.

> **Correction (2026-12-28, from the code):** energy was compared with **utility sales and federal surveys (EIA)**, not with NREL's published state totals.
> The import was checked against NREL's raw files instead. See
> [`validation/s1-6-outside-checks.md`](./validation/s1-6-outside-checks.md).

## 7. Work packages, in order

Each is test-first, on synthetic fixtures in CI, with a separate real-data run recorded in the progress log.

| # | Work package | Done when |
|---|---|---|
| S1-1 | Read NREL's two data dictionaries; fix ontology version 1 and its strict loader | The ontology file loads; every concept has a test; a malformed file fails loudly |
| S1-2 | Mapping profile format, transform-function registry, import step and report | A fixture file imports through a profile; missing fields, bad units and unknown values are each proven to stop or report |
| S1-3 | Downloader with manifest, any state | DC and one other state download and verify against the manifest; a corrupt file is detected |
| S1-4 | ResStock and ComStock mapping profiles | Both real DC tables import with a clean report or with every gap listed |
| S1-5 | Stock table and summaries with uncertainty | Known-answer tests on fixtures; weighted totals reproduce a hand calculation |
| S1-6 | Outside checks (census units, NREL totals) | The comparison table exists for DC with each difference stated |
| S1-7 | DC stock report, then the same for a second state | Both reports produced by the same command with only the state changed |

Independent review applies as in `docs/agent-deployment-plan.md` sections 4 and 5. S1-2 and S1-5 are rated critical
(every later number passes through them).

## 8. Hourly profiles

Stage 1 works from annual figures first, because the building tables are small and the hourly files are large (one
file per modeled building). Once the annual picture is checked, a stock-wide hourly profile is added as a weighted sum
over the source pool. It will meet the two open method questions already recorded in `docs/launch-plan.md`: the
end-of-interval time stamps (D1) and multifamily units peaking together (D7). Those stay the owner's decisions and
are not settled here.

## 9. How stage 2 will use this (outline only)

Recorded so stage 1 is built to fit. A community is defined through one of two front doors, and both produce the same
thing: a list of buildings in ontology terms.

- **From a map.** Load a shapefile of building footprints through a mapping profile, then select one building or
  drag a box. Missing attributes are filled from the stock's distribution for that area, and the fill is reported.
- **From a description.** State the bounds: counts and mix of building uses, or a named county or city.

The method then follows the size of the community: repeated random draws with a wide range for a few buildings (the
existing engine), re-weighting to real counts for a neighborhood, the weighted total for a city or county. User
calibration (known counts, annual kWh, a peak, meter readings) sits on top of any of these and reports how far the
model had to move.

## 10. Decisions for the owner

| # | Decision | Lead's recommendation |
|---|---|---|
| 1 | Approve this stage 1 design and the four-stage shape | Approve |
| 2 | Public NREL data may be downloaded in cloud sessions (never committed). This relaxes the project rule "no real data in the cloud", which was written because the data lived only on the owner's Mac | Yes |
| 3 | Second test state for stage 1 | Maryland: adjacent, larger, many counties, same utility family |
| 4 | Team size for stage 1 | Small: one builder and one reviewer at a time, to keep cost down |
| 5 | How uncertainty on stock summaries is estimated (methodology) | Decide at S1-5 from options the lead will set out with their effect on real DC figures |

> **Correction (2026-12-28):** row 5 is decided. On 2026-12-24 the owner chose resampling: whole models for homes, and
> models within groups with floor area held fixed for commercial buildings. See
> [`reference/stock-ranges.md`](./reference/stock-ranges.md). Hourly profiles were also added to stage 1 (section 2).

## 11. Verified and not verified (2026-12-23)

Verified by the lead in this session:
- Library tests on the starting branch: 1,479 passed, 26 skipped, 4 expected failures.
- NREL's public store is reachable from a cloud session and lists both chosen releases, with a DC metadata folder for
  each and a data dictionary and enumeration dictionary for each.

Not verified:
- The size and exact column names of the real DC tables (first done in S1-1 and S1-3).
- The finest location tag on each product in these releases `[verify]`. ComStock may carry a census tract; ResStock
  is expected to stop at county and census microdata area.
- That NREL publishes state totals in a form the checks in section 6 can use directly `[verify]`.
- BEDES term names `[verify]`.

## 12. Corrections from the real data (2026-12-24)

Found when the real DC and Maryland tables were downloaded and reviewed. Where this section disagrees with sections 3
to 6, this section is right; the code in `src/microgrid/ontology/` is the current definition.

| # | The design said | What is true | Consequence |
|---|---|---|---|
| 1 | "One row per modeled building" | ResStock: one row per modeled **dwelling unit**. ComStock: one modeled building repeats **once per census tract**, each row with its own weight (DC: 19,216 rows, 1,662 distinct models) | Rows are not independent samples. Uncertainty in S1-5 must count distinct models (`model_id`), not rows |
| 2 | One `weight` and one `floor_area` | ResStock weight counts dwelling units and its floor area is one unit's; ComStock weight counts buildings and its floor area is the whole building. ResStock also mixes bases in a row: stories, unit count and building use describe the building | Each concept carries a `basis` per product (`dwelling_unit` or `building`). The two sectors are never added as "buildings" |
| 3 | NREL location stops at the census microdata area | True for ResStock. ComStock carries a census tract | Commercial stock can be placed by tract. The tract codes appear to mix two census vintages `[verify]` |
| 4 | Shared key means shared meaning | Heating electricity excluded heat-pump backup in ResStock and included it in ComStock | `heating` is defined as including backup; ResStock sums two source fields per fuel |
| 5 | Category names are enough | "Furnace" and "boiler" can be electric in ResStock and never in ComStock | `heating_system` and `cooling_system` values are defined by how heat or cooling is made |
| 6 | All fuels are covered | ResStock reports no energy for wood or "other fuel" heating | `all_fuels` understates wood-heated homes; stated on the concept |
| 7 | Location of a model | Most ComStock DC rows were simulated in another state and assigned to DC (2,107 of 19,216 simulated in DC) | Use the `in.state` and `in.nhgis_*` fields, never `in.as_simulated_*`. Worth stating in any stock report |
| 8 | Renames, units and lookups cover the mapping | Several fields need text-to-number, a sum of fields, the first present of several, or a split of one field | The import engine needs these as rules or registered functions (S1-2 review) |

Added to the ontology beyond section 4: `model_id`; `vintage` separate from `year_built`; four location concepts;
`grocery`, `wood`, `solar_thermal`, `chiller`, district heating and cooling; `vacant` under `tenure`.

## 13. Status (2026-12-28)

From the validation reports and the git log, after S1-16. "Reviewed" means an independent review: a second agent that
did not build the work. "Fix pass not re-reviewed" means the changes made after that review have only their tests.
Plain summary for the owner: [`stage-1-closeout.md`](./stage-1-closeout.md).

| # | Work package | Built | Independent reviews | Review conditions |
|---|---|---|---|---|
| S1-1 | Ontology v1 and strict loader | Yes, merged | 1 | Fixed. Lead later edited four of the reviewer's tests; fix pass not re-reviewed |
| S1-2 | Mapping profiles, functions, import step and report | Yes, merged | 2 | Fixed (19 then 18 defects pinned). Second fix pass not re-reviewed; two more defects fixed in S1-9 |
| S1-3 | Downloader | Yes, merged; DC and MD (later PA, VA, OH) downloaded and verified | 1 | Fixed; fix pass not re-reviewed |
| S1-4 | ResStock and ComStock profiles, `scripts/check_nrel_profiles.py` | Yes, merged | 1 (no wrong translation; check script strengthened) | Fixed; fix pass not re-reviewed |
| S1-4b | City or town concept (`location_place`, ResStock only) | Yes, merged | **None** | Not applicable |
| S1-5 | Stock table and summaries with ranges (`python -m microgrid.stock`) | Yes, merged | 2: code, and [statistical](./validation/s1-5-uncertainty-review.md) | Fixed; its main finding led to S1-5b. Its advice to take city home counts from the census is applied in reports, not in this command. Fix pass not re-reviewed |
| S1-5b | ComStock ranges within NREL's allocation (owner's method) | Yes, merged | 1, [pass with conditions](./validation/s1-5b-strata-review.md) | 3 defects fixed in S1-5c. Open: retail and lodging counts carry a printed note but no mark; narrowing heating-fuel ranges is the owner's |
| S1-5c | Fixes to S1-5b | Yes, merged | **None** (not re-reviewed) | The reviewer's failing tests now pass |
| S1-6 | [Outside checks](./validation/s1-6-outside-checks.md), `scripts/outside_checks.py` | Yes, merged | **None** | Not applicable. Findings became report warnings |
| S1-7a | Reference data: census home counts, places, tracts, warnings | Yes, merged | 1, together with S1-7 | See S1-7 |
| S1-7 | Stock report (`python -m microgrid.reports stock`) | Yes, merged | 1, [pass with conditions](./validation/s1-7-report-review.md) | D1 to D6 fixed in S1-7c; see S1-11 |
| S1-7b | Utility sales beside NREL's totals | Yes, merged | None of its own; its table was read in the later reviews | Marks fixed in S1-16 |
| S1-7c | Fixes to S1-7 | Yes, merged | 1, [second review](./validation/s1-fix-passes-review-2.md) | A1 to A4 fixed in S1-11 |
| S1-8 | Hourly profiles per model (`python -m microgrid.profiles`); added to stage 1, see section 8 | Yes, merged; stored for DC, Philadelphia, Richmond, Alexandria, Cuyahoga | 1, [pass with conditions](./validation/s1-8-hourly-review.md) | D1 to D6 addressed in S1-8b. Open: 3 Cuyahoga homes still refused at the 1 kWh limit. Commercial shape and borrowed weather are published with a warning |
| S1-8b | Fixes to S1-8 | Yes, merged | 1, [second review](./validation/s1-fix-passes-review-2.md) | B1 to B3 fixed in S1-11 |
| S1-9 | `hourly_energy` in the ontology; saved stock table; summaries by county, city, microdata area or tract | Yes, merged | 1, [final review](./validation/s1-final-round-review.md) | D2, D5, D6 and D7 fixed in S1-16 |
| S1-10 | Read-only results pages (`python -m microgrid.reports site`, `serve`) | Yes, merged | 1, [pass with conditions](./validation/s1-10-viewer-review.md) | Fixed in S1-14 |
| S1-11 | Fixes from the second review: warning scopes for ratios, name and tract list must fit, clock limits, summary runbook | Yes, merged | 1, final review | D1, D3, D4 and D8 fixed in S1-16 |
| S1-12 | Killed downloads; `check_nrel_profiles.py` refuses damaged data (from the [end-to-end check](./validation/s1-end-to-end-qc.md)) | Yes, merged | 1, final review | Sound |
| S1-13 | Rounding allowance; warnings in the summary command; wording for states not examined; tract lists for any city | Yes, merged | 1, final review | Sound |
| S1-14 | Fixes from the viewer review | Yes, merged | 1, final review | Sound; on a phone the headline comes first since S1-16 |
| S1-15 | Fixes from the [security review](./security/s1-security-review.md) | Yes, merged | **None** (not re-reviewed) | The reviewer's failing tests passed, one of them corrected by the lead. See S1-16 for one |
| S1-16 | Fixes from the final review; size limits; records | Built, not merged | **None** | The reviewer's failing tests pass. Two older tests assert what S1-16 was asked to change; the lead decides (see below) |
| Documentation | Reference pages and runbooks | Written | S1-6 to S1-8 reviews read some pages | Commands run 2026-12-28, offline where possible |
| Map trial | Stage 2 question, not stage 1 | Done: [`research/map-selection-spike.md`](./research/map-selection-spike.md) | None (throwaway) | Not applicable |

Checks run on 2026-12-28 after S1-16: 3,894 tests passed, none failed, 29 skipped, 4 expected failures; ruff, format and mypy clean.
Two reviewers' tests contradicted later decisions and were narrowed by the lead on 2026-12-28:
`test_marylands_energy_per_square_foot_is_not_marked_as_doubtful` now covers electricity only, and
`test_a_saved_table_cannot_send_control_codes_to_the_terminal` now expects the edited table to be refused.
Open decisions of the owner: six, listed in the close-out.
Section 2 lists hourly profiles for the whole stock as out of scope: S1-8 added them for the places above only.

Real tables (baseline): ResStock DC 1,259 rows, MD 9,940; ComStock DC 19,216 rows, MD 134,266. Sums of weights: DC
319,665 dwelling units and 10,040 commercial buildings; MD 2,523,803 and 72,163. Outside checks have since been
run (S1-6).

Corrections to earlier sections, found when the reference documentation was written from the code (the code is
right): section 5's "derived fields by formula" does not exist, only registered functions; the import step returns
its report and writes no file; section 5's example profile is illustrative and not the real syntax (see
`docs/reference/mapping-profiles.md`); downloaded data lives in a data root outside the repository, not under
`data/`. Test cities added by the owner on 2026-12-24: Philadelphia, Richmond, Alexandria and Cleveland (tables for
PA, VA and OH downloaded for them).
