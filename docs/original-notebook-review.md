# Review of the original notebook

**Subject:** `notebooks/community_microgrid_load_profiles.ipynb` at commit `c1a2e5c`, the last
state before the SNLG package refactor (the repository's root commit, `78d9d5e`, holds only
scaffolding). **Method:** read all 20 cells, then reproduce each suspected defect with a minimal
pandas example. The notebook itself could not be run because the ResStock/ComStock data is not in
the repository. Regression tests for every item are in `tests/test_original_notebook_regressions.py`.

Ported from the methodology-plan branch onto the trunk engine. Where the trunk already behaved correctly, or fixed an
item differently, the tables below say so.

## 1. What it did

It builds a hypothetical 50-building Washington DC neighborhood and estimates its hourly electricity
load, repeated 50 times with different random building draws so the result is a spread, not a point.

| Stage | Behavior |
|---|---|
| Inputs | ResStock and ComStock characteristics (Excel) and one 15-minute parquet file per building. |
| Residential draw | Filter by type (multifamily small, mid, large; single-family attached and detached, no garage, at most 2,000 sq ft, split heat pump vs. not). Counts are `TOTAL_BUILDINGS × share`. Buildings are drawn with `random.choices`, so an archetype can repeat. |
| Commercial draw | Always 4 buildings from SmallOffice, MediumOffice and Outpatient. Warehouse, Hospital and schools are commented out. |
| Load | Read each building's 15-minute file, multiply multifamily consumption by its unit count, sum to hourly. |
| Per run | Building list, residential and commercial hourly series, a cumulative table, type and square-footage summary. |
| Across runs | Compiled file, average profile, overview text. |
| "Perturbation" | One scalar per run from N(1, 0.1), applied to the whole run. Off in the committed version. It does not change a profile's shape. |

## 2. Defects reproduced

| # | Defect | Effect | Status |
|---|---|---|---|
| 1 | Selections CSV written before the `Run-N/` folder exists (added by `64eb260`). | `OSError`; no run completes. | Fixed in the refactor (`write_run_outputs` creates the folder); the trunk already passed the test. Test added. |
| 2 | `df.filter(like="Resstock Run ").mean()` without `axis=1`, assigned as a column. | "Average" columns in the hourly-average file are all NaN. | Gone with the refactor. |
| 3 | `comstock_run_summary` filters with `isin`, collapsing repeated draws. | Counts and square footage undercounted (4 drawn, 3 reported). | Summary code gone. `building_selections.csv` keeps one row per draw. |
| 4 | `math.ceil` on each category's float product. | 38 + 13 residential + 4 commercial = 55, not 50. Single-family splits drift the same way. | Fixed in the refactor (integer largest-remainder); the trunk already passed the test and also refuses fixed counts that exceed the total. Test added. |
| 5 | Summary averages `Count` over all runs but square footage only over runs where the type appears. | Inconsistent denominators. | Summary code gone. |
| 6 | `construct_neighborhood_commercial` assigns a local `INCLUDE_PUBLIC = False`; the overview writes the global `True`. | Overview misstates the setting. | Now `include_public` in the config. |
| 7 | "Run-N total" file is the cumulative table of runs 1 to N, rewritten every run. | Misleading content; quadratic I/O. | Fixed. |
| 8 | `Series.columns = [...]` and `Series.rename({...})` do nothing. | Names set only by positional overwrite at the end. | Fixed. Also removed the deprecated `rename(..., inplace=True)` in `outputs.py` (pandas warns; output unchanged). |
| 9 | A matplotlib plot per run, never closed. | 50 open figures. | Gone. |
| 10 | Stray cell draws commercial buildings and reads parquet files before seeding. | Wasted I/O; result discarded. | Gone. |
| 11 | Minor: `!= 1.0` float check, dead imports, a variable named `…SFAttached` that filters detached homes, unused `"None"` garage setting, `UPGRADE_NUM` as both `"0"` and `0`. | Cosmetic or latent. | Gone or moot. |

## 3. Defects that survived the refactor, now fixed

| Defect | Fix | Test |
|---|---|---|
| **Hour alignment** (launch plan D1). ResStock/ComStock stamp each 15-minute interval at its end (first row `00:15`, last `00:00` of the next year). A plain `resample("h").sum()` shifts every hour by one interval and returns 8,761 rows. | Owner-approved. `loader.align_interval_stamps` classifies every file: one full calendar year, evenly spaced, stamped at interval start (used as is) or at interval end (every stamp moved back one step). Anything else (partial year, gaps, irregular step, stamps off the interval grid) is refused with a message. Leap years give 8,784 hours. Building temperature columns follow the same rule. Each run records what it found (`results.time.interval_stamp_detected`, schema 1.4). | `tests/test_loader_timestamps.py` (the three former expected failures), `tests/test_interval_stamps.py`, `test_interval_ending_year_resamples_to_8760_aligned_hours`, `…_interval_starting_year_is_unchanged`, `…_conserves_energy` |
| **Silent union join.** `aggregate_profiles`, the 15-minute sums and the residential-plus-commercial sum used `add(fill_value=0)`, so profiles on different years or lengths combined without error. | New `aggregation.add_profiles` raises when indexes differ; used for hourly, 15-minute and donor sums. On equal indexes the result is exactly the old one. | `test_add_profiles_rejects_misaligned_years`, `test_aggregate_profiles_rejects_misaligned_buildings`, `…_15min_…`, `test_peak_15min_rejects_misaligned_sides` |
| **No length check.** Nothing verified that a run has 8,760 hourly values. | `validate_per_sample` warns when the length is not 8,760 or 8,784 (the loader already refuses partial-year files). | `test_per_sample_validation_flags_wrong_length`, `test_per_sample_validation_accepts_a_full_year` |
| **Missing multifamily unit count.** Treated as 1 unit with no message. | Logged once per building. Behavior is unchanged: it is still modeled as 1 unit. | `test_missing_mf_unit_count_is_logged_once` |

**Caveat on the alignment fix.** The end-stamp convention comes from NREL's published data layout and
from a run on real DC files on the source branch; it has not been checked on this trunk against the owner's
files. Start-stamped files load exactly as before. On end-stamped files hourly values move by 15 minutes and
the year has 8,760 hours instead of 8,761; total energy is conserved. Time-zone-aware stamps are judged on their
own clock; naive stamps are taken as they are (no zone is assumed). Weather files are used as stamped.

## 4. Still open

- **Multifamily units are copies.** Multiplying one unit's load by the unit count makes every unit
  identical, which overstates coincident peaks. An opt-in alternative now exists
  (`multifamily.mode: sampled`, see [`multifamily-unit-model.md`](./multifamily-unit-model.md));
  the default is still `copy` for parity.
- **ResStock sample weights are ignored** in the uniform draw, if the characteristics file carries them.
- **Single-family filter keys** `arealimit`, `garage`, `heatpump`, `electric_vehicle`, `solar_pv`: on this
  trunk they are refused loudly (the supported filters are `max_sqft`, `require_no_garage`, and attribute
  filters; adoption rates wait for scenario datasets, FR-ENG-12). `configs/scenarios/dc_mixed_adaptive.yaml`
  still carries them and is therefore refused until they are removed.
- **`derive_run_rng` adding `run_index` to a seed:** fixed on this trunk (every stream is a `SeedSequence` of
  seed, layer and run index).
- **The perturbation's end-use factors:** fixed on this trunk; they were accepted and never applied. Now each
  building's electric end uses are scaled by group and its total moves by exactly the change, in the hourly and
  15-minute series (engine-reference §9). Homes and commercial (ComStock) buildings are both scaled, each
  with its own table of end uses. Checked on five real DC ResStock and five real DC ComStock files. Not scaled:
  sampled multifamily buildings; the results count them.
- **A multifamily row with no unit count** is still modelled as one unit; it is now logged once per building.
