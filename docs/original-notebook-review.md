# Review of the original notebook

**Subject:** `notebooks/community_microgrid_load_profiles.ipynb` at commit `c1a2e5c`, the last
state before the SNLG package refactor (the repository's root commit, `78d9d5e`, holds only
scaffolding). **Method:** read all 20 cells, then reproduce each suspected defect with a minimal
pandas example. The notebook itself could not be run because the ResStock/ComStock data is not in
the repository. Regression tests for every item are in `tests/test_original_notebook_regressions.py`.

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
| 1 | Selections CSV written before the `Run-N/` folder exists (added by `64eb260`). | `OSError`; no run completes. | Fixed in the refactor (`write_run_outputs` creates the folder). Test added. |
| 2 | `df.filter(like="Resstock Run ").mean()` without `axis=1`, assigned as a column. | "Average" columns in the hourly-average file are all NaN. | Gone with the refactor. |
| 3 | `comstock_run_summary` filters with `isin`, collapsing repeated draws. | Counts and square footage undercounted (4 drawn, 3 reported). | Summary code gone. `building_selections.csv` keeps one row per draw. |
| 4 | `math.ceil` on each category's float product. | 38 + 13 residential + 4 commercial = 55, not 50. Single-family splits drift the same way. | Fixed in the refactor (integer largest-remainder). Test added. |
| 5 | Summary averages `Count` over all runs but square footage only over runs where the type appears. | Inconsistent denominators. | Summary code gone. |
| 6 | `construct_neighborhood_commercial` assigns a local `INCLUDE_PUBLIC = False`; the overview writes the global `True`. | Overview misstates the setting. | Now `include_public` in the config. |
| 7 | "Run-N total" file is the cumulative table of runs 1 to N, rewritten every run. | Misleading content; quadratic I/O. | Fixed. |
| 8 | `Series.columns = [...]` and `Series.rename({...})` do nothing. | Names set only by positional overwrite at the end. | Fixed. Also removed deprecated `rename(..., inplace=True)` in `outputs.py`. |
| 9 | A matplotlib plot per run, never closed. | 50 open figures. | Gone. |
| 10 | Stray cell draws commercial buildings and reads parquet files before seeding. | Wasted I/O; result discarded. | Gone. |
| 11 | Minor: `!= 1.0` float check, dead imports, a variable named `…SFAttached` that filters detached homes, unused `"None"` garage setting, `UPGRADE_NUM` as both `"0"` and `0`. | Cosmetic or latent. | Gone or moot. |

## 3. Defects that survived the refactor, now fixed

| Defect | Fix | Test |
|---|---|---|
| **Hour alignment.** ResStock/ComStock stamp each 15-minute interval at its end (first row `00:15`, last `00:00` of the next year). A plain `resample("h").sum()` shifts every hour by one interval and returns 8,761 rows. | `loader.resample_to_hourly` detects end-stamped data (first stamp is one step after midnight) and relabels intervals by their start, giving 8,760 aligned hours. Start-stamped data is untouched. | `test_interval_ending_year_resamples_to_8760_aligned_hours`, `…_interval_starting_year_is_unchanged`, `…_conserves_energy` |
| **Silent union join.** `aggregate_profiles` and the residential-plus-commercial sum used `add(fill_value=0)`, so profiles on different years or lengths combined without error. | New `aggregation.add_profiles` raises when indexes differ. | `test_add_profiles_rejects_misaligned_years`, `test_aggregate_profiles_rejects_misaligned_buildings` |
| **No length check.** Nothing verified that a run has 8,760 hourly values. | `validate_per_sample` warns when the length is not 8,760 or 8,784. | `test_per_sample_validation_flags_wrong_length` |
| **Missing multifamily unit count.** Treated as 1 unit with no message. | Logged once per building. Behavior is unchanged: it is still modeled as 1 unit. | `test_missing_mf_unit_count_is_logged_once` |

**Caveat on the alignment fix.** The end-stamp convention comes from NREL's published data layout,
but no parquet file was available here, so it is not confirmed against your files. If your files are
start-stamped, the code changes nothing. If they are end-stamped, hourly values move by 15 minutes.
Total energy is conserved either way.

## 4. Status of the remaining items

- **Multifamily units are copies.** Opt-in alternative: `multifamily.mode: sampled`
  ([`multifamily-unit-model.md`](./multifamily-unit-model.md)); validated on real DC data. Default is still `copy` for parity.
- **Large buildings were over-drawn** (ResStock rows are apartments). Opt-in fix: `multifamily.anchor_weighting: building`.
  Default stays `dwelling` for parity.
- **Run seeds** were `draw + run_index`; now a `SeedSequence` over both. Collisions were possible but very unlikely
  (~1e-5 over 300 runs); the change alters random draws for any fixed seed.
- **End-use perturbation** was never wired into the ensemble, and `apply_end_use_factors` would have produced a wrong total on
  real files (it scaled fuel columns and rebuilt the total from every float column). Now: only
  `out.electricity.<end_use>.energy_consumption..kwh` columns are scaled, the total moves by exactly the change
  (times the unit count for multifamily), and it runs in the ensemble. Checked on a real DC file: +764.3 kWh expected, +764.3 actual.
  Sampled multifamily buildings skip it (their distinct real apartments already carry unit-to-unit variability); the log says so.
- **Config keys.** `arealimit` now maps to `max_sqft` and `garage: false` to `require_no_garage`, so
  `dc_mixed_adaptive.yaml`'s single-family categories are restricted to 2,000 sqft or less with no garage (this changes that scenario's results).
  `heatpump`, `electric_vehicle` and `solar_pv` have no defined meaning (shares? filters? probabilities?) and are still not applied, but are
  now reported in `ResidentialFilterConfig.ignored` and logged as warnings. Unknown top-level or `multifamily` keys warn, and a typo in
  `composition.method` or `ensemble.mode` is an error instead of silently falling through.
- **Still open:** ResStock sample weights are ignored in the default uniform draw (DC's are all identical, so no effect there; other
  states differ; `anchor_weighting: building` does use them), and the meaning of `heatpump`, `electric_vehicle`, `solar_pv` needs the owner to define.
