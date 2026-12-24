# Branch handoff: `claude/software-methodology-plan-r9in8b`

Built from an October base; being ported by hand onto `claude/nice-cori-evszjp`. **Do not add commits under
`src/microgrid/community_load/synthetic/` here without checking that branch first.** Tip: `fb8bcfd` plus the three defect fixes and docs (see git log).

## What this branch contains (newest last)
| Area | Files | Notes |
|---|---|---|
| Package layout, `extends` configs | `src/microgrid/**`, `configs/scenarios/*` | `microgrid` hierarchy; baseline + overlays; baseline restored to 50 buildings |
| Notebook-review fixes | `synthetic/{loader,aggregation,validation,composition,outputs}.py`, `docs/original-notebook-review.md` | end-stamp alignment, strict index adds, once-per-building missing-units warning |
| Footprints, ACS | `geo/{shapefile_reader,selection,acs}.py`, `community_load/{acs_inputs,neighborhood_overlay}.py`, `cli.py` | already ported by the other branch (shapefile, ACS) |
| Multifamily | `synthetic/multifamily.py`, `config.py`, `composition.py`, `loader.py`, `rng.py` | `mode: sampled`; `anchor_weighting: building`; donor RNG stream |
| End-use perturbation | `synthetic/perturbation.py`, `ensemble.py`, `loader.py` | electric end-use columns only; total moves by the exact change (x unit count); sampled MF skips |
| Seeds | `synthetic/rng.py` (65c93e8) | `SeedSequence([draw, run_index])`; **changes every existing result for a fixed seed** |
| Config strictness | `synthetic/config.py` | `arealimit`/`garage:false` mapped; unknown keys warn; `method`/`mode` typos are errors |
| DER, dispatch, economics | `der/*`, `dispatch/battery_lp.py`, `economics/*` | rooftop PV (pvlib), placeholder battery, LP battery, tariff bills, cash flows |
| Real-data scripts | `scripts/validate_multifamily_dc.py`, `scripts/demo_chain_dc.py` | need the DC files described in `docs/multifamily-unit-model.md` |

## Defects from the peer review (reproduced 2026-12-24; items 1-3 FIXED on this branch, tests in `tests/test_defect_fixes.py`)
1. **Alignment rule** (`loader.resample_to_hourly`): FIXED. The convention is now decided from the first AND last stamps together
   (start-stamped = first 00:00 and last one step before midnight; end-stamped = first one step after midnight and last at midnight).
   Anything else raises (a start-stamped file missing its first row, data that stops mid-day). Spacing must be uniform, so a gap or
   duplicate raises instead of becoming a zero. Hourly end-stamped files are now aligned. `data.require_full_year` (default **true**)
   rejects any file that is not one whole calendar year (8,760 or 8,784 hours); partial data is still accepted when it is switched off.
   Checked: all 113 real DC files pass the strict check.
2. **`'None'` text in the units column**: FIXED. One shared parser, `loader.parse_unit_count`, returns None for `'None'`, blanks, NaN,
   non-numbers and counts below 1; used by `sample_buildings`, `_get_unit_multiplier` and `building_draw_probabilities`.
   Single-family categories no longer crash on real metadata.
3. **Bedroom fallback repeating an apartment**: FIXED. `draw_donors` now excludes apartments already taken by earlier groups and
   repeats only when no unused apartment is left; forced repeats are spread evenly (always a least-used one), not random.
4. **Default `match_on` too strict for DC**: NOT a bug, not changed. No group matching height, heating type and vintage reaches
   `min_pool` 30, so real runs relax (observed `match_level` 1). The default needs rethinking, or a smaller `min_pool`.

Test configs set `data.require_full_year: false` in `tests/conftest.py` because the fixtures hold short series.

## Decisions to review when porting
- Defaults kept at legacy behaviour for parity (`copy`, `dwelling`); corrected methods are opt-in.
- `heatpump`, `electric_vehicle`, `solar_pv` single-family keys are undefined and ignored (warned).
- Economics ships no real tariff or cost data; demo numbers are illustrative.
- Run-seed change alters all results for a fixed seed.

## Not done / needs the owner
Real DC footprint layer; `CENSUS_API_KEY` for the live Census check; real tariff and cost data; metered data to validate sampled
multifamily load and PV; PVWatts comparison (NREL host blocked here); the PRD `[OPEN]` items.
