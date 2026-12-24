# Branch handoff: `claude/software-methodology-plan-r9in8b`

Built from an October base; being ported by hand onto `claude/nice-cori-evszjp`. **Do not add commits under
`src/microgrid/community_load/synthetic/` here without checking that branch first.** Tip at time of writing: `fb8bcfd` plus docs.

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

## Defects confirmed on this branch (reproduced 2026-12-24; NOT fixed here, to avoid more porting)
1. **Alignment rule** (`loader.resample_to_hourly`) only compares the first two stamps. A start-stamped file missing its first row is shifted
   back a step (8,760 rows, wrongly labelled); a partial end-stamped year is accepted (240 hours from 10 days); an end-stamped *hourly*
   file (first stamp 01:00) is not aligned. A real fix should validate the full expected span (35,040 / 8,760 rows) and detect convention
   from the whole index.
2. **`'None'` text in `in.geometry_building_number_units_mf`.** Real DC metadata stores the literal string `'None'` for non-multifamily rows.
   `composition.sample_buildings` does `float(match[0])` and raises `ValueError` for any single-family category on real data
   (`dc_mixed_adaptive.yaml` would crash). `building_draw_probabilities` already tolerates it (`to_numeric(errors="coerce")`). My real-data
   checks only exercised multifamily categories, so this was not caught.
3. **Sampled mode, bedroom fallback can repeat an apartment.** In `multifamily.draw_donors`, a bedroom group with no candidates falls back to
   ignoring bedrooms and may draw units already chosen by earlier groups (reproduced: donors `(5, 6, 4, 6, 5, 1)` for 6 units from a 6-unit pool).
4. **Default `match_on` is too strict for DC.** No group matching height, heating type and vintage reaches `min_pool` 30, so real runs always
   relax (observed `match_level` 1). Not a bug; the default needs rethinking, or a smaller `min_pool`.

## Decisions to review when porting
- Defaults kept at legacy behaviour for parity (`copy`, `dwelling`); corrected methods are opt-in.
- `heatpump`, `electric_vehicle`, `solar_pv` single-family keys are undefined and ignored (warned).
- Economics ships no real tariff or cost data; demo numbers are illustrative.
- Run-seed change alters all results for a fixed seed.

## Not done / needs the owner
Real DC footprint layer; `CENSUS_API_KEY` for the live Census check; real tariff and cost data; metered data to validate sampled
multifamily load and PV; PVWatts comparison (NREL host blocked here); the PRD `[OPEN]` items.
