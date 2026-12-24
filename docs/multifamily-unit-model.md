# Multifamily unit model

## Why
A ResStock multifamily file is **one apartment**. The data dictionary (2025.1) defines `bldg_id` as
"the dwelling unit model ID", `in.units_represented` as always 1, and
`in.geometry_building_number_units_mf` as "the number of dwelling units in the multi-family building
where the dwelling unit is located". No field groups apartments into a physical building
([dictionary](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/resstock_amy2018_release_1/data_dictionary.tsv)).
Multiplying one apartment by the unit count (`mode: copy`) is right for expected energy but stacks
every unit's peak in the same hour. A research pass on 798 DC multifamily units (ResStock 2025.1,
one weather year, modeled data) estimated that overstates a building's peak about 2.1-2.4x and a
10-building neighborhood's about 1.8-2.0x. Those figures are from that analysis, not from this
repository's tests, and the underlying script was not kept.

## What `mode: sampled` does
1. The anchor apartment (the existing archetype draw) supplies the building's unit count N and its
   building-wide traits.
2. Donors are drawn from the scenario's already-filtered pool: N distinct apartments that share
   `match_on` columns with the anchor (default: height class, heating type and fuel, vintage).
   If fewer than `min_pool` apartments match, the last column is dropped, then the next, never the first.
   The loosest level is accepted if it has any candidate. Draws are without replacement unless the
   pool is smaller than N.
3. With `unit_mix` (bedroom count -> fraction), N is split by largest remainder and each bedroom
   group is drawn separately; a group with no candidates falls back to ignoring bedrooms.
4. The loader sums the donors' hourly profiles (strict index check, no unit multiplier).

Donor draws use their own random stream (`RNGBundle.donor`), so switching modes does not change
which buildings are drawn. `building_selections.csv` gains `n_donor_units`, `donor_ids` and
`donor_match_level` (0 = strictest; `len(match_on)` = bedrooms ignored).

## Config
```yaml
multifamily:
  mode: sampled            # copy (default) | sampled
  min_pool: 30
  match_on: [geometry_building_type_height, hvac_heating_type_and_fuel, vintage]
  unit_mix: {1: 0.3, 2: 0.5, 3: 0.2}   # optional; fractions must sum to 1
  anchor_weighting: building           # dwelling (default, uniform over apartments) | building
```
See `configs/scenarios/dc_multifamily_diverse.yaml`. Its `unit_mix` is a placeholder.

## Validation on real DC data (ResStock 2025.1, AMY2018, upgrade 0)
Run with `scripts/validate_multifamily_dc.py` on 112 low-rise (1-3 stories) apartments, 48 gas-furnace and 64 heat-pump,
downloaded from the OEDI bucket (metadata: `.../metadata_and_annual_results/by_state/full/parquet/state=DC/DC_upgrade0.parquet`;
timeseries: `.../timeseries_individual_buildings/by_state/upgrade=0/state=DC/<bldg_id>-0.parquet`, ~6 MB each).

- **Files are one apartment each.** All 799 DC multifamily rows have the identical `weight` (253.9); `bldg_id` is one dwelling unit.
- **Timestamps are end-stamped** (first 00:15, last 2019-01-01 00:00, 35,040 rows). The loader gives 8,760 hourly rows starting 2018-01-01 00:00, and rejects files whose convention is ambiguous, whose spacing is irregular, or (with `data.require_full_year`, default on) that are not one whole calendar year.
- **Diversity.** Mean peak of N random units / (N x mean unit peak), 300 draws:

| Pool | N=2 | N=5 | N=10 | N=24 |
|---|---|---|---|---|
| gas furnace (48 units) | 0.90 | 0.65 | 0.53 | 0.41 |
| heat pump (64 units) | 0.80 | 0.58 | 0.48 | 0.40 |
| both (112 units) | 0.81 | 0.59 | 0.47 | 0.37 |

- **24-unit building, gas-furnace pool** (copy: each of the 48 apartments x 24; sampled: 500 buildings through `draw_donors` and the loader):

| | mean peak kW | peak p10-p90 kW | mean load factor | mean annual MWh |
|---|---|---|---|---|
| copy | 97 | 36-157 | 0.18 | 114.6 |
| sampled | 40 | 35-46 | 0.33 | 114.7 |

Copying overstates the mean peak 2.4x and makes the peak 4.4x more variable (p90/p10) than sampling (1.3x), at the same energy (ratio 1.001).

Caveats: modeled data, one weather year, one state, low-rise only. Sampling 24 of a 48-unit pool without replacement
narrows the spread (finite-pool effect), so 1.3x understates the spread a larger pool would give. Nothing here
checks realism against metered buildings, and common-area load is absent in both modes.

## Limits
- **Unit mix is an input, not data.** ResStock gives each apartment's bedrooms but not the
  distribution within a building. Set it from local data.
- **Common areas are absent** (corridor lighting, elevators, central plant). Not modeled here.
- **Shared systems.** Buildings with `in.hvac_has_shared_system` other than `None` have part of their
  load outside the apartment files.
- **Independent donors share no envelope or equipment,** so sampled diversity is probably somewhat
  higher than real. Matching on heating type and vintage reduces this.
- **Anchor selection is size-biased unless `anchor_weighting: building`.** Rows are apartments, so a uniform draw
  picks large buildings in proportion to their unit count. On real DC data the mean building size in `mf_small` is 26.2 units
  as drawn versus 6.7 when each building is equally likely (`mf_mid` 83.5 vs 37.5). `building` weights each row by
  `weight / units`. The default stays `dwelling` (uniform) for parity with the original notebook; `dc_multifamily_diverse.yaml` uses `building`.
  It applies to both `copy` and `sampled` modes and changes total energy as well as peak.
- Unvalidated against metered multifamily data.
