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
```
See `configs/scenarios/dc_multifamily_diverse.yaml`. Its `unit_mix` is a placeholder.

## Limits
- **Unit mix is an input, not data.** ResStock gives each apartment's bedrooms but not the
  distribution within a building. Set it from local data.
- **Common areas are absent** (corridor lighting, elevators, central plant). Not modeled here.
- **Shared systems.** Buildings with `in.hvac_has_shared_system` other than `None` have part of their
  load outside the apartment files.
- **Independent donors share no envelope or equipment,** so sampled diversity is probably somewhat
  higher than real. Matching on heating type and vintage reduces this.
- **Anchor selection is size-biased.** Rows are apartments, so large buildings are over-drawn when
  rows are treated as buildings. Not changed here (weighting by 1/N would fix it).
- Unvalidated against metered multifamily data.
