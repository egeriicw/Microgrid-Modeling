# Multifamily unit model

Ported from the methodology-plan branch onto the trunk engine (`src/microgrid/community_load/synthetic/`).
Differences from that branch are listed under "What this trunk does differently".

## Why
A ResStock multifamily file is **one apartment**. The data dictionary (2025.1) defines `bldg_id` as
"the dwelling unit model ID", `in.units_represented` as always 1, and
`in.geometry_building_number_units_mf` as "the number of dwelling units in the multi-family building
where the dwelling unit is located". No field groups apartments into a physical building
([dictionary](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/resstock_amy2018_release_1/data_dictionary.tsv)) [verify].
Multiplying one apartment by the unit count (`mode: copy`) is right for expected energy but stacks
every unit's peak in the same hour. A research pass on 798 DC multifamily units (ResStock 2025.1,
one weather year, modeled data) estimated that overstates a building's peak about 2.1-2.4x and a
10-building neighborhood's about 1.8-2.0x. Those figures are from that analysis, not from this
repository's tests, and the underlying script was not kept.

## What `mode: sampled` does
1. The anchor apartment (the existing archetype draw) supplies the building's unit count N and its
   building-wide traits. Only ResStock multifamily buildings with N of 2 or more get donors; N must be a
   whole number (a fractional unit count is refused).
2. Donors are drawn from the scenario's already-filtered pool for that category: N apartments that share
   the `match_on` columns with the anchor (default: height class, heating type and fuel, vintage).
   If fewer than `min_pool` apartments match, the last column is dropped, then the next, never the first.
   The loosest level is accepted if it has any candidate. Draws are without replacement unless the
   pool is smaller than N. An anchor whose value in a column is missing matches only apartments whose
   value is also missing. **The anchor apartment may or may not be among its own donors**: it is in the
   candidate pool like any other apartment and is drawn only if the random draw picks it.
3. With `unit_mix` (bedroom count -> fraction), N is split by largest remainder and each bedroom
   group is drawn separately; a group with no candidates falls back to ignoring bedrooms. Apartments
   already taken by an earlier group of the same building are excluded, so donors are distinct whenever
   enough candidates remain; only a group whose candidates (minus those taken) are fewer than its count is
   drawn with replacement.
4. The loader sums the donors' 15-minute profiles (each read through the bounded loader cache), then
   sums to hourly. No unit multiplier is applied. Donors must have exactly the same time stamps after the
   loader's per-file interval-stamp alignment; otherwise the run fails, naming the donor.

**Match levels** (`donor_match_level`, worst over the building's bedroom groups): `k` = 0 .. `len(match_on)` - 1
means the last `k` columns were dropped and at least `min_pool` candidates remained (only 0 is "strictest");
`len(match_on)` means the loosest level (first column only) was used although it had fewer than `min_pool`
candidates; `len(match_on)` + 1 means a bedroom group had no candidate and was drawn ignoring bedrooms.

**Text metadata.** Real ResStock 2025 metadata stores `in.geometry_building_number_units_mf` as text, with the
literal `'None'` on non-multifamily rows, and `in.bedrooms` as text `'1'`..`'5'`. The engine reads digit text as
numbers and treats `'None'`, empty text and NaN as "no unit count"; any other text fails loudly naming the building.
(The characteristics Excel file read by `pd.read_excel` already turns `'None'` into NaN.)

**Anchor weighting** (`multifamily.anchor_weighting`, both modes, ported from the source branch's 48a70b5):
`dwelling` (default, the original uniform draw over rows) or `building` (each row weighted by `weight / units`,
so each real building is equally likely). `building` needs a positive `weight` for every row (the source branch
counted a missing weight as 1; here it is an error). It changes total energy as well as peak.

Donor draws use their own random stream (`RNGBundle.donor`, layer 3 of the archetype seed), so switching
modes does not change which buildings are drawn, and the composition, archetype and perturbation streams
are untouched. Copy mode (the default) gives byte-identical numbers to the engine before this option existed.

### Outputs
- `building_selections.csv` gains `n_donor_units`, `donor_ids` (`;`-separated) and `donor_match_level`
  (0 = strictest) in sampled mode only; copy-mode files keep their five columns.
- The results document (schema 1.4) has `results.multifamily`: `mode`, `n_buildings_with_donors`,
  `max_donor_match_level` (null when no building had donors) and, in sampled mode only,
  `n_buildings_by_match_level` (level, as text, -> number of buildings) and `n_buildings_with_repeated_donors`.
  `config_snapshot.multifamily` appears only when the section differs from the defaults (sampled mode, or
  `anchor_weighting: building`). In sampled mode the coincidence-factor `definitions` say a multifamily building is the sum of
  its distinct units.

## Config
```yaml
multifamily:
  mode: sampled            # copy (default) | sampled
  min_pool: 30
  match_on: [geometry_building_type_height, hvac_heating_type_and_fuel, vintage]  # "in." prefix optional
  unit_mix: {1: 0.3, 2: 0.5, 3: 0.2}   # optional; fractions positive and summing to 1
  anchor_weighting: building           # dwelling (default) | building; allowed in copy mode too
```
See `configs/scenarios/dc_multifamily_diverse.yaml`. Its `unit_mix` is a placeholder.

## What this trunk does differently from the source branch
All so that nothing is silently ignored:
- `match_on`, `min_pool` and `unit_mix` are refused in copy mode (they would be ignored); unknown or misspelled
  keys in `multifamily` are refused, as everywhere in the config.
- A `match_on` column missing from the characteristics table is an error, checked before the first run (the
  source branch skipped the column). A `unit_mix` without an `in.bedrooms` column is an error (it was ignored).
- A missing anchor value matches missing values only (the source branch dropped that column for the anchor).
- A fractional unit count is refused in sampled mode (the source branch rounded it).
- The donor stream is a `SeedSequence` layer of the archetype seed, like the trunk's other streams.
- Donor profiles go through the trunk's bounded two-column cache; the source branch's separate unbounded hourly
  cache was not ported.
- Bedroom groups exclude apartments already taken; the loosest level below `min_pool` and the bedroom fallback
  each have their own match level (above).
- Only 15-minute files give a 15-minute series; a building whose file has another step gives hourly figures only.

## What the defaults do on the real DC table
An independent review on the real DC ResStock 2025.1 metadata (799 multifamily units), confirmed here: no group
matching on all three default `match_on` columns reaches `min_pool` 30 (the largest has 17), so vintage is always
dropped; 43% of units (346) are in a height-and-heating group under 30 as well, so they also drop heating type. The
largest DC building has 326 units; with the default matching its pool is far smaller, so it is drawn with
replacement. A probe through the sampler with the diverse overlay (40 buildings per category, its placeholder
unit mix) drew 108 of 120 multifamily buildings at the below-`min_pool` loosest level and 55 with repeated donors.

## Validation on real DC data (ResStock 2025.1, AMY2018, upgrade 0)
Run on the source branch with `scripts/validate_multifamily_dc.py` on 112 low-rise (1-3 stories) apartments,
48 gas-furnace and 64 heat-pump, downloaded from the OEDI bucket (metadata:
`.../metadata_and_annual_results/by_state/full/parquet/state=DC/DC_upgrade0.parquet`; timeseries:
`.../timeseries_individual_buildings/by_state/upgrade=0/state=DC/<bldg_id>-0.parquet`, ~6 MB each).
**Not re-run on this trunk** (no real data in the cloud); re-run on the owner's machine to confirm.

- **Files are one apartment each.** All 799 DC multifamily rows have the identical `weight` (253.9); `bldg_id` is one dwelling unit.
- **Timestamps are end-stamped** (first 00:15, last 2019-01-01 00:00, 35,040 rows). This trunk's loader detects that per
  file and relabels each interval by its start, giving 8,760 hourly rows starting 2018-01-01 00:00 (owner-approved fix of
  launch plan D1).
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
- **Anchor selection is size-biased unless `anchor_weighting: building`.** Rows are apartments, so a uniform
  draw picks large buildings in proportion to their unit count. The default stays `dwelling` for parity;
  `dc_multifamily_diverse.yaml` uses `building`.
- Unvalidated against metered multifamily data.
