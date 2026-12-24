# Data licenses and attribution (draft, mostly unverified)

Nothing here has been checked against the source pages from this environment (no network in story 1.6). Every row is
`[verify]` until the owner or a later agent confirms it from the OEDI dataset pages.

| Source | Believed license | Attribution to carry | Status |
|---|---|---|---|
| NREL ResStock 2025 Release 1 (OEDI) | Creative Commons Attribution 4.0 (CC BY 4.0) | Credit NREL / U.S. DOE and the release name; indicate modifications (we aggregate and resample) | `[verify]` |
| NREL ComStock 2025 Release 3 (OEDI) | CC BY 4.0 | Same as above | `[verify]` |
| Building footprints (DC Open Data / OSM / Microsoft / Overture) | Differs by source (OSM is ODbL with share-alike) | Decided by the footprint spike (story 1.12) | `[verify]` |

Implications to confirm: whether derived load profiles shown publicly need the attribution line in the UI and exports;
whether redistributing raw Parquet is allowed (CC BY 4.0 would allow it with attribution, but the plan is not to
redistribute raw files). The catalog (`configs/datasets/catalog.yaml`) carries a `license` string per dataset.

## Outside figures used for checking (added 2026-12-24, story S1-6)

Used only to check the stock tables. The files are kept outside the repository and none is redistributed; the report
[`s1-6-outside-checks.md`](../validation/s1-6-outside-checks.md) quotes single figures. Addresses and checksums are there.

### US Energy Information Administration (EIA)

Retail electricity sales, natural gas deliveries, State Energy Data System, CBECS 2018 and RECS 2020 tables.

| License | Attribution to carry | Status |
|---|---|---|
| US government work, public domain. EIA's page says any of its data may be used and distributed | "Source: U.S. Energy Information Administration" with the publication date | Read on `https://www.eia.gov/about/copyrights_reuse.php`, 2026-12-24 |

### US Census Bureau

American Community Survey 5-year tables (2012-2016, 2015-2019, 2017-2021), County Business Patterns 2018, block
assignment and tract relationship files.

| License | Attribution to carry | Status |
|---|---|---|
| Believed to be public domain as a US government work | "Source: U.S. Census Bureau" with the survey name and years | `[verify]`: the bureau's terms page was outside the addresses this task could use |
