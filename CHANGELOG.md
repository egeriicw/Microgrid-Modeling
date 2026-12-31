# Changelog

Format: [Keep a Changelog](https://keepachangelog.com). Versions follow SemVer. Entries that change numeric output are
marked **[numbers change]**.

## [Unreleased]

### Changed (engine: end-use scaling of commercial buildings, owner-approved 2026-12-30, grouping confirmed 2026-12-31)
- **[numbers change]** With `perturbation.end_use_factors` on, commercial (ComStock) buildings are now scaled too: interior and exterior lighting as lighting; interior equipment as plug loads; cooling, heating, fans, pumps, heat rejection and heat recovery as heating and cooling; water systems as hot water. Refrigeration and district energy are not scaled. Results change wherever commercial buildings are present and the factors are on (`configs/scenarios/dc_mixed_adaptive.yaml` is such a scenario). Unchanged with the factors off; homes-only numbers are unchanged.
- With the factors on, a home or commercial file whose electric end uses do not add up to its total within 0.1%, or whose end-use columns mix spellings, is refused.
- Caution: each building gets one factor per group, so a single large commercial building does not average out and can dominate the spread. The same unsourced spread values apply to homes and commercial buildings; the range is a sensitivity range, not calibrated uncertainty (`docs/engine-reference.md`).

### Changed (engine: end-use scaling, owner-approved 2026-12-28)
- **[numbers change]** `perturbation.end_use_factors` is now applied (launch plan D3; before, it was accepted and did nothing). For each home in each variation, the electric end-use columns of the configured groups (lighting, plug loads, heating and cooling, hot water) are multiplied by a random factor and the home's total moves by the same amount, in the hourly and 15-minute series. Results change only when the factors are switched on; `configs/scenarios/dc_mixed_adaptive.yaml` has them on.
- Commercial buildings and distinct-apartment multifamily buildings are not scaled; the results count them (`results.end_use_factors`, results schema 1.5).
- The factor's average is slightly above 1 (exp(sigma squared / 2)): stated per group in the results. The spread values are unsourced assumptions: a sensitivity setting, not calibrated uncertainty (`docs/engine-reference.md`).
- A scenario file that builds on another can remove an inherited group with `<group>: null`.
- Known limit: `engine_version` is still 0.1.0 although these results differ from earlier ones for the same settings and seed.

### Added (economics and battery dispatch, ported from the methodology branch, 2026-12-24)
- Electricity bills from an hourly or 15-minute load under a tariff with time-of-use rates, demand charges, fixed charges and export credit; cash flows, net present value and payback; bill-minimising battery dispatch (`docs/economics.md`). No real tariff or cost ships; every example is illustrative. The battery result assumes perfect foresight, so it overstates achievable savings, and says so on the result.
- A battery beside another energy asset in one study is refused for now (it would be dispatched against the load before that asset).
- New dependency: scipy.

### Security (API, 2026-12-24)
- The distinct-apartment multifamily mode and `extends` are refused in any config submitted to the API, and in stored runs before the worker executes them.

### Changed (engine, ported from the methodology branch, 2026-12-24)
- **[numbers change]** Building files stamped at interval END (as real ResStock files are: first stamp 00:15 on 1 January, last stamp midnight on the next 1 January) are now relabelled by interval start. A year is 8,760 hours, not 8,761; annual energy is unchanged; hourly peaks move (five real DC files: between -3% and +8%). Start-stamped data, including every test fixture, gives the same numbers as before.
- **[numbers change]** A building file that is not one full, evenly spaced calendar year is refused instead of being used; profiles on different time indexes are never joined silently.
- A file whose step is not 15 minutes gives hourly results only (no 15-minute peak).
- Results schema 1.4: `results.time.interval_stamp_detected`, `interval_stamp_alignment`, `results.multifamily`.
- `configs/scenarios/`: follows the methodology branch. `dc_multifamily_baseline_2.yaml` is replaced by `dc_mixed_adaptive.yaml`, edited so the strict engine accepts it (`max_sqft`, `require_no_garage`; three adoption filters that no code read are removed).

### Added (engine, 2026-12-24)
- Scenario files can build on another with `extends`.
- `multifamily.mode: sampled` draws distinct apartments for an apartment building instead of one unit times the unit count; `multifamily.anchor_weighting`. Default stays `copy`, so results are unchanged unless switched on (`docs/multifamily-unit-model.md`).
- Census (ACS) housing import and shapefile building footprints (`docs/acs-import.md`). New dependencies: pyproj, pyshp.

### Added and fixed (stage 1, stories S1-9 to S1-16, 2026-12-28)
No figure or range of the seven stock reports changed. Reviews: `docs/validation/s1-fix-passes-review-2.md`,
`s1-end-to-end-qc.md`, `s1-10-viewer-review.md`, `s1-final-round-review.md`, and `docs/security/s1-security-review.md`.
- Added: hourly energy in the ontology; saved stock tables (`--save-table`, `--table`); summaries by county, city, microdata area or tract (S1-9).
- Added: read-only results pages, `python -m microgrid.reports site` and `serve` (S1-10, S1-14; `docs/runbooks/view-stage-1-results.md`).
- Added: data warnings and marks in `python -m microgrid.stock`; tract lists for any census place (S1-13).
- Added: `whole_counties` in `outside/places.yaml`; `normal_ratios` in `warnings.yaml`; notes on ranges by county; `[state warning]` on state totals that include a county with a known problem (S1-16).
- Changed: **a place whose name and area do not belong together is refused** (S1-11, S1-16). A place such as "Fairfax, VA" with a county code must be renamed or say `whole_counties: true`.
- Changed: energy per ft2 is marked in Pennsylvania's health care row, and gas per ft2 in Maryland (S1-16).
- Changed: **results are not written into a git repository** without `--allow-in-repository`; the folder `private/` is ignored by git (S1-15).
- Changed: a saved table is refused if its rows or its description were changed. Tables saved earlier must be made again (S1-15, S1-16).
- Fixed: a killed download no longer blocks its state; the import check refuses damaged or unfinished data (S1-12). A sound large building is no longer refused for rounding (S1-13). Clock limits of 5 and 30 minutes for hourly files (S1-11).
- Security: size limits before files are read, links and redirects to other hosts refused, CSV and terminal output made harmless, CI installs from the lock file (S1-15, S1-16).

### Added (stage 1: building stock layer, 2026-12-24 to 2026-12-27)
Summary, commands and known limits: `docs/stage-1-closeout.md`.
- Stock table and weighted summaries with sampling ranges, `python -m microgrid.stock` (`docs/reference/stock-ranges.md`). Commercial ranges redraw models within NREL's allocation and hold floor area fixed.
- City or town concept `location_place` (homes only).
- Reference data: census home counts, places and census tracts, utility sales, coverage benchmark, data warnings (`docs/reference/reference-data.md`).
- Building stock report for a place or state, `python -m microgrid.reports stock`, with warnings beside figures and NREL's totals against utility sales (`docs/runbooks/make-a-stock-report.md`).
- Hourly energy per modelled building, `python -m microgrid.profiles`, and `scripts/check_hourly_profiles.py` (`docs/reference/hourly-profiles.md`).
- Outside checks of the stock tables, `scripts/outside_checks.py` (`docs/validation/s1-6-outside-checks.md`).

### Known limits (stage 1)
- Home electricity is 12 to 22% above 2018 utility sales; commercial totals cover only part of the stock; warnings for Richmond, Pennsylvania and Maryland; commercial hourly load peaks too early. Full list in `docs/stage-1-closeout.md`.

- Ontology version 1: one common vocabulary of building concepts, with a strict loader (`docs/reference/ontology.md`).
- Import engine with mapping profiles: loads CSV or Parquet into the ontology and returns an import report (`docs/reference/mapping-profiles.md`).
- NREL downloader: baseline ResStock and ComStock tables for one state, with a manifest and verification (`docs/runbooks/download-nrel-data.md`).
- Shipped mapping profiles for ResStock 2025 Release 1 and ComStock 2025 Release 3, and a script to check them against real tables.
- Map selection trial (spike: a throwaway experiment, not part of the app): `docs/research/map-selection-spike.md`.

### Decided, not yet implemented (owner, 2026-11-19)
- Convergence: `prd_default` becomes the default rule when convergence is on. **[numbers change]** for adaptive runs that name no rule, once implemented. Waiting on the owner: both files in `configs/scenarios/` use the old rule's settings without naming a rule and would be refused.

### Added (Wave L2, 2026-12-10)
- Web: download buttons on the results screen (hourly and 15-minute CSV).
- Engine: results schema 1.3 adds the 15-minute peak, coincidence factor, representative cases, a composition summary, definitions and time conventions. No existing number changed.
- API: per-caller run limits (HTTP 429 with a plain reason; `MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT`, `MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY`); `GET /api/v1/meta`; `GET /runs` items carry a short neighbourhood description; database migration 0005 (indexes).
- Deploy: demo sign-in works out of the box (`deploy/demo-compositions.yaml`); a real-browser test against the running containers in CI; images built from the lock file and pinned.
### Changed (Wave L2)
- **Action needed on an existing install:** the app refuses to start on the template's example secrets unless `MICROGRID_ALLOW_PLACEHOLDER_SECRETS=true` is in `deploy/.env` (see the top of `docs/runbooks/local-stack.md`).
- Settings errors no longer print the offending value (an API key could appear in a start-up error before).
- The worker checks `MICROGRID_LOADER_CACHE_MB` at start instead of failing the first run.

### Added (Wave L1, 2026-12-10)
- API: `GET /api/v1/runs/{id}/download?resolution=hourly|15min`: CSV of the stored load profiles with a metadata header (run, versions, seeds, composition, data used, weather year, caveat). Responses are gzip-compressed on request.
- Web: results screen drawn from the engine's own figures (headline peak, annual energy and load factor with their P10 to P90 range; load-duration, seasonal and building-type views); "My runs" page.
- Engine: `MICROGRID_LOADER_CACHE_MB` bounds the building cache (default 512, 0 turns it off); `loader.check_cache_setting()`; fixture option for end-of-interval time stamps.
### Changed
- Engine: the loader reads only time stamps and total electricity from each building file and no longer shares cached objects with callers. No number changed (results documents byte-identical on fixtures).
- Engine: fixed-count runs report convergence as "not checked" (`converged: null`, was `true`). Results schema 1.2. No load number changed.
- Engine: refuses fixed counts above `total_buildings`, all-fixed counts that do not equal it, and counts that are not whole numbers (a text `total_buildings` such as "4" was silently accepted before); a config built in code is validated like a dict; a run with no categories is refused up front. A demo-compositions file with bad counts now stops the API at start-up instead of failing per request.
### Known, not fixed
- Real ResStock files stamp each interval at its end; the engine sums by clock hour and so shifts 15 minutes of load between hours and produces 8,761 hours. Pinned by strict expected-failure tests (`tests/test_loader_timestamps.py`); the fix changes real-data numbers and waits for the owner. (2026-12-28: the owner approved the fix on 2026-12-24 and it is recorded as done by another session on branch `claude/nice-cori-evszjp`; it is not in this branch and not verified here.)
- (2026-11-19) Cut from the MVP: map viewer, admin console screen. Deferred: characteristics table in the database, meter entity, public live demo, compact profile library.

### Added (Wave 1 batch 2, 2026-11-19)
- API: `GET /api/v1/me`, `GET /api/v1/building-types`; `POST /runs` accepts `composition`; run detail `data_files`; `/ready` `checks.data_files`; settings `MICROGRID_RESSTOCK_CHARS_FILE`, `MICROGRID_COMSTOCK_CHARS_FILE`, `MICROGRID_TEMPERATURE_*`.
- Web: composition form on the real API, plain-language run and results screens, data-used panel, temperature overlay, per-field errors.
- Deploy: settings pass-through, `deploy/check-env.sh`, custom composition run in the CI smoke test.
### Changed
- Every run is checked at creation for count rules and empty building pools (422 instead of a late worker failure). All API responses are `Cache-Control: no-store`.

### Added (Wave 1 batch 1, 2026-11-19)
- API: exposed-attribute configuration (`/api/v1/exposed-attributes/...`: active, versions, activate, preview), stored and versioned (migration 0004); `filter_selections` on `POST /runs`; run detail shows effective filters, selections and pool sizes.
- Engine: temperature series on results (results schema 1.1), `weather` module interface, `ensemble.building_profiles` (per-building load, verified against run totals).
- Web: typed client generated from `api/openapi.json`, real API by default, API-key sign-in, seeds and "replay with same seeds", honest convergence wording, mock-mode banner.
- Deploy: real Celery worker and web image in Docker Compose; `compose-smoke` CI job runs a fixture job end to end.
### Changed
- `POST /runs` refuses raw column-level attribute filters for every role. Request bodies over 1 MiB are refused (413). Validation errors no longer echo the input.
### Fixed
- Results documents and run detail no longer expose server folder paths. Compose now passes `MICROGRID_API_KEYS` (the stack could not start without it). An older `deploy/.env` needs an `API_KEYS` line: see `docs/runbooks/local-stack.md`.

### Changed (Wave 0, 2026-11-17)
- CI: `api` job (ruff, mypy, migrate an empty Postgres 16 to head, pytest with coverage against Postgres) and `web` job
  (Node 22: typecheck, lint, test, build) are enabled and blocking; the API image build no longer uses continue-on-error.
- Agent roles: model, write scope and first step set per role; `ux-reviewer` and `records-keeper` added.
- Docs: v1 specs moved to `docs/archive/` (`v1-*`); README and docs index rewritten; traceability matrix corrected from evidence.
- Added `docs/agent-deployment-plan.md` (operating plan) and `.claude/settings.json` (allowlist of read-only and test commands).

### Added (Sprint 2 batch A, 2026-11-11)
- HTTP run API (`/api/v1/runs` create/list/detail/events SSE/cancel/results, demo compositions), bearer API-key roles, run ownership (migration 0003), stuck-run reaper, `api/openapi.json` export with staleness test, server-side output dir and size caps.
- Engine: `convergence.rule: prd_default` (opt-in), results model schema 1.0 with 15-minute envelopes, load-duration and seasonal arrays; `ProgressEvent.convergence`.
- Web app `web/` (React shell, composition form, run screen, results charts) against a mock API.
- Changed: stricter convergence/ensemble validation; `to_dict()` now includes `schema_version`, `convergence`, `results`. No **[numbers change]** for fixed runs (verified byte-identical).

### Added (Batch 2, 2026-11-11)
- Celery worker (`microgrid_api.worker`), run service layer, DB cancel flag, `/ready` Redis check, migration 0002.
- Attribute filters (eight operators, pool preview with warnings), exposed-attribute list, `filters.use` permission flag, dataset-id resolution (`resolve_dataset_paths`), `config_to_dict`.
- `scripts/inspect_dataset.py` (read-only report on real data), `scripts/catalog_fill.py`, `microgrid.datasets.pathsafety`.
- Lite Docker stack (`make lite-up/lite-down/lite-nuke`), `deploy/preflight.sh` fail-closed disk guard, `make disk-plan`.
- Chart spike (story 1.12): `web/spikes/echarts-35k/`, `docs/research/echarts-spike.md` (ECharts confirmed with settings; 27 vitest tests).
- Research notes: `docs/research/footprint-sources-dc.md`, `docs/research/hosting-options.md` (unverified).

### Changed (Batch 2)
- **`RunResult.config_snapshot` changed shape**: it is now the `config_from_dict` shape (so it can be replayed); the API only reads `composition.total_buildings`.
- Dataset ids and filter values are stricter (padded ids, NaN/inf bounds rejected). A lone dataset id that disagrees with `data.upgrade`/`data.state` is refused.
- `catalog_fill` records a content hash of the dataset's files (no mtimes). Old file-hash values are not comparable.
- `scripts/inspect_dataset.py --hash` now requires `--out`; a corrupt sampled parquet is a per-file ERROR note, not an abort.
- No entry in this batch changes numeric results (verified byte-identical).

### Fixed (Batch 2)
- Worker: terminal run states can no longer be overwritten by late writes; cancel no longer races the worker claim.
- Preflight disk guard failed open on leading-zero or huge values; now fails closed.
- Inspector could write a report inside the data folder via a differently capitalised path on macOS (identity check).

### Added (Wave A, 2026-11-11)
- `run_scenario` facade with typed `ProgressEvent`s, `RunCancelled`, `RunResult.to_dict()`, `config_from_dict`; observer hooks on `run_ensemble`. No numbers change.
- Golden determinism test, replay test and full-ensemble seed-robustness test running on a generated synthetic dataset.
- `microgrid.datasets` (dataset identity, catalog, safe manifest tooling, characteristics dictionary), `scripts/data_manifest.py`, synthetic fixture generator.
- `api/` service skeleton (`/api/v1/health`, `/ready` with db and schema checks, fail-loud settings, CORS, Alembic migrations packaged with `python -m microgrid_api.db.migrate`, SQLAlchemy spine models).
- Local Docker Compose stack definition (db with PostGIS+TimescaleDB, redis, migrate, api, worker placeholder, web placeholder), runbook, compose static checks in CI.

### Fixed (Wave A)
- `RunCancelled` can be pickled (needed by queue workers).
- Manifest writes could overwrite a data file through a symlinked temporary name; filesystem errors now exit 2 with a clear message.
- API settings no longer silently fall back to SQLite or print credentials embedded in connection URLs.

### Added
- **Building-type registry (FR-ENG-1).** Building types are now data (`community_load/building_types.yaml`):
  single-family detached and attached, multifamily small/mid/large, private commercial, community-scale warehouse,
  school and hospital. `civic` is listed but inactive until its ComStock mapping is decided. A type is added by adding
  an entry (`BuildingTypeRegistry.extended` in code), with no engine change; `with_default_filters` supplies sampling
  filters for categories the scenario file does not define.
- GIS: new use classes `residential_sfa` (townhouse, row house, semi-detached) and `warehouse`; `Structure.subtype`
  keeps the normalised raw label so schools, hospitals and civic buildings can be told apart. `warehouse` used to be
  lumped with `industrial`; factories and manufacturing stay unmodeled.
- **Strict configuration (FR-ENG-3).** Unknown keys at any level of a scenario YAML now raise a single error that lists
  every problem with its path and a "did you mean" hint. Enumerations, counts, fractions and percentiles are
  validated.

### Removed / rejected
- Keys that older configs carried but the engine never applied are now **rejected with a message**: `arealimit`,
  `garage`, `heatpump`, `electric_vehicle`, `solar_pv`. The shipped scenario YAMLs have them commented out; behavior
  is unchanged (the engine ignored them before).

### Fixed
- **[numbers may change] `require_data_complete` now works (owner decision 2026-11-07).** It was parsed but never applied.
  With the default `true`, only buildings with `completed_status == "Success"` and `applicability == true` are
  sampled. If your characteristics files contain only successful, applicable buildings, nothing changes. A missing
  column is an error, not a silent skip. Column meanings are to be confirmed against the release data dictionary.
- `scenario.name` / `description` given as a YAML list are now normalised to a string.

### Changed
- `categorize` and `scenario_for_neighborhood` take a registry instead of `CategoryRules`. Single-family structures are
  now modeled (previously reported as unmodeled).
- **[numbers change] RNG derivation (FR-ENG-4).** Per-run random streams are now built with
  `numpy.random.SeedSequence` as a pure function of (seed, layer, run index). The old scheme drew a value from the root
  generator and added the run index, which depended on call order and could collide across neighbouring seeds. The same
  fixed seeds now produce different (statistically equivalent) neighborhoods than before. Not a methodology change.
- Seeds are random by default: `rng.*_seed` may be omitted (None) and fresh values are drawn and recorded in
  `EnsembleResult.seeds`; supply the recorded seeds to replay a run exactly.
- Packaging: build backend added, runtime dependencies reduced, Python floor 3.12, single version source.
- CI: lint, format (ruff) and mypy now block; engine tests run on the installed package with coverage.
