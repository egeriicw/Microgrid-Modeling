# Stage 1 end-to-end QC

Commit `a773f33`, clean clone, 2026-12-28. Reviewer saw none of the build. Nothing was fixed or committed.
All paths below are relative to the clone. `$D` is a fresh data root.

## Verdict: yes, with conditions
The arithmetic is right and the tools refuse bad data. Fix F1 before a report on a new state is shown to anyone; F2 to F4
before calling stage 1 finished. The rest can follow.

## Findings
| No. | Severity | Finding | Shown by |
|---|---|---|---|
| F1 | High | Delaware's commercial figures are not believable and the report does not say so. ComStock has 26% of commercial electricity sales (68% expected) and 9% of gas (48% expected); 78 million ft2 is 81 ft2 per resident, against 192 to 312 in MD, PA, VA and OH. The summary prints "1,130 (1,110 to 1,170)" unmarked, and section 2 says "No warning is on file". With the EIA files the 26% is in a table, with no sentence on it; without them nothing shows it. Not our import: NREL's own state file gives the same totals. Maryland, at 54%, has a warning. The cause is that warnings are written by hand for five states | `python -m microgrid.reports stock --state DE --census-vintage 2015-2019 --data-root $D --out de.md` |
| F2 | Medium | A sound model is refused for rounding: ComStock 89792 (large office, 4.97 GWh of gas), one hour of 8,760 over the allowance by 0.000005 kWh. Delaware's commercial profiles can never be complete, and the check fails even with `--refused comstock:89792`, because "the download is recorded as complete" still fails. It is 0.055% of the state's commercial electricity | `python -m microgrid.profiles --product comstock --release 2025_release_3 --weather amy2018 --state DE --data-root $D` |
| F3 | Medium | After a killed download, running it again as the runbook says ends with "done" and `--verify` says OK, but the summary refuses the state while the killed run's hidden `.part` file is under an hour old. Ctrl-C is clean; kill -9 and SIGTERM are not | Kill, rerun, then `python -m microgrid.stock ...` |
| F4 | Medium | `scripts/check_nrel_profiles.py` does not look at the manifest. It printed ALL CHECKS PASSED, exit 0, with 8 bytes of the homes table overwritten, with a whole county file missing, and with every weight multiplied by 1.3. On a truncated table or a half-finished download it ends in a stack trace. `--verify`, the summary and the report do catch all of these | Damage a copy of `$D`, run the script |
| F5 | Medium | The summary command shows no data warnings: Richmond's 14,148 buildings and Maryland's totals print without theirs. The homes printout never says that the figures are modelled | `python -m microgrid.stock --product comstock --release 2025_release_3 --weather amy2018 --state VA --county 51760` |
| F6 | Medium | No document says how to run the summary command. `stock-ranges.md` names it once; options came from `--help` | |
| F7 | Low | README does not mention stage 1 and says 944 tests (there are 3,317). `docs/README.md` lists none of the stock report, hourly profile, reference data or range pages | |
| F8 | Low | Only Cleveland's tract list can be made by a tool, so a new city needs its own list by hand | `reference-data.md` |
| F9 | Low | For a state not examined, the report says totals and sales "do not match" in five others, but not the direction or size (homes' electricity 12 to 22% high). "Strata" in section 7 is not defined | de.md |
| F10 | Low | Messages without the remedy: "changed since download", unreadable manifest; a wrong state in the summary says "download first" | |

## Commands, following the runbooks (Delaware)
| Step | As written? | Time |
|---|---|---|
| Install (`uv sync --extra dev`, cache warm) | yes | 1 s |
| List, download, verify homes (8.5 MB) | yes | 2, 3, 1 s |
| List, download, verify commercial (18.8 MB) | yes | 1, 4, 1 s |
| Mapping-profile check | yes, all passed | 2 s |
| Six summaries and county 10003 | command not documented (F6) | about 1 s each |
| State report | first stopped for a census file, message named file and address; then worked | 4 s |
| Report for New Castle County, after adding a place | yes | not timed |
| Hourly, Kent County homes (279 models, 1.7 GB) | yes | 38 s |
| Hourly, Kent County commercial (642 models, 0.9 GB) | yes | 52 s |
| Hourly check, county 10001 | yes, all passed | 17 s |

No code change was needed for Delaware. Homes: 435,445 by NREL, 433,195 by the census (+0.5%). Census and EIA files were
copied from the existing data root, not downloaded; the addresses in the messages were not tried.

## Recomputation
Own pandas code from raw parquet, DE and DC, both products, by use, fuel and vintage: 1,092 figures, largest relative
difference 3e-14. Own resampling of homes' electricity agrees with the tool's range within 0.3%. ComStock's ranges were not
reproduced: my simpler resampling does not hold floor area fixed, so it is no test of them.
Hourly, six DE models refetched: every hour equals the store within 0.000002 kWh; annual electricity within 1.14 kWh.

## Tests
Full suite with coverage: 3,284 passed, 29 skipped, 4 expected failures, 8 min 26 s.
Coverage: ontology 99%, stock 99%, reference 99%, reports 98%, mapping 97%, profiles 96%, datasets 94%. Least covered:
`catalog_fill.py` 75%, `mapping/values.py` 79%, `profiles/__main__.py` 84%.

- Skips: 23 need the API package (engine and API agreement is therefore not tested here), 2 because root ignores
  permissions, 1 needs a case-insensitive disk, 3 are parameter combinations that do not apply. None hides a stage 1 fault.
- Expected failures: 3 say the old engine's loader puts 15 minutes of each hour in the wrong hour (D1); 1 is an ignored
  setting (D3). Neither is in stage 1's code, but the engine must not read raw NREL files until D1 is mended.
- Isolation: 1,771 stage 1 tests passed with no network and the real data root hidden, and again in reverse order.

58 faults, one at a time, against each package's own tests: 48 caught, 10 not. Two of the ten change no stored figure
(range check fast path; other uses from the unzeroed total). The eight real gaps:
1. a store file replaced by one of the same size
2. disk check without the raw files under way
3. "too many requests" (429) not retried
4. profile version hard-coded in provenance
5. sign ignored in the left-out share
6. end-use check 1,000 times looser
7. a state's longitude wrong
8. a state's Eastern-time flag wrong

`new-tests/test_qa_stage1_e2e.py` catches all eight (22 pass) and has 5 tests that fail now, for F2, F3 and F4.

## Robustness
One clear line and no stack trace for: wrong state, missing root, missing vintage, unknown place or county, damaged table,
census, EIA, hourly or manifest file, read-only folder, output inside the data root. Two annual downloads at once both
finished and verified; a second hourly run is refused; a killed hourly run resumed. Highland County, VA (8 home models)
gives figures marked "no range: fewer than 30 models". The exceptions are F3 and F4.

## Not tested
macOS; a full disk; the census and EIA addresses; places by city in a new state; whether the ranges are right (earlier
reviews did); the web app and API; why Delaware is low.
