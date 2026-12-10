# Wave L1 Progress: honest engine, take-away results (2026-12-10)

Plan: `docs/launch-plan.md`. One session. Builders and reviewers on Opus; the lead read the engine diffs in full.

| Story | Rating | Outcome | Review | Lead's own check |
|---|---|---|---|---|
| L1-1 ENG-COUNTS | Standard | Merged. Engine refuses fixed counts above the total, all-fixed counts not equal to it, non-whole counts; configs built in code are validated | QA: merge after fixes; 11 mutants all caught; engine and API rule agree on 23 cases except the deliberate empty-list case | Full diff read; all checks re-run |
| L1-2b ENG-CONV, "not checked" | Critical | Merged. Fixed runs write `converged: null`; results schema 1.2 | QA reproduced "no number changed" on 11 configs | Full diff read |
| L1-2a ENG-CONV, default rule | Critical | **Not applied.** Owner's two scenario files would be refused | n/a | Decision 7 in the launch plan |
| L1-3 Loader memory | Critical | Merged. Two-column reads, bounded cache, no shared objects. Builder measured peak memory 1,065 MB to 340 MB on a widened fixture | QA found a blocker (returned profiles shared the cached time-stamp index); fixed; byte-identical on 7 configs | Lead's first read missed the blocker. Lead re-ran its own before/after hashes on 4 configs after the fix: identical |
| L1-4 End-stamp tests | Standard | Merged. Three strict expected failures state the target; behaviour unchanged | QA confirmed the tests reject plausible wrong fixes | n/a |
| L1-5 CSV download | Standard | Merged | QA: 5 defects (failure after the 200 was sent, column-name collisions, non-finite values, bidi characters, `None` text), all fixed; 31 of 34 mutants caught by the builder, the rest by QA's tests | Router diff read; checks re-run |
| L1-6 Results screen, My runs | Standard | Merged | QA fed real engine documents through the screen: every number matched; 4 wrong statements fixed (range wording for small runs, adaptive run described as fixed, zone-less times, NaN on hover); all 20 mutants caught | Screenshot viewed; engine-document suite run on the integrated branch |

## Measured on the integrated branch (lead, 2026-12-10)
Root: 1,351 passed, 26 skipped (parity tests that need the API package; they pass under `uv run --project api`), 3
expected failures (end-of-interval time stamps). API: 774 passed, 7 skipped, 28 expected failures. Web: 615 passed
with `QA_ENGINE_DOCS` set. Lint, format, types, build clean.

## Findings to carry forward
- Category order in a stored snapshot decides the numbers. Safe today (plain JSON column keeps order `[verify]` on a
  live Postgres); pin with a replay test on Postgres in L2.
- The worker reports a bad `MICROGRID_LOADER_CACHE_MB` as a data-read failure; call `loader.check_cache_setting()`
  at worker start (L2) and mention the variable in `deploy/`.
- The results document states no time zone and no interval convention; the CSV says "not stated". Add both to the
  document with the D1 fix.
- The caveat text now exists in the API and the web; the web should read it from the API.
- `GET /runs` has no neighbourhood description; the runs list makes one detail call per row.
- Headline peak is the highest hourly average; the 15-minute view can exceed it (D6).

## Not verified
Real data; the Mac; a real browser against the real API for the new screens; the CSV in a spreadsheet program;
memory under the real worker; Postgres for this wave's API tests.

## Deviations
The lead edited four tests at integration without a second QA pass (see decision log). `dataviz` skill was not
available to the frontend builder.
