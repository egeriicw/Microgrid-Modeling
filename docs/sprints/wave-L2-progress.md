# Wave L2 Progress: take-away results, demo, hardening (2026-12-10)

Plan: `docs/launch-plan.md`. Same session as Wave L1. Builders and reviewers on Opus; the lead read the critical diffs.

| Story | Rating | Outcome | Review | Lead's own check |
|---|---|---|---|---|
| L2-1 Results additions (schema 1.3) | Critical | Merged. 15-minute peak, coincidence factor, representative cases, composition summary, definitions, time conventions. No existing number changed | QA known-answer suites; two fixes (the document claimed an interval stamp it had not verified, now `interval_stamp_assumed`; a NaN could reach the JSON) | Diff read; all suites re-run; web fed real 1.3 documents (698 passed) |
| L2-2 Download buttons | Standard | Merged | QA: focus lost after a retry and a non-CSV 200 saved as a file, both fixed | Checks re-run |
| L2-3 Demo role, locked images, browser test in CI | Standard | Merged | Security review, then the CI smoke job on the real containers (no separate QA pass) | Root tests only before the push; CI then caught a stale API test, fixed in the next commit |
| L2-4 API hardening | Critical | Merged. Run limits per caller, placeholder-secret refusal, value-free settings errors, worker start-up check, `GET /meta`, neighbourhood in `GET /runs`, migration 0005 | QA found a blocker (API keys echoed in start-up validation errors) and four more (Retry-After boundary, SQLite busy answered 500, missing indexes, one bidi character); all fixed. 8 concurrent creates on a throwaway Postgres 16: exactly 2 succeed | `quotas.py` and the run-creation diff read in full; all API checks re-run |

## Measured on the integrated branch (lead, 2026-12-10)
Root: 1,449 passed, 26 skipped, 3 expected failures. API: 949 passed, 10 skipped, 21 expected failures. Web: 599
passed, 1 skipped (the gated engine-document suite was last run before the L2-4 merge: 698 passed). Lint, format,
types, build clean; API description in sync. CI run 84 (commit b46cfaf, before L2-4): success, including the
real-browser test. The CI result for the L2-4 merge is recorded in the handoff if known.

## Not done in L2
Schema 1.3 fields on screen and in the CSV; web use of `GET /meta` and `neighbourhood`; Postgres replay test for
category order; scientific tests; CI workflow permissions; UX review.

## Findings to carry forward
- One shared demo key shares one run limit (owner decision 8, hosting only).
- Queued runs never expire; with limits, a stuck queue blocks a caller until an admin cancels.
- Redis has no password; CI actions are pinned by tag, not commit; no `permissions:` block in the workflow.
- Root and API lock files differ in pandas and pyarrow patch versions.
- The lite compose stack cannot run jobs.

## Not verified
Real data; the Mac and arm64 images (the pinned database image in particular); the CSV in a spreadsheet program;
run limits on the stack's own Postgres 17; memory under the real worker.

## Deviations
See the decision log: lead test edits without a second QA pass; L2-3 merged without an independent QA pass.
