# Work in progress saved at the pause (2026-12-10)

The owner asked to pause. These patches hold three stories that were built but **not reviewed to the end and not
merged**. Each applies cleanly on commit `1d024d5` of `claude/nice-cori-evszjp` (`git apply docs/handoff/wip/<file>`).
Delete this folder once the stories are merged.

| Patch | Story | State |
|---|---|---|
| `l2-5-web-results-fields.patch` | L2-5: results screen shows the schema 1.3 fields; caveat from `GET /meta`; runs list uses `neighbourhood` | Builder reported 631 web tests passing (752 with `QA_ENGINE_DOCS`); **lead has not re-run**. UX review done (findings below). QA review stopped part-way |
| `l2-5-qa-tests-unfinished.patch` | Reviewer's tests for L2-5 | Unfinished; some may fail by design or be incomplete. Treat as a starting point, re-run the review |
| `l2-6-api-csv-expiry.patch` | L2-6: CSV header carries the 1.3 facts; category-order test; queued runs expire after `MICROGRID_QUEUED_RUN_TIMEOUT_S` | Builder reported 988 API tests passing (1,001 on a local PostgreSQL 16); **lead has not re-run**. QA review stopped part-way |
| `l2-6-qa-tests-unfinished.patch` | Reviewer's tests for L2-6 | Unfinished, as above |
| `l2-8-ci-redis.patch` | L2-8: CI least privilege, actions pinned by commit (lead verified the four commits), Redis password, timeout pass-through | Not reviewed. **Merge after L2-6** (needs its setting). Docker not run |

## To finish each
- **L2-6, open design question:** expiry counts from when the run was requested, so a healthy run behind a long queue
  could be stopped. Lead's intended rule: do not expire a queued run while any run started or progressed within the
  timeout. Also: expiry only runs where the reaper runs (inside the worker), so a dead worker expires nothing.
- **L2-8 needs these test edits at integration:** `tests/test_deploy_compose.py` `published >= 4` becomes `>= 3`
  (Redis has no host port); add `"MICROGRID_QUEUED_RUN_TIMEOUT_S"` to `FULL_STACK_ONLY` in
  `tests/test_deploy_data_settings.py`; `api/tests/test_qa_w1_deploy.py` line 65 expects
  `redis://:dev-only-redis-password-change-me@redis:6379/0`. Runbook: an existing `deploy/.env` needs
  `REDIS_PASSWORD=dev-only-redis-password-change-me`; remove the `REDIS_PORT` mention. Consider making the API's
  placeholder check cover the Redis password.
- **L2-5, UX findings to fix before launch:** `peak_kw` field name shown in the representative-case rule; "What was
  simulated" table clipped at phone width with no cue; P10/P50/P90 not explained where first used; coincidence factor
  needs a plain "closer to 1 means everyone peaks together" line; "run" used for both the job and a simulated
  neighbourhood, and case numbers count from 0. Smaller: bold "No description recorded" row title, download buttons
  mid-page, "dirichlet" shown to the reader, card title wrapping. Builder also noted: the screen would fail on
  zoned time stamps; caveat wording lives in three places.

## Commercial end-use scaling (2026-12-30): built, reviewed, NOT merged
`commercial-end-use-scaling.patch` (two commits, tests then code; made with `git format-patch` on top of trunk
commit `5a50673`). The owner approved scaling commercial buildings on 2026-12-30; the grouping table of commercial
end uses (`COMMERCIAL_END_USE_COLUMN_GROUPS` in `end_uses.py`) still needs the owner's confirmation, and the owner
has been asked whether commercial buildings should get their own spread values. Independent review: "merge after
fixes", fixes done; lead ran 3,517 root tests, lint, format, types in the worktree. To merge once confirmed:
`git am docs/handoff/wip/commercial-end-use-scaling.patch` on a branch from `5a50673`, merge into the trunk (the
stage 1 merge `0484aa4` came after; no overlap expected), run every check including the API suite, then write the
CHANGELOG **[numbers change]** entry, decision-log row and traceability row, and delete this patch.
