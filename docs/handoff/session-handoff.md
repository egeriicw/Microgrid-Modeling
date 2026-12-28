# Session Handoff

**Written:** 2026-12-10, end of the session that audited the code, wrote the launch plan and ran Wave L1 and most of Wave L2.
**Next role:** Project Manager and Project Lead (see `CLAUDE.md`). Start the lead session on the top model.
**Operating plan:** `docs/launch-plan.md` (what to build, in which wave, and the owner decisions). The team rules in
`docs/agent-deployment-plan.md` sections 4 and 5 still bind; its schedule (section 6) is superseded.

## 0c. Reconciliation of three branches (2026-12-24, in progress)
The owner said "Resume and resolve against other projects", then "keep going until morning. Approve what you think I
want" (decision log, 2026-12-24). `claude/nice-cori-evszjp` is now the trunk: it fast-forwarded to the stage 1 branch
and is taking the features of `claude/software-methodology-plan-r9in8b` (OTHER) by port, not merge.
- **Merged and pushed:** census (ACS) and shapefile inputs, reviewed.
- **Also merged (each independently reviewed, except the API guard, which the lead read and re-ran):**
  - (Merged 2026-12-24) Engine port: lead ran 3,154 root tests, 949 API tests, lint, format, types on the merge.
  - (Merged 2026-12-24) Economics and battery dispatch port, and the API guard for sampled multifamily mode: lead
    ran 3,340 root tests, 1,052 API tests, lint, format, types on the merge. Nothing is left only in a worktree.
  - (Discarded) The lead also started its own S1-5 stock table and S1-4 review here. The stage 1 session had
    already done both with owner decisions, so those were stopped and are not to be merged.
- **(Merged 2026-12-28) End-use scaling** (owner-approved; independently reviewed; lead ran 3,447 root tests, 1,052
  API tests, lint, format, types, and the newest type checker on the merge). The run-seed change was not ported.
- **Open with the owner:** scale commercial buildings too (needs a grouping of commercial end uses)? re-centre the
  multiplier so its average is exactly 1? confirm the edit to `dc_mixed_adaptive.yaml`; bump `engine_version`?
- **Held:** the stage 1 branch is about 50 commits ahead (reference data, reports, hourly profiles). It merges
  cleanly apart from the record files, but five of its own review tests fail on purpose until fixed; merge it when
  they pass. The methodology branch fixed three defects on its own side on 2026-12-24 (already fixed here).
- Known gaps: `LoadResult.annual_kwh` (`src/microgrid/core/types.py`) assumes hourly data; `scripts/demo_chain_dc.py`
  has never been run; a group no home file has can still pass when no home is drawn (results show zero scaled).
- **Real data:** public NREL tables for DC and MD at `/home/user/microgrid-data` (outside the repo; re-download with
  the runbook), plus five real DC 15-minute building files in `qa-timeseries/`. They are end-stamped.
- **Lesson:** five Opus agents at once exhausted the five-hour usage allowance on 2026-12-24 and stopped all of them.
  Keep to three or four, and write this section before launching a wave.
- Web and API stay paused (three stories saved in `docs/handoff/wip/`).
## 0b. State at 2026-12-24 (end of the first build wave)

Branch `claude/intelligent-curie-nk1lb4`, 2,676 tests passing, ruff and mypy clean.

- Built, reviewed and merged: ontology (with `location_place`), import engine (two reviews), downloader with a completeness record, shipped ResStock and ComStock profiles, stock table and summaries (`python -m microgrid.stock`, two reviews; the fix pass itself has not had a further review), outside checks (`docs/validation/s1-6-outside-checks.md`, `scripts/outside_checks.py`).
- Data root for cloud sessions: `/home/user/microgrid-data` (NREL tables for DC, MD, PA, VA, OH; outside data under `outside/`, including `cleveland_tracts.csv`). It is not in the repository and is lost when the session's machine is reclaimed; rebuild with `docs/runbooks/download-nrel-data.md` and `scripts/outside_checks.py`'s source list.
- Test places: DC, Maryland, Philadelphia, Richmond, Alexandria, Cleveland.
- Waiting on the owner: replacement range method for ComStock totals; warnings for Richmond commercial counts and Pennsylvania hospitals; whether city home counts come from the census; the close/fair/loose match thresholds (stage 2).
- Not started: stock reports (S1-7), the time-stamp fix (approved), hourly profiles, stage 2 build. Stage 2 design draft: `docs/stage-2-design.md`. Screen drafts are on the owner's design canvas, not in the repository.
- Known gaps: `docs/reference/` documents were written from the code and their commands have not been run by the writer; the downloader's completeness record has only been tested against a fake store; ComStock tract codes mix 2010 and 2020 census years.

## 0a. Direction change (2026-12-23)
The owner asked to step back from the web app and build an underlying community energy model in four stages.
Read `docs/stage-1-design.md` (DRAFT, awaiting approval) before anything below. The launch plan is on hold. Working
branch: `claude/intelligent-curie-nk1lb4`, started from `claude/nice-cori-evszjp`. Stage 1 status and the corrections the real data forced are in sections 12 and 13 of that document (2026-12-24).
Real NREL tables for DC and MD are downloaded to a data root outside the repo (`/home/user/microgrid-data` in that cloud session; re-download with `python -m microgrid.datasets.oedi`).

## 0. Paused by the owner (2026-12-10)
The owner asked to pause. Everything merged is pushed. Three built-but-unmerged stories (L2-5, L2-6, L2-8) are saved
as patches with their status and to-do list in `docs/handoff/wip/README.md`: start there. The scientific tests (L2-7)
are merged. CI run 85 failed once at the browser-install step (package download, before any test ran); a re-run was
requested; check the latest run first.

## 1. Where we are
- Working branch `claude/nice-cori-evszjp` holds Waves L1 and L2 (so far) on top of `main`. **No pull request is open**; open one only
  when the owner asks.
- The project was idle from 2026-11-19 to 2026-12-10. The original Day 30 (2026-12-06) has passed. The owner asked on
  2026-12-10 for a plan to reach a deployable product "in a matter of days" and for a team to execute it.
- **Works today, on synthetic fixtures only:** sign in with a key, define a neighbourhood, run with live progress,
  results screen drawn from the engine's own figures (headline peak, energy, load factor with ranges; year,
  load-duration, seasonal, sector and building-type views), a list of past runs, CSV download buttons, a demo sign-in, and per-caller run limits. CI drives the real containers
  with a real browser (sign in, run, results, download).
- **Never done:** a run on the owner's real data; the stack on the owner's Mac.

## 2. Baseline (measured by the lead, 2026-12-10, integrated branch)
| Check | Result |
|---|---|
| Root tests | 1,479 passed, 4 expected failures after the L2-7 merge (builder's figure; lead ran the 31 new tests only). Before it: 1,449 passed, 26 skipped, 3 expected failures (end-of-interval time stamps, launch plan D1) |
| API tests (SQLite) | 949 passed, 10 skipped, 21 expected failures |
| Web | 599 passed, 1 skipped (698 with `QA_ENGINE_DOCS` set, measured before the last API merge); typecheck, lint, build clean |
| ruff / format / mypy (root and `api/`) | clean |
| GitHub CI on the working branch | check the latest run first thing; not confirmed at hand-off unless noted below |

## 3. Waiting on the owner (asked 2026-12-10, none answered yet)
Full wording in `docs/launch-plan.md` section 7.
1. Target: Mac only, or Mac then a private hosted link (spend and publishing need a yes).
2. Fix the end-of-interval time stamps (changes real-data numbers; recommended).
3. Calibration after launch, not before (recommended).
4. End-use scaling: refuse the setting until built (recommended; touches the owner's scenario files).
5. Multifamily "one unit times unit count": keep and disclose for launch (recommended).
6. **Mac step, the critical path:** run `docs/runbooks/inspect-my-data.md` and paste the report, or approve attaching
   the Mac to a session.
8. (Only if hosting) one shared demo key shares one run limit: per-person keys or per-address limits?
7. Add `rule: legacy_window` to both files in `configs/scenarios/` so the default convergence rule can change
   (recommended; the lead edits them only with permission).
Older, still open: PRs 2 to 8 (close as superseded?); gross/net mixing policy; run-folder retention; licence and name.

## 4. Next, in order (rest of Wave L2, launch plan section 6)
Done in L2 (see `docs/sprints/wave-L2-progress.md`): download buttons; worker cache check; demo role; real-browser
test in CI; results schema 1.3; run limits; placeholder-secret refusal; `GET /meta`; neighbourhood in `GET /runs`.
Still to do, needs no decision:
1. Show the schema 1.3 fields (15-minute peak, coincidence factor, representative cases, composition summary) on the
   results screen and in the CSV. Web reads the caveat from `GET /meta` and the runs list uses `neighbourhood`.
2. Replay test on Postgres that pins category order in the stored snapshot.
3. Scientific tests (PRD section 8): conservation, known answer, convergence.
4. Small hardening: `permissions: contents: read` in the CI workflow and actions pinned by commit; queued runs never
   expire (expiry belongs in `worker.reap_stale_runs`); Redis password before any hosting.
5. UX review of the results and runs screens.
Needs a decision first: the D1 time-stamp fix (2), end-use scaling (4), default rule (7).
Then Wave L3 (real data on the Mac) and L4 (security pass, guide, hosting pack if approved, release).
**Tell the owner:** an existing `deploy/.env` needs `MICROGRID_ALLOW_PLACEHOLDER_SECRETS=true` or `make up` stops
(top of `docs/runbooks/local-stack.md`).

## 5. How this session worked (keep doing; lessons)
- Loop per story as before: builder in a worktree → independent `qa-engineer` not given the builder's summary,
  working in the builder's worktree with a write scope of new test files only → one fix brief back to the same
  builder with `SendMessage` → lead re-runs every check, reads the diff, commits tests then code in the worktree,
  merges with `--no-ff`, pushes.
- **Every review found something the builder's tests missed**, and one thing the lead's own full-diff read missed
  (the loader handed out the cached time-stamp index). Do not skip the independent review for critical work.
- QA writing failing tests that the builder must turn green, without editing them, worked well. Gated QA suites that
  the builder cannot run (here `QA_ENGINE_DOCS`) must be run by the lead at integration.
- Four agents at once held within the usage allowance for this wave.
- The shared scratchpad is shared between agents: tell each to use its own uniquely named sub-folder.
- A shell command that prints a worktree path can move the lead's working directory there; use absolute paths.
- Run the API suite as well as the root suite before every push that touches `deploy/` (a stale API test reached CI once).
- Worktrees are local and are lost with the container. Everything from this wave is merged and pushed.

## 6. Read in this order
`CLAUDE.md` → this file → `docs/launch-plan.md` → `docs/sprints/wave-L2-progress.md` → top rows of
`docs/decision-log.md` → `docs/agent-deployment-plan.md` sections 4 and 5 → `docs/PRD.md` only for the FR IDs in play.
