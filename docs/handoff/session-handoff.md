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
- **(Merged 2026-12-30) Stage 1 branch** up to its commit `3aa6515` (S1-16): lead ran 4,665 root tests, 1,052 API
  tests, lint, format, types on the merge. CI now installs the locked versions. The methodology branch fixed three
  defects on its own side on 2026-12-24 (already fixed here).
- **(Merged 2026-12-31) End-use scaling of commercial buildings** (owner confirmed the grouping; independently
  reviewed). Open with the owner: separate spread values for commercial buildings; re-centring the multiplier;
  bumping `engine_version`; the edit to `dc_mixed_adaptive.yaml`. With factors on, files whose end uses do not add
  up to the total are refused: unchecked on the owner's local data.
- Known gaps: `LoadResult.annual_kwh` (`src/microgrid/core/types.py`) assumes hourly data; `scripts/demo_chain_dc.py`
  has never been run; a group no home file has can still pass when no home is drawn (results show zero scaled).
- **Real data:** public NREL tables for DC and MD at `/home/user/microgrid-data` (outside the repo; re-download with
  the runbook), plus five real DC 15-minute building files in `qa-timeseries/`. They are end-stamped.
- **Lesson:** five Opus agents at once exhausted the five-hour usage allowance on 2026-12-24 and stopped all of them.
  Keep to three or four, and write this section before launching a wave.
- Web and API stay paused (three stories saved in `docs/handoff/wip/`).

## 0b. State at 2026-12-28 (stage 1 close-out, after S1-16)

Branch `claude/intelligent-curie-nk1lb4`; S1-16 is committed and merged. Checked after S1-16: 3,894 tests passed, none failed, 29 skipped, 4 expected failures;
ruff, format and mypy clean. Section 0a below is history (stage 1 has since been approved and built).

- **Owner's instruction (2026-12-28, decision log):** finish stage 1 before any stage 2 build. Stage 2 stays on hold; its
  design (`docs/stage-2-design.md`, third draft, reviewed twice) awaits the owner's decisions.
- **Stage 1:** S1-1 to S1-16 built. What it does, commands, limits: `docs/stage-1-closeout.md`. Review status of each
  package: `docs/stage-1-design.md` section 13.
- **Reviews of 2026-12-28:** second review of the fixes (7 defects, fixed in S1-11), end-to-end check on Delaware (10 findings, fixed in
  S1-11 to S1-13 but for Delaware's missing warning and `README.md`), viewer (13, fixed in S1-14), security (11, fixed in S1-15 and S1-16; what a
  digest or a size check cannot prove is stated), final review (8, fixed in S1-16). No wrong figure was found in a report or a page.
  S1-15 and S1-16 have had no review.
- **Open with the owner:**

  1. **An automatic warning when a state's commercial total is far below utility sales?** Warnings are written by hand, for
     Maryland, Pennsylvania and Virginia. Delaware shows the gap: ComStock covers 26% of commercial electricity sales
     against 68% expected, and its report has no warning.
  2. **Raise the negative-trace limit from 1 to 2 kWh a year, and fetch the three Cuyahoga homes** it now refuses?
  3. **Commit the seven stock reports** to the repository?
  4. **Update `CLAUDE.md`:** public data may be downloaded in cloud sessions, and the stage 1 packages listed. A proposed text
     is ready; it has not been applied.
  5. **Ranges for the hourly peaks: now, or in stage 2?** The pages say that there are none.
  6. **Homes by county: print the narrower range in a breakdown?** That changes the method. For now a note points to `--county`.

  The proposed text for item 4 lies outside the repository, in the scratch folder of the session that wrote it
  (`s1-11/CLAUDE.md.proposed.patch`). It is lost with that machine.
- **Data root for cloud sessions:** `/home/user/microgrid-data` (NREL tables for DC, MD, PA, VA, OH; outside data under
  `outside/`; hourly profiles under `hourly/` for DC, Philadelphia, Richmond, Alexandria, Cuyahoga). Not in the
  repository; lost when the machine is reclaimed. Rebuild with the two download runbooks and the source list in
  `docs/validation/s1-6-outside-checks.md` section 10.
- **Test places:** DC, Maryland, Philadelphia, Richmond, Alexandria, Cuyahoga County and Cleveland.
- **Results** go outside the repository, or into `private/` with `--allow-in-repository`.
- **Time-stamp fix (launch plan D1):** done by another session on `claude/nice-cori-evszjp`, not here. This machine's
  copy of that branch (`8365545`, 2026-12-10) does not contain it, so it is not verified. That branch is also recorded
  as holding shapefile footprints, an ACS import, tariffs, cash flows and dispatch: merge it before touching
  `community_load/synthetic`, `geo`, `economics` or `dispatch`. Its ACS import overlaps `reference.housing_units`.
- **Settled by the lead:** two reviewers' tests that contradicted S1-16 were narrowed (design, section 13). Open: Richmond's gas per ft2 is unmarked although only electricity was compared there, as in Maryland; the owner has been asked.
- **Next:** the owner's answers above; then the stage 2 decisions.
- **Known gaps:** ComStock tract codes mix 2010 and 2020 census years; utility-sales ratios are for whole states only; two
  cities in one county are not told apart; file locks were not tried on network drives, nor any of it on macOS.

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
