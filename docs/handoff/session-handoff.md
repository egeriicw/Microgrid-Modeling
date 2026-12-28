# Session Handoff

**Written:** 2026-12-10, end of the session that audited the code, wrote the launch plan and ran Wave L1 and most of Wave L2.
**Next role:** Project Manager and Project Lead (see `CLAUDE.md`). Start the lead session on the top model.
**Operating plan:** `docs/launch-plan.md` (what to build, in which wave, and the owner decisions). The team rules in
`docs/agent-deployment-plan.md` sections 4 and 5 still bind; its schedule (section 6) is superseded.

## 0b. State at 2026-12-28 (stage 1 close-out)

Branch `claude/intelligent-curie-nk1lb4`. This section was checked at `2d6fd5e`: 3,284 tests passed, 29 skipped,
4 expected failures; ruff, format and mypy clean. It replaces the 2026-12-24 and 2026-12-27 notes, and section 0a below
is history (stage 1 has since been approved and built).

- **Owner's instruction (2026-12-28, decision log):** finish stage 1 before any stage 2 build. The stage 2 design
  (`docs/stage-2-design.md`, third draft, reviewed twice) is on hold awaiting the owner's decisions.
- **Stage 1:** all work packages built and merged. What it does, commands and limits: `docs/stage-1-closeout.md`. Review
  status of each package: `docs/stage-1-design.md` section 13.
- **Reviews pending:** fix passes of the stock table, ranges (S1-5c), report (S1-7c), hourly profiles (S1-8b) and the
  second import fix have had no further review; S1-4b, S1-6 and S1-7b have had none.
- **Open with the owner:** trace limit 2 kWh for three Cuyahoga homes; whether to correct ComStock's early commercial
  peak; borrowed weather and Central-time models (accept and state, or shift); narrowing ComStock heating-fuel ranges;
  whether the ontology gets an `hourly_energy` family. (The ComStock range method, warnings and census home counts,
  listed here before, are decided.)
- **Data root for cloud sessions:** `/home/user/microgrid-data` (NREL tables for DC, MD, PA, VA, OH; outside data under
  `outside/`; hourly profiles under `hourly/` for DC, Philadelphia, Richmond, Alexandria, Cuyahoga). Not in the
  repository; lost when the machine is reclaimed. Rebuild with the two download runbooks and the source list in
  `docs/validation/s1-6-outside-checks.md` section 10.
- **Test places:** DC, Maryland, Philadelphia, Richmond, Alexandria, Cuyahoga County and Cleveland.
- **Time-stamp fix (launch plan D1):** done by another session on `claude/nice-cori-evszjp`, not here. This machine's
  copy of that branch (`8365545`, 2026-12-10) does not contain it, so it is not verified. That branch is also recorded
  as holding shapefile footprints, an ACS import, tariffs, cash flows and dispatch: merge it before touching
  `community_load/synthetic`, `geo`, `economics` or `dispatch`. Its ACS import overlaps `reference.housing_units`.
- **Next:** the pending reviews; the owner's answers above; then stage 2 decisions.
- **Known gaps:** the downloader's completeness record was tested against a fake store; ComStock tract codes mix 2010
  and 2020 census years; utility-sales ratios in the report are for whole states only.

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
