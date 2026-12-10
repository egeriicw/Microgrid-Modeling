# Session Handoff

**Written:** 2026-12-10, end of the session that audited the code, wrote the launch plan and ran Wave L1.
**Next role:** Project Manager and Project Lead (see `CLAUDE.md`). Start the lead session on the top model.
**Operating plan:** `docs/launch-plan.md` (what to build, in which wave, and the owner decisions). The team rules in
`docs/agent-deployment-plan.md` sections 4 and 5 still bind; its schedule (section 6) is superseded.

## 1. Where we are
- Working branch `claude/nice-cori-evszjp` holds Wave L1 on top of `main`. **No pull request is open**; open one only
  when the owner asks.
- The project was idle from 2026-11-19 to 2026-12-10. The original Day 30 (2026-12-06) has passed. The owner asked on
  2026-12-10 for a plan to reach a deployable product "in a matter of days" and for a team to execute it.
- **Works today, on synthetic fixtures only:** sign in with a key, define a neighbourhood, run with live progress,
  results screen drawn from the engine's own figures (headline peak, energy, load factor with ranges; year,
  load-duration, seasonal, sector and building-type views), a list of past runs, and a CSV download endpoint.
- **Never done:** a run on the owner's real data; the stack on the owner's Mac.

## 2. Baseline (measured by the lead, 2026-12-10, integrated branch)
| Check | Result |
|---|---|
| Root tests | 1,351 passed, 26 skipped, 3 expected failures (end-of-interval time stamps, launch plan D1) |
| API tests (SQLite) | 774 passed, 7 skipped, 28 expected failures |
| Web | 615 passed with `QA_ENGINE_DOCS` set (see `docs/sprints/wave-L1-progress.md` for how); typecheck, lint, build clean |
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
7. Add `rule: legacy_window` to both files in `configs/scenarios/` so the default convergence rule can change
   (recommended; the lead edits them only with permission).
Older, still open: PRs 2 to 8 (close as superseded?); gross/net mixing policy; run-folder retention; licence and name.

## 4. Next, in order (Wave L2, launch plan section 6)
Needs no decision:
1. Download buttons on the results screen (hourly, 15-minute) using `GET /runs/{id}/download`.
2. Worker calls `loader.check_cache_setting()` at start; `MICROGRID_LOADER_CACHE_MB` in `deploy/.env.example` and compose.
3. Demo role working out of the box: demo compositions file mounted by compose, a demo key in `.env.example`, a
   per-user cap on concurrent runs.
4. Playwright test against the real containers in CI (closes the old Wave 1 exit criterion).
5. Results additions that add fields and change no existing number: coincidence factor (written, never called),
   representative cases (computed, discarded), composition summary, 15-minute peak beside the hourly peak, time zone
   and interval convention stated in the document. Rating: Critical. Then show them on screen and in the CSV.
6. Replay test on Postgres that pins category order in the stored snapshot.
7. Neighbourhood description in `GET /runs`; web reads the caveat text from the API.
8. Scientific tests (PRD section 8): conservation, known answer, convergence.
Needs a decision first: the D1 time-stamp fix (2), end-use scaling (4), default rule (7).
Then Wave L3 (real data on the Mac) and L4 (security pass, guide, hosting pack if approved, release).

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
- Worktrees are local and are lost with the container. Everything from this wave is merged and pushed.

## 6. Read in this order
`CLAUDE.md` → this file → `docs/launch-plan.md` → `docs/sprints/wave-L1-progress.md` → top rows of
`docs/decision-log.md` → `docs/agent-deployment-plan.md` sections 4 and 5 → `docs/PRD.md` only for the FR IDs in play.
