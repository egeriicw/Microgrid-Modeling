# Launch Plan: from today's build to a deployable product

**Written:** 2026-12-10 by the project lead, from a fresh audit of the code (not of the documents).
**Status:** Wave L1 merged 2026-12-10 except the default-rule half of L1-2 (decision 7). See `docs/sprints/wave-L1-progress.md`. Wave L2 mostly merged the same day (`docs/sprints/wave-L2-progress.md`). Items marked **OWNER** wait for a decision.
**Relation to other plans:** this supersedes the schedule in `agent-deployment-plan.md` section 6 (its Day 30 was
2026-12-06 and has passed). Its team rules (sections 4 and 5: roster, models, criticality, gates) still bind.

## 1. The essence

Strip everything else away and the product is one promise:

> A person who is not a programmer describes a neighbourhood (how many buildings of which kinds), presses Run, and
> gets a believable electricity load curve for a year **with an honest uncertainty range**, which they can read on
> screen and take away as a file.

Everything in the repository either serves that sentence or can wait. The engine (about 7,500 lines) already does the
sampling and the arithmetic; the API, worker and four web screens already carry a run from form to chart. What is
missing is not features. It is **proof on real data, honest numbers, and a way to take the result away**.

## 2. Where the code really stands (audit of 2026-12-10)

Measured today: root tests 1,219 passed; API 686 passed; web 443 passed; lint, types and build clean. Same as the
hand-off of 2026-11-19. No code has changed in three weeks.

| Area | Works | Does not |
|---|---|---|
| Journey | Sign in with a key, define a mix, run with live progress, cancel, see four charts with an uncertainty band and the accuracy caveat | No download of any kind. No list of past runs. No saved neighbourhoods. |
| Engine | Sampling, replayable seeds, hourly and 15-minute envelopes, load-duration and seasonal profiles, temperature | See section 3 |
| Charts | Year view with band, load-duration, seasonal day, residential/commercial split | Three of the four are recomputed in the browser from the average curve instead of using the engine's own figures; peak and annual-energy ranges are never shown |
| Deploy | One command starts database, queue, API, worker and web page; CI proves it on fixtures | Never run on the Mac or on real data. No HTTPS, restart policy, backups or rate limiting for a public host. The stock demo list is empty. |
| Calibration | Nothing | No upload, no comparison, no screen |

## 3. Defects that would embarrass a launch (all confirmed in the code by the lead)

| # | Defect | Effect | Where |
|---|---|---|---|
| D1 | The real ResStock files stamp each 15 minutes at its **end** (first stamp 00:15, last stamp 1 Jan 2019 00:00, seen in the owner's own notebook output). The engine sums by clock hour, so every hour borrows 15 minutes from its neighbour and the year has 8,761 hours. The test data stamps at the start, so no test sees this. | Silently wrong hourly numbers on real data | `synthetic/loader.py` `resample_to_hourly` |
| D2 | The building cache has no size limit and keeps every column (about 190) of every building read | Likely to exhaust the worker's 8 GB on real data (estimate, not measured) | `synthetic/loader.py` `_load_parquet_cached` |
| D3 | End-use scaling settings are accepted and do nothing; the owner's baseline scenario sets them | Config promises a variation the run does not apply | `ensemble.py` call to `perturb_building` **Fixed 2026-12-28: factors are applied to homes (decision log).** |
| D4 | A fixed-count run reports "converged" without checking | Already decided 2026-11-19: report "not checked" (ENG-CONV) | `ensemble.py` |
| D5 | Fixed counts above the total are accepted by the engine | Already decided 2026-11-19 (ENG-COUNTS); patch nearly done | `synthetic/config.py` |
| D6 | Peak is the highest hourly average, not the highest 15 minutes; coincidence factor is written but never called; representative cases are computed and thrown away | Understated peak; missing PRD outputs | `aggregation.py`, `ensemble.py` |
| D7 | A multifamily building is one sampled unit multiplied by its unit count, so all units peak together | Overstates multifamily peak; a method choice the owner should confirm | `loader.py` |

## 4. What "deployable" means here (two stages)

- **Stage 1, release candidate on the owner's Mac, real DC data.** This is the PRD's must-have and cannot be skipped:
  no number goes anywhere until it has been produced from real data once.
- **Stage 2, a private hosted link** (one small server, HTTPS, invited users with keys, demo role with caps). Needs
  the owner's yes to spend and to publish, and the data copied to the server. **OWNER.**

## 5. Scope for launch

**In:** D1 to D6 fixed · CSV download with a metadata header · charts drawn from the engine's own figures, with peak
and annual energy shown as ranges · a "My runs" list · a working demo role out of the box · a browser test against the
real containers · real-data acceptance run on the Mac · user guide and README · security pass · (Stage 2) HTTPS proxy,
restart policies, pinned images, backups, rate limits, run-folder clean-up.

**Proposed out, until after launch (OWNER):** calibration upload and comparison (PRD success criterion 2; nothing is
built, it is the largest single item, and it does not serve the sentence in section 1). The caveat stays on every
result. Already out by the 2026-11-19 decisions: map, admin screen, characteristics database, meter entity, profile
library.

## 6. Waves

At most four builders at once; one `api/` story at a time; tests first; independent QA on every branch; the lead
re-runs every check and reads the full diff of critical work. Days are working days from 2026-12-10.

### Wave L1: honest engine, take-away results (days 1 to 2). Merged 2026-12-10.
| Story | Rating | Role | Notes |
|---|---|---|---|
| L1-1 ENG-COUNTS: finish the saved patch | Standard | `modeling-engineer` A | No valid config may change its numbers |
| L1-2 ENG-CONV: `prd_default` default, fixed mode "not checked" (engine half) | Critical | `modeling-engineer` A, after L1-1 | Approved 2026-11-19; fixed-count numbers must not change |
| L1-3 Loader memory: read only needed columns, bounded cache, no full-table copies | Critical (touches every number) | `modeling-engineer` B | Byte-identical results before and after |
| L1-4 End-stamped fixture and tests that pin D1 as a strict expected failure | Standard | `modeling-engineer` B, after L1-3 | The fix itself waits for the **OWNER** |
| L1-5 CSV download endpoint (hourly, 15-minute; metadata header) | Standard, path handling reviewed as critical | `backend-engineer` | |
| L1-6 Charts from the engine's figures; peak and energy ranges; "My runs" page | Standard | `frontend-engineer` | Download button lands in L2 |

### Wave L2: close the loop (days 2 to 4)
ENG-CONV API half and regenerated web types · D1 fix and D3 (if approved) · D6 results additions (15-minute peak,
coincidence factor, representative cases, composition summary) · download buttons · demo role working out of the box
with a per-user run cap · Playwright test against the real containers in CI · scientific tests (energy conservation,
known answer, convergence) · UX review · records.

### Wave L3: real data on the Mac (days 3 to 5, gated on the owner)
Data inspector report → fix whatever real file names, columns and time stamps differ → acceptance run (50 buildings,
100 variations) with measured time and memory → the owner looks at the charts and says whether they are believable.

### Wave L4: harden and ship (days 5 to 7)
Security review and fix pass · user guide, README from a clean clone · Stage 2 hosting pack (if approved) · release
tag and pull request to `main`.

## 7. Decisions needed from the owner
1. **Target.** Stage 1 only, or Stage 1 then a private hosted link (cost to be quoted before any spend)?
2. **D1 time-stamp fix.** Shift end-stamped data back 15 minutes before summing to hours. Changes real-data numbers
   (corrects them); fixture numbers unchanged. Recommended: yes.
3. **Calibration** after launch, not before. Recommended: yes.
4. **D3 end-use scaling.** Refuse the setting with a clear message until it is properly built (the owner's two
   scenario files would need the setting removed, by the owner or with permission). Recommended: refuse.
5. **D7 multifamily.** Keep "one unit times unit count" for launch and say so in the caveat, or change the method
   (sample several units)? Recommended: keep and disclose; revisit with real data.
6. **Mac access.** Run the data inspector (`docs/runbooks/inspect-my-data.md`) and paste the report, or approve
   attaching the Mac to a session so the lead can run it. This is the critical path.
7. **Default convergence rule and the owner's scenario files.** Both files in `configs/scenarios/` set the old
   rule's keys without naming a rule; with `prd_default` as default they would be refused. Recommended: add
   `rule: legacy_window` to both (they behave as today); the lead edits them only with permission.

## 8. Risks
| Risk | Response |
|---|---|
| Real data differs from every assumption (ComStock 2025 column names, Excel sheet name, file naming) | Inspector on day 1; all such failures are loud except D1 and D7 |
| Docker on the Mac (arm64 database image, 30 GB disk) never tried | Lite check on day 1; fall back to running API and worker without Docker |
| Usage limits stop the team (happened in November) | Four builders at most; reviews one at a time |
| The numbers are not believable on first sight | That is what Wave L3 is for; nothing is published before it |
