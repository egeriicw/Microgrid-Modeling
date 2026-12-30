# Documentation index

The current contract is [`PRD.md`](./PRD.md) (v2). Where any other document disagrees with it, the PRD wins.
Superseded v1 documents are in [`archive/`](./archive/README.md) and are history only.

## Read these first, in order

| # | Doc | Read it for |
|---|---|---|
| 1 | [`PRD.md`](./PRD.md) | What we are building and why: requirements (FR IDs) with acceptance criteria, and a glossary. |
| 2 | [`domain-glossary.md`](./domain-glossary.md) | The project vocabulary. Use these exact terms in code, API and UI. |
| 3 | [`architecture-and-stack.md`](./architecture-and-stack.md) | Technology choices and system structure. |
| 4 | [`sprint-plan.md`](./sprint-plan.md) | The 30-day MVP plan. |
| 5 | [`engine-reference.md`](./engine-reference.md) | How the load engine (`src/microgrid/community_load/synthetic/`) works, module by module. Written early; check the code for current details. |
| 6 | [`stage-1-design.md`](./stage-1-design.md) | Approved 2026-12-24: the building stock layer, first of four stages of the community energy model. Status of each work package in section 13. |
| 7 | [`stage-2-design.md`](./stage-2-design.md) | DRAFT, on hold until stage 1 is finished: from a file or a description to a community. Owner decisions pending are on its front page. |

For what stage 1 does, how to use it and its limits, start with [`stage-1-closeout.md`](./stage-1-closeout.md).

## Running and checking things

| Doc | Read it for |
|---|---|
| [`runbooks/local-stack.md`](./runbooks/local-stack.md) | Starting the Docker stack on your machine. |
| [`runbooks/inspect-my-data.md`](./runbooks/inspect-my-data.md) | One read-only command to inspect your local ResStock/ComStock data. |
| [`reference/results-schema.md`](./reference/results-schema.md) | The results JSON format. |
| [`reference/data-licenses.md`](./reference/data-licenses.md) | Data licenses and attribution (draft, mostly unverified). |
| [`reference/resstock-upgrade-measures.md`](./reference/resstock-upgrade-measures.md), [`reference/comstock-upgrade-measures.md`](./reference/comstock-upgrade-measures.md) | Owner-supplied lists of upgrade measures. |
| [`reference/ontology.md`](./reference/ontology.md) | The common vocabulary of building concepts, and warnings about the NREL numbers. |
| [`reference/mapping-profiles.md`](./reference/mapping-profiles.md) | How to write a mapping profile to load a new data source. |
| [`runbooks/download-nrel-data.md`](./runbooks/download-nrel-data.md) | Downloading and checking the public NREL building tables. |
| [`reference/download-checks.md`](./reference/download-checks.md) | What the checksums on downloaded files prove, and what they do not. |
| [`runbooks/summarise-the-stock.md`](./runbooks/summarise-the-stock.md) | Summarising the building stock of a state, county or place from the command line, and saving a stock table. |
| [`runbooks/view-stage-1-results.md`](./runbooks/view-stage-1-results.md) | Building and opening the read-only pages that show stage 1 results. |
| [`runbooks/make-a-stock-report.md`](./runbooks/make-a-stock-report.md) | Making a building stock report for a city, county or state. |
| [`runbooks/download-hourly-profiles.md`](./runbooks/download-hourly-profiles.md) | Getting and checking hourly energy figures for each modelled building. |
| [`reference/stock-ranges.md`](./reference/stock-ranges.md) | What the ranges on stock figures mean. |
| [`reference/reference-data.md`](./reference/reference-data.md) | Census home counts, utility sales, places and data warnings. |
| [`reference/hourly-profiles.md`](./reference/hourly-profiles.md) | What the hourly figures hold, their clock, and what to be careful with. |

## Project records

| Doc | Read it for |
|---|---|
| [`decision-log.md`](./decision-log.md), [`adr/`](./adr/README.md) | Decisions made and why. |
| [`traceability-matrix.md`](./traceability-matrix.md) | Requirement, tests, code. |
| [`sprints/`](./sprints/) | Sprint backlogs and progress logs. |
| [`handoff/session-handoff.md`](./handoff/session-handoff.md) | Where the project is right now and what comes next (source of truth for status). |
| [`agent-team.md`](./agent-team.md), [`agent-deployment-plan.md`](./agent-deployment-plan.md) | How the agent team works and how it is deployed. |

## Reviews and checks

| Doc | Read it for |
|---|---|
| [`validation/s1-5-uncertainty-review.md`](./validation/s1-5-uncertainty-review.md) | Do the ranges mean what a reader thinks? |
| [`validation/s1-5b-strata-review.md`](./validation/s1-5b-strata-review.md) | Review of the commercial range method. |
| [`validation/s1-6-outside-checks.md`](./validation/s1-6-outside-checks.md) | NREL's totals against utility sales, census and federal surveys. |
| [`validation/s1-7-report-review.md`](./validation/s1-7-report-review.md) | Review of the stock report. |
| [`validation/s1-8-hourly-review.md`](./validation/s1-8-hourly-review.md) | Review of the hourly figures. |
| [`validation/s1-fix-passes-review-2.md`](./validation/s1-fix-passes-review-2.md) | Second review of the fixes to the report and the hourly figures. |
| [`validation/s1-end-to-end-qc.md`](./validation/s1-end-to-end-qc.md) | Stage 1 run from a clean copy on a state nobody had tried (Delaware). |
| [`validation/s1-10-viewer-review.md`](./validation/s1-10-viewer-review.md) | Review of the results pages. |
| [`validation/s1-final-round-review.md`](./validation/s1-final-round-review.md) | Review of the last round of changes, S1-9 and S1-11 to S1-14. |
| [`security/s1-security-review.md`](./security/s1-security-review.md) | Security review of stage 1. |

The `s2-` files in the same folder belong to the stage 2 design.

## Research and background

| Doc | Read it for |
|---|---|
| [`codebase-review.md`](./codebase-review.md) | Review of the codebase as of 2026-11-02. |
| [`research/footprint-sources-dc.md`](./research/footprint-sources-dc.md) | Building footprint sources for Washington, DC. |
| [`research/hosting-options.md`](./research/hosting-options.md) | Hosting options for a public demo. |
| [`research/echarts-spike.md`](./research/echarts-spike.md) | Whether ECharts can plot a year of 15-minute data. |
| [`prd-suite-4d.md`](./prd-suite-4d.md), [`prd-gap-analysis.md`](./prd-gap-analysis.md) | Pre-v2 PRD drafts (2026-10-27), kept as background; see the note at the top of each. |

## Archive

[`archive/`](./archive/README.md): the v1 PRD and eight v1 specs, superseded on 2026-11-03, with a table of what replaced each.
