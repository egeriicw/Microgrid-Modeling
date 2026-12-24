# Stage 2 design: from a file or a description to a community

Status: DRAFT. Sections 2 and 3 record decisions the owner has made. Section 5 lists what is still open. Nothing here is built.

## 1. What stage 2 does

Stage 1 gives a table of modeled buildings for a place (the source pool). Stage 2 turns a user's own definition of a community into a set of those modeled buildings, with a statement of how well they fit.

There are two ways in:

1. **Real buildings.** The user loads a file, maps its columns to the ontology (`docs/reference/mapping-profiles.md`), and selects buildings on a map by clicking one or drawing a box.
2. **A described community.** The user gives a place and a size and adjusts the mix of building types, ages and heating fuels, starting from the local mix.

Screen drafts for both are on the owner's design canvas ("Community energy model: stage 2 screens"). They are drawings, not product code.

## 2. Decisions made by the owner (2026-12-24)

| Topic | Decision |
|---|---|
| Matching | Each real building is matched to modeled buildings by scored closeness, not by exact category match |
| Inputs | Tax or parcel records, footprints only, census tract tables, a hand-entered list |
| Calibration | To known counts and to known annual energy |
| Apartment buildings | One modeled dwelling unit times the unit count |
| Single-building actions | A selector wheel on a selected building: view details, edit details, define from scratch, energy profile, upload data, remove |
| Energy profile per building | Every building's profile can be viewed; the user's own data can replace it where available |
| Time stamps | Fix the end-of-interval time-stamp error (launch plan D1). This changes hourly results and is approved as a methodology change |
| When sources disagree | Order of preference: user edit, hand-entered list, SEED export, parcel records, footprint attributes, census mix |
| SEED | SEED exports are a fifth input, with a shipped mapping profile |
| Column mapping | The model proposes a meaning for each column and each value; the user confirms. A proposal is marked as a guess until confirmed and is never applied silently |

## 3. Rule for user edits and uploads

Edits and uploads change results, so they follow one rule.

1. **The loaded file is never changed.** A user's edits to a building's details, and a building defined from scratch, are stored as a separate layer of overrides keyed by the building's identifier.
2. **Every value keeps its origin.** Each detail of each building carries one of: from the user's file, edited by the user, defined by the user, from the matched model, estimated. The origin is shown wherever the value is shown.
3. **Edits use the ontology.** An edited or defined value must be one the ontology allows for that concept. Blanks are allowed and make the match looser.
4. **An edit triggers a new match** for that building only. The earlier match is kept so the change can be shown and undone.
5. **Uploaded energy data replaces the modeled profile for that building** in its own view and in every total. The modeled profile is kept, so the user can compare the two or switch back.
6. **Less detailed uploads scale the modeled shape.** Monthly bills scale the modeled profile to each month's total; one annual total scales the whole year. Hourly or 15-minute readings replace the profile outright.
7. **Everything can be undone,** one building at a time or all at once.
8. **Every result states what was changed.** Any total, table or download says how many buildings carry user edits and how many use uploaded data, and the downloadable table has a column for each.

## 4. What this requires that does not exist yet

- **Hourly profiles.** Stage 1 handles annual figures only. Per-building load profiles need NREL's hourly files downloaded and stored; they are far larger than the annual tables. Not yet sized.
- **The time-stamp fix** (launch plan D1) becomes a requirement once hourly profiles are shown or compared with metered data.
- **Reading metered data** (CSV, Green Button), including time zones, gaps and units. Not designed.
- **A store for overrides and uploads** per community. Uploaded metered data is the user's own data and must never be committed or sent to an outside service.

## 5. Open with the owner

1. Where the line falls between a close, fair and loose match. The lead will propose thresholds from real DC matches once the score exists.

Settled 2026-12-24 and moved to section 2: the time-stamp fix, the order of preference between sources, SEED exports as an input, and the model proposing column meanings.

## 6. Not yet written

The matching score itself, the method by community size, calibration arithmetic, work packages and tests. These follow once section 5 is settled.
