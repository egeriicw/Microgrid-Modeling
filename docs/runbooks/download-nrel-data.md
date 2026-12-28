# Runbook: download NREL building data

**What this is for:** getting the public NREL tables of simulated buildings for one state, checking them, and checking
that the shipped [mapping profiles](../reference/mapping-profiles.md) read them correctly.

**Who needs it:** anyone who wants real ResStock (homes) or ComStock (commercial) data on their machine.

Code: `src/microgrid/datasets/oedi.py`. **OEDI** is NREL's public online data store (the Open Energy Data Initiative).
No account or password is needed.

## What gets downloaded

For one product and one state:

- the **baseline** table (buildings as they are today, `upgrade0`) of building characteristics and annual energy:
  one file for ResStock, one file per county for ComStock;
- three description files for the release: `data_dictionary.tsv`, `enumeration_dictionary.tsv`,
  `upgrades_lookup.json`.

Hourly load files are not downloaded.

Only these two releases are accepted:

| `--product` | `--release` | `--weather` |
|---|---|---|
| `resstock` | `2025_release_1` | `amy2018` (2018 actual weather) |
| `comstock` | `2025_release_3` | `amy2018` |

## Before you start

- macOS or Linux (the tool uses a Unix-only file lock).
- This repository, with `uv` (the project's Python tool) installed. Run commands from the repo root.
- Internet access.
- A **data root**: the folder the files go into. You choose it; there is no default. Keep it **outside the
  repository**, and never commit downloaded data. The tool does not check where the folder is. (The repository ignores
  a top-level `data/` folder and the usual endings of data files, but not every file of a data root.)

The folder must already exist:

```bash
mkdir -p ~/microgrid-data
export MICROGRID_DATA_DIR=~/microgrid-data
```

Setting `MICROGRID_DATA_DIR` lets you leave out `--data-root` in every command here, the check script in step 4 included.
If you give both, `--data-root` is used.

## 1. See what would be downloaded

`--list` prints each file, its size and the total, and downloads nothing. Use it to check you have enough space.

```bash
uv run --extra dev python -m microgrid.datasets.oedi \
    --product resstock --release 2025_release_1 --weather amy2018 --state DC --list

uv run --extra dev python -m microgrid.datasets.oedi \
    --product comstock --release 2025_release_3 --weather amy2018 --state DC --list
```

Change `--state` to any two-letter code. If the store has no data for it, the error lists the states it has.

## 2. Download

The same commands without `--list`:

```bash
uv run --extra dev python -m microgrid.datasets.oedi \
    --product resstock --release 2025_release_1 --weather amy2018 --state DC \
    --data-root ~/microgrid-data

uv run --extra dev python -m microgrid.datasets.oedi \
    --product comstock --release 2025_release_3 --weather amy2018 --state DC \
    --data-root ~/microgrid-data
```

- The tool checks free disk space before downloading.
- If a run is interrupted, run the same command again ([details](#if-a-download-is-interrupted)).
- Each file is recorded in `manifest.json` in the data root (its size and checksum, a fingerprint of the contents).
  Other entries in that file are left alone.

Other options: `--detail` is `full` (default) or, for ComStock only, `basic` (fewer columns). The check script in step
4 reads only `full`.

### If a download is interrupted

Run the same command again, whatever stopped it: Ctrl-C, a lost connection, a killed process, a restart.

- Finished files are kept, and files that already match are skipped. A file that was half done is fetched from its start.
- A killed run can leave a hidden file whose name ends in `.part`. The next run removes it at once. You need not delete
  anything or wait.
- When the command ends with `done`, the state can be used. Until then the check in step 4 and the stock summary refuse
  it, because the manifest records that the download is not complete.
- Two downloads may run at the same time. Each locks the file it is writing, so neither removes the other's. While one is
  going, the state it is fetching may be refused; wait for it to end.

### Where the files land

Under the data root, in folders named as in the store:

```
oedi/2025/resstock_amy2018_release_1/
    metadata_and_annual_results/by_state/full/parquet/state=DC/DC_upgrade0.parquet
oedi/2025/comstock_amy2018_release_3/
    metadata_and_annual_results/by_state_and_county/full/parquet/state=DC/county=<code>/DC_<code>_upgrade0.parquet
```

The three description files sit directly in each release folder.

## 3. Verify

Re-reads your files and compares them with the manifest and with what the store publishes now. It changes nothing.

```bash
uv run --extra dev python -m microgrid.datasets.oedi \
    --product resstock --release 2025_release_1 --weather amy2018 --state DC \
    --data-root ~/microgrid-data --verify
```

Repeat for `comstock`. It prints `OK` or `MISMATCH`, with lines beginning `missing:`, `modified:`,
`not in manifest:` or `differs from the store:`, and what to do about them. The line `checked on arrival:` says how many
files were compared with the store's checksum when they were downloaded, how many by size only, and for how many that was
not recorded ([what the checks prove](../reference/download-checks.md)). To fix a missing, damaged or changed file, run
the download command again. Move a file that is not in the manifest out of the folder.

Add `--offline` to check against the manifest only, without contacting the store. It then cannot notice a table that
was never downloaded.

## 4. Check the shipped profiles against the real tables

```bash
uv run --extra dev python scripts/check_nrel_profiles.py --data-root ~/microgrid-data --state DC
```

This needs **both** products downloaded for the state. It only reads. For each product it first compares the files with
the checksums in the manifest, as `--verify --offline` does. If a file is missing, changed or not part of the download, or
the download is not finished, it says so in one line, does not look at that product any further, and ends with exit code 1.
Then it imports the files and checks that:

- no rows are gained or lost;
- every concept the ontology links to the product is mapped, with no missing or unusable values;
- no energy column is left without a concept;
- imported numbers equal the source numbers in every row;
- each fuel's end uses add up to its total, within the sources' rounding.

It also prints differences from NREL's value dictionary and weighted shares by category, for a person to judge. It ends
with `ALL CHECKS PASSED` or `SOME CHECKS FAILED`. It does not compare with any outside figures. `scripts/outside_checks.py`
does that, against the census, utility sales and federal surveys, for DC, Maryland, Ohio, Pennsylvania and Virginia; its
results are in the [outside checks report](../validation/s1-6-outside-checks.md).

### What each check covers

| | `--verify` | `--verify --offline` | check script |
|---|---|---|---|
| A file changed, cut off or missing since the download | yes | yes | yes |
| A download that was not finished | yes | yes, by its missing files | yes |
| Files left by a download under way or cut off (`.part`) | no | no | yes |
| NREL has changed its files since | yes | no | no |
| The profiles read the tables correctly | no | no | yes |
| NREL's own weights and energy figures are right | no | no | no |

- The checksums are only as good as the manifest. `python -m microgrid.datasets.manifest build` records files as they are
  now, so a change made before it is no longer seen by the offline checks. `--verify` without `--offline` still sees it for
  files whose checksum the store publishes.
- Data downloaded by an early version has no record of which files belong to the state. The check script then says that it
  cannot notice a county that never arrived. Running the download again adds the record and fetches only what is missing.

### If the manifest is unreadable

The message says `cannot read manifest`, `unsupported format` or `malformed`. Restore `manifest.json` from a backup if
you have one. Otherwise move it out of the data root and run the download again for every product and state you use:

- Annual tables whose checksum the store publishes are kept if they match; the others are fetched again.
- The [hourly data](./download-hourly-profiles.md) cannot be used without its record. Move the `hourly` folder out of the
  data root too, and download it again.

Do not use `manifest build` for this: it would record damaged files as good.

## 5. Keep the stock table in one file

Every option of this command is in [`summarise-the-stock.md`](./summarise-the-stock.md).

Optional. Reading a large state takes a while (Ohio's commercial buildings: 16 seconds). The **stock table**, all rows of
a state in the project's own terms, can be saved once and summarised later without the downloads:

```bash
uv run --extra dev python -m microgrid.stock \
    --product comstock --release 2025_release_3 --weather amy2018 --state OH \
    --data-root ~/microgrid-data --by location_county --save-table ~/ohio-commercial.parquet

uv run --extra dev python -m microgrid.stock --table ~/ohio-commercial.parquet --by building_use
```

- With the same options, a saved table gives exactly the figures and ranges of the table it was made from.
- With `--county`, only that part is saved, and every later summary says so.
- The file carries where it came from: product, release, weather, state, versions, and the checksum of each NREL file. A
  loaded table is not compared with the downloads again; the output says so.
- A file made with another version of the ontology or the mapping profile is refused, because columns may have changed
  their meaning. Build it again, or add `--accept-other-versions` if you know that the change does not matter. The
  output then says exactly what differs. A file with a mapping profile that this program does not have is always refused.
- A file that was changed after it was saved is refused, whether in its rows or in its description (state, product,
  release, category names, selection). This finds accidents and careless edits, not a determined forger. A file saved before 28 December 2026 has nothing to check its rows against, and needs `--accept-other-versions`.
- It is never written into the `oedi/` folder. An existing file is replaced only with `--force`. A place in a git
  repository is refused without `--allow-in-repository`.

In Python: `stock.save(path)` and `load_stock_table(path)`, both from `microgrid.stock`.

`--by` takes a category, such as `building_use`, or a location: `location_county`, `location_puma`, `location_place`
(homes only) or `location_tract` (commercial only). Groups are labelled with the code or name. A commercial county has the
same figures as with `--county`, and the same kind of range, but its ends differ a little (by less than half a percent of
the figure for the electricity and gas totals of Cuyahoga County), because other random draws are used. For homes, the
range of a county's total in a breakdown is wider than with `--county`, because the number of homes in the county varies
too ([why](../reference/stock-ranges.md#a-breakdown-by-place)).

## Exit codes

An exit code is the number a command returns when it ends (`echo $?` shows it).

| Command | Code | Meaning |
|---|---|---|
| downloader | 0 | Success; for `--verify`, everything matches. |
| downloader | 1 | `--verify` found a difference. |
| downloader | 2 | Error (bad request, store or download problem, disk or folder problem, wrong options). |
| downloader | 130 | Interrupted with Ctrl-C. Finished files are kept. |
| check script | 0 | All checks passed. |
| check script | 1 | A check failed, or a product's files are missing, changed or not completely downloaded. |
| check script | 2 | Wrong or missing options (a state that is not two letters included), or no data root given. |
| stock summary | 0 | Success. |
| stock summary | 2 | Anything refused, with the reason. |

## Known limits

- Only the two releases above. Another release must be listed in the store first and then added to the code.
- Baseline only; no upgrade scenarios.
- The store publishes no checksum for files uploaded in pieces. Those are checked by size on first download,
  and the manifest says so; later runs use the recorded checksum and the store's version tag.
- The separate `python -m microgrid.datasets.manifest build` command does not use the downloader's lock, so do not run
  it while a download is running.
- Only one `state` per command.
