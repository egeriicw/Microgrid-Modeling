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
  only a top-level `data/` folder.)

The folder must already exist:

```bash
mkdir -p ~/microgrid-data
export MICROGRID_DATA_DIR=~/microgrid-data
```

Setting `MICROGRID_DATA_DIR` lets you leave out `--data-root` in the downloader. The check script in step 4 needs
`--data-root` regardless.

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
- If a run is interrupted, run the same command again. Files that already match are skipped; finished files are kept.
- Each file is recorded in `manifest.json` in the data root (its size and checksum, a fingerprint of the contents).
  Other entries in that file are left alone.

Other options: `--detail` is `full` (default) or, for ComStock only, `basic` (fewer columns). The check script in step
4 reads only `full`.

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
`not in manifest:` or `differs from the store:`. To fix a damaged or changed file, run the download command again.

Add `--offline` to check against the manifest only, without contacting the store. It then cannot notice a table that
was never downloaded.

## 4. Check the shipped profiles against the real tables

```bash
uv run --extra dev python scripts/check_nrel_profiles.py --data-root ~/microgrid-data --state DC
```

This needs **both** products downloaded for the state. It only reads. For each product it imports the files and checks
that:

- no rows are gained or lost;
- every concept the ontology links to the product is mapped, with no missing or unusable values;
- no energy column is left without a concept;
- imported numbers equal the source numbers in every row;
- each fuel's end uses add up to its total, within the sources' rounding.

It also prints differences from NREL's value dictionary and weighted shares by category, for a person to judge. It ends
with `ALL CHECKS PASSED` or `SOME CHECKS FAILED`. It does not compare with any outside figures, such as census counts
(that is planned work).

## Exit codes

An exit code is the number a command returns when it ends (`echo $?` shows it).

| Command | Code | Meaning |
|---|---|---|
| downloader | 0 | Success; for `--verify`, everything matches. |
| downloader | 1 | `--verify` found a difference. |
| downloader | 2 | Error (bad request, store or download problem, disk or folder problem, wrong options). |
| downloader | 130 | Interrupted with Ctrl-C. Finished files are kept. |
| check script | 0 | All checks passed. |
| check script | 1 | A check failed, or a product's files are missing. A value the profile does not know stops the script with an error message instead of a summary. |
| check script | 2 | Wrong or missing options. |

## Known limits

- Only the two releases above. Another release must be listed in the store first and then added to the code.
- Baseline only; no upgrade scenarios.
- The store publishes no checksum for files uploaded in pieces. Those are checked by size on first download; later
  runs use the recorded checksum and the store's version tag.
- The separate `python -m microgrid.datasets.manifest build` command does not use the downloader's lock, so do not run
  it while a download is running.
- Only one `state` per command.
