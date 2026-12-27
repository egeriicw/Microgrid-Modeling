# Runbook: download hourly profiles

**What this is for:** getting, for every modelled building of a state, how much energy it uses in each hour of 2018.
What the columns mean is in the [reference page](../reference/hourly-profiles.md).

**How it works:** NREL publishes one file per model, 2 to 7 MB each. The command fetches them one after another, keeps
the hourly totals (about 145 KB per model) and deletes the raw file at once. So a state needs little disk space but a
lot of downloading.

## Before you start

Download the state's annual tables first ([runbook](./download-nrel-data.md)), for the same product. The command reads
the units from the dictionary that comes with them, and the check in step 3 compares with them. The same data root is
used.

## 1. See how much it is

```bash
uv run --extra dev python -m microgrid.profiles \
    --product resstock --release 2025_release_1 --weather amy2018 --state DC --list
```

This prints the number of files and the total size, and downloads nothing.

## 2. Download

Try 20 models first, then run it without `--limit`:

```bash
uv run --extra dev python -m microgrid.profiles \
    --product resstock --release 2025_release_1 --weather amy2018 --state DC \
    --data-root ~/microgrid-data --limit 20

uv run --extra dev python -m microgrid.profiles \
    --product resstock --release 2025_release_1 --weather amy2018 --state DC \
    --data-root ~/microgrid-data
```

For commercial buildings use `--product comstock --release 2025_release_3`.

| Option | Meaning |
|---|---|
| `--limit N` | Only the first N models, for a trial. |
| `--models-file FILE` | Only the models in a text file, one id per line, for example those of one county. |
| `--workers N` | Files fetched at the same time (default 8, at most 16). |

- **If it is interrupted** (Ctrl-C, restart, lost connection), run the same command again. Models already stored are
  skipped. At most the 50 it was working on are fetched again.
- A passing fault is retried up to five times, with growing waits.
- A model that still fails is listed at the end and the exit code is 1. The next run tries it again.
- It ends with `the state is complete` once every model of the state is stored.

What to expect for DC, measured on a cloud machine:

| | Homes | Commercial |
|---|---|---|
| Models | 1,259 | 1,662 |
| Downloaded | 8.06 GB | 2.98 GB |
| Time | 3 minutes | 3 minutes |
| Kept | 182 MB | 244 MB |

At home the connection decides: at 100 Mbit/s the same files take about 11 and 4 minutes.

## 3. Check

```bash
uv run --extra dev python scripts/check_hourly_profiles.py --data-root ~/microgrid-data --state DC
```

It compares every model with the annual tables, and prints the hour of highest demand. It takes about two minutes for
DC, only reads, and ends with `ALL CHECKS PASSED` or `SOME CHECKS FAILED`. After a trial with `--limit` or
`--models-file`, add `--partial`. For one product, add `--product resstock` or `--product comstock`.

## Get one building's raw file back

The 15-minute file of a model is at a fixed address. For ResStock model 123 in DC:

```bash
curl -O "https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/resstock_amy2018_release_1/timeseries_individual_buildings/by_state/upgrade=0/state=DC/123-0.parquet"
```

For ComStock use `comstock_amy2018_release_3`. The address, size and checksum of the file that was used are in
`load_profile(...).provenance.sources`, and in `manifest.json`. Remember that its time stamps mark the **end** of each
15 minutes.

## Exit codes

| Command | Code | Meaning |
|---|---|---|
| download | 0 | Success. With `--limit` or `--models-file` the state may still not be complete. |
| download | 1 | Some models failed; the rest are stored. |
| download | 2 | Error: bad request, store, disk or folder problem. |
| download | 130 | Interrupted with Ctrl-C. |
| check | 0 / 1 | All checks passed / a check failed. |

## If something goes wrong

| Message | What to do |
|---|---|
| `... data_dictionary.tsv is missing` | Download the annual tables first. |
| `another run is working on ...` | Wait for it. Only one run per product and state at a time. |
| `... was changed since it was written` | Move the named file out of the data root and run the download again. |
| `the store has replaced the files of ...` | NREL has published new files. Move the state's folder away and start again, so old and new are not mixed. |
| `the time zone ... has not been checked for ...` | See "The clock" in the [reference page](../reference/hourly-profiles.md#the-clock). |
| `negative consumption in ...` or `do not add up` | The file is odd. The model is left out. Look at the raw file before changing any limit. |
