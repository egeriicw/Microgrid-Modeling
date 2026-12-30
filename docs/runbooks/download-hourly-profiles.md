# Runbook: download hourly profiles

**What this is for:** getting, for every modelled building of a state, how much energy it uses in each hour of 2018.
What the columns mean is in the [reference page](../reference/hourly-profiles.md).

**How it works:** NREL publishes one file per model, 2 to 7 MB each. The command fetches them one after another, keeps
the hourly totals (about 145 KB per model) and deletes the raw file at once. So a state needs little disk space but a
lot of downloading.

## Before you start

Download the state's annual tables first ([runbook](./download-nrel-data.md)), for the same product. The command reads
the units and where each model was simulated from them, and the check in step 3 compares with them. The same data root is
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
| `--negative-kwh X` | Refuse a model if negative use in one of NREL's columns adds up to more than X kWh a year (default 1). |
| `--workers N` | Files fetched at the same time (default 8, at most 16). |

- **If it is interrupted** (Ctrl-C, restart, lost connection), run the same command again. Models already stored are
  skipped. At most the 50 it was working on are fetched again.
- A passing fault is retried up to five times, with growing waits.
- A model that still fails is listed at the end and the exit code is 1. The next run tries it again.
- If nothing arrives any more, the run ends and says how many models it did not try.
- Every file's clock is tested ([how](../reference/hourly-profiles.md#the-clock)); the command prints how many confirmed
  it.
- It also prints how many source files were compared with the store's checksum and how many by size only
  ([what the checks prove](../reference/download-checks.md)).
- It ends with `the state is complete` once every model of the state is stored.

What to expect for DC, measured on a cloud machine:

| | Homes | Commercial |
|---|---|---|
| Models | 1,259 | 1,662 |
| Downloaded | 8.06 GB | 2.98 GB |
| Time | 3 minutes | 3 minutes |
| Kept | 182 MB | 244 MB |

The models of four places, measured on 27 December 2026 with `--workers 16`, two downloads at a time:

| | Homes | Commercial |
|---|---|---|
| Philadelphia | 2,754 models, 18.0 GB, 6.5 minutes, 414 MB kept | 1,753 models, 3.1 GB, 3 minutes, 251 MB kept |
| Richmond and Alexandria | 718 models, 4.7 GB, 2 minutes, 103 MB kept | 1,570 models, 2.8 GB, 3 minutes, 225 MB kept |
| Cuyahoga County | 2,534 models, 17.1 GB, 6.5 minutes, 392 MB kept | 1,655 models, 3.0 GB, 3 minutes, 246 MB kept |

Three homes of Cuyahoga County were refused (130280, 250234 and 516610): their refrigerators dip 1.05 to 1.42 kWh a year
below zero. They are 0.12% of its homes and 0.03% of their electricity. To add up the county's homes without them, see
[A whole place](../reference/hourly-profiles.md#a-whole-place).

At home the connection decides: at 100 Mbit/s the same files take about 11 and 4 minutes.

### Only one city or county

Write the ids of its models to a file, then pass that with `--models-file`. For Philadelphia (county 42101):

```bash
uv run --extra dev python -c '
from microgrid.stock.table import build_stock_table
t = build_stock_table("comstock", "2025_release_3", "amy2018", "PA", "/path/to/data").table
print("\n".join(sorted(set(t.model_id[t.location_county == "42101"]), key=int)))' > philadelphia-commercial.txt
```

Then check it with `--county 42101` in step 3. Several places of one state can go into one file, and more can be added
later.

## 3. Check

```bash
uv run --extra dev python scripts/check_hourly_profiles.py --data-root ~/microgrid-data --state DC
```

It compares every model with the annual tables, and prints the hour of highest demand. It takes about two minutes for
DC, only reads, and ends with `ALL CHECKS PASSED` or `SOME CHECKS FAILED`. After a trial with `--limit` or
`--models-file`, add `--partial`, or `--county 42101` if all models of that county are there. If the
download refused a model, the check fails because it is missing. Add `--refused resstock:130280` to compare the rest; the
output says what share is left out. Repeat the option for each refused model. This works for a whole state too: a download
that lacks only the models you name counts as complete, and the output lists them. If anything else is missing, the check
still fails and names it. For one product, add `--product resstock` or `--product comstock`.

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
| `... is a link, not a file or folder of the download` | Something in the state's folder leads elsewhere, and the command would write or delete there. Remove the link and run it again. |
| `... rows; more than ...` or `... unpacks to ...` | The file is far larger than any of NREL's, so it is not read. The model is left out. |
| `... was changed since it was written` | Move the named file out of the data root and run the download again. |
| `the store has replaced the files of ...` | NREL has published new files. Move the state's folder away and start again, so old and new are not mixed. |
| `the annual tables of ... are not under ...` | Download the annual tables first. |
| `... is not in Eastern Standard Time` | The daylight in the file says it is on another clock than NREL states. Do not work around it: find out which clock, see "The clock" in the [reference page](../reference/hourly-profiles.md#the-clock). |
| `no hourly profile of ... for model ...` | The model was not downloaded, or the download refused it. If it was refused, leave it out by name: [A whole place](../reference/hourly-profiles.md#a-whole-place). |
| `negative consumption, more than ...` or `do not add up` | The file is odd. The model is left out. Look at the raw file before changing any limit ([how the limit is set](../reference/hourly-profiles.md#how-exact-the-numbers-are)). |
