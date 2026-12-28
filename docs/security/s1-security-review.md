# Security review of stage 1 (the building stock layer)

First review. Commit reviewed: `ae6060c`. Scope: `src/microgrid/{ontology,mapping,datasets,stock,reference,profiles,reports}`,
the four stage 1 scripts, `pyproject.toml`, `uv.lock`, `.gitignore`. Not in scope: `api/`, `web/`, the older engine.
No product code was changed. No outside host was contacted.

**Verdict: no blocker for use on the owner's own computer.** No critical or high finding. S1-SEC-01 and S1-SEC-02 should
be fixed before the owner's metered data or files from other people come near these tools. The section on stage 2 lists
what must be settled before anything is reachable over a network.

"Confirmed" means a local proof was run. Tests named here fail today and should pass once the finding is fixed:
`tests/test_sec_stage1_datasets.py`, `tests/stock/test_sec_stock.py`, `tests/reports/test_sec_reports.py`.

| ID | Severity now | In stage 2 | Finding | State |
|---|---|---|---|---|
| S1-SEC-01 | medium | high | Results and owner's data can be committed by accident | confirmed |
| S1-SEC-02 | medium | high | Asking git about an output folder can run a program from that folder | confirmed |
| S1-SEC-03 | low | high | Small files and remote answers can fill the memory | confirmed |
| S1-SEC-04 | low | medium | Hourly downloader writes and deletes through links | confirmed |
| S1-SEC-05 | low | medium | About half of the hourly source files were accepted without a checksum; redirects may lead to any host | confirmed |
| S1-SEC-06 | low | medium | Spreadsheet formulas in CSV; control codes to the terminal | confirmed |
| S1-SEC-07 | low | medium | Full paths of this computer in reports | confirmed |
| S1-SEC-08 | low | medium | Local server: framing allowed, connections never time out | confirmed |
| S1-SEC-09 | low | high | A saved stock table proves nothing about its own content | confirmed |
| S1-SEC-10 | low | medium | CI installs unpinned packages for stage 1 | read, not run |
| S1-SEC-11 | low | medium | Every output is made readable by all users of the computer | confirmed |

## Medium

### S1-SEC-01 Results and the owner's data can be committed by accident
- Where: `.gitignore` lines 3-12; `src/microgrid/stock/output.py:164-186` (`check_destination`), used also by
  `reports/output.py:16` and `stock/store.py:39`.
- `.gitignore` covers `*.parquet`, `*.csv`, `*.xlsx`, `*.txt`, `*.tsv` and top-level `/data/`. `git check-ignore` says
  these are **not** ignored: `meter.CSV` (capitals, on Linux), `meter.xml`, `meter.json`, `meter.xls`,
  `interval.csv.gz`, `a.zip`, `outside/places.yaml`, a data root's `manifest.json`, a site folder, report `.md`/`.json`.
  `.xml` matters most: utilities commonly export meter readings (Green Button) as XML.
- The site writer refuses a folder in a repository unless told otherwise. `python -m microgrid.stock --out x.json` and
  `python -m microgrid.reports stock --out x.md` refuse only files that git already tracks.
- Proof: `test_figures_are_not_written_untracked_into_a_repository`.
- Smallest fix: use the site's rule (`reports/site/build.py:_check_git`) in `check_destination`; reserve one
  ignored folder name for private data and add the endings above, in any capitals.

### S1-SEC-02 Asking git about an output folder can run a program from that folder
- Where: `stock/output.py:182-184`; `reports/site/build.py:215-217` (`_check_git`).
- Both run `git ls-files` inside the repository that holds the output folder. Git then runs whatever that repository's
  own `.git/config` names under `core.fsmonitor`. Removing `GIT_*` variables does not prevent it.
- When it matters: `--out` lies in a folder received whole, with its `.git` (a zip, a shared drive). A normal
  `git clone` does not bring such a setting, and git refuses folders that belong to another user.
- Proof: `test_asking_git_about_a_folder_does_not_run_a_program_of_that_folder`. The site's own form of the command
  was run separately with the same result.
- Smallest fix: `git -c core.fsmonitor=false ...` in both places. `reports/stock_report.py:code_version` runs
  `git status` on the program's own repository, which is trusted; the same option there costs nothing.

## Low

### S1-SEC-03 Small files and remote answers can fill the memory
- `profiles/reduce.py:198-204`: all rows are read before their number is checked. A 264 KB file took 431 MB.
  Up to 16 are read at once. Proof: `test_a_small_file_that_unpacks_to_a_huge_one_is_refused_before_it_is_read`.
- `datasets/oedi.py`, `list_objects`: `resp.read()` has no limit, for up to 1,000 pages.
  Proof: `test_a_listing_is_read_up_to_a_limit`.
- `stock/store.py:97` and `mapping/importer.py:101` also read whole files without looking at the footer (read, not run).
- `reference/strict.py:44,54`: a refused YAML value is printed in full. A places file with nested aliases made a
  message of 58 million characters.
- Smallest fix: compare `metadata.num_rows` and `total_byte_size` with a limit before reading; `resp.read(LIMIT + 1)`;
  shorten values in messages.

### S1-SEC-04 The hourly downloader writes and deletes through links
- `datasets/timeseries.py:251-253`: the temporary name `.part-00000.parquet.part` is predictable and opened with
  `"wb"`, so a link of that name is followed and its target overwritten.
- `datasets/timeseries.py:211-219, 367-368`: `raw.tmp` may be a link. Files named like `2-0.parquet` are deleted where it leads.
- It needs someone who can already write in the data root, for example a shared or unpacked one.
- Proof: `test_a_part_file_is_not_written_through_a_link`, `test_the_folder_of_raw_files_is_not_followed_out_of_the_data_root`.
- `scripts/outside_checks.py:292-297` (`--write-tracts`) replaces any file without asking (read, not run).
- Smallest fix: use `oedi._new_part` for parts; refuse `raw.tmp` if it is a link; refuse an existing `--write-tracts` file.

### S1-SEC-05 What the checksums prove, and where a redirect may lead
- The only anchor is the store's ETag, which comes from the same host over the same connection. It shows that a file
  arrived as the store sent it, not that the store has what NREL made. The manifest's SHA-256 is worked out from the
  download itself: it finds later changes only.
- An ETag of a file uploaded in parts is not an MD5, and `_download_one` then checks the length only. In the present
  data root that is **7,089 of 13,905 hourly source files**; all 324 files under `oedi/` have an MD5. A fake store that
  served other bytes of the same length was refused with an MD5 and accepted without. HTTPS still protects the transfer.
- The raw hourly files are deleted, so they can only be checked again by a new download.
- `oedi._HttpsOnlyRedirects` checks the scheme, not the host. Proof: `test_a_redirect_to_another_host_is_refused`.
- Smallest fix: allow redirects only to the store's host; say "size only" in the manifest where there was no MD5.
  Asking S3 for its own checksums, or working out the ETag from the part size, would close the gap; neither was tried.

### S1-SEC-06 Texts from data reach spreadsheets and the terminal as they are
- `stock/output.py:212`: a group name that starts with `=` is written so; a spreadsheet reads it as a formula.
- `stock/output.py:41` and other printed texts: a saved table's `filters` reach the terminal with escape codes.
- Proof: `test_a_text_that_a_spreadsheet_would_run_is_made_harmless_in_csv`,
  `test_a_saved_table_cannot_send_control_codes_to_the_terminal`.
- Smallest fix: put `'` before text cells that start with `=`, `+`, `-`, `@`, tab or return (not numbers); replace
  control characters when a saved table is loaded.

### S1-SEC-07 Full paths of this computer in reports
- `reference/housing.py:149, 156` (known) and also **line 180** put full paths in `census.missing` of the report's JSON. On a Mac that
  includes the user's name. The site removes them (`without_folder`); `python -m microgrid.reports stock` does not.
- `datasets/inspect.py:203, 716, 745`: the inspection report states the data root, and its runbook asks the owner to paste it to the team.
- Error messages also have full paths; they go to the owner's terminal only.
- Proof: `test_a_report_does_not_say_where_the_data_is_on_this_computer`. The present manifest has no full path.
- Smallest fix: name files relative to the data root in `housing.py`; print `<data root>` in the inspection report.

### S1-SEC-08 The local server
- `reports/site/server.py:67`: the policy lacks `frame-ancestors 'none'` and `form-action 'none'`; `default-src` covers
  neither. The pages have no forms or actions, so little follows today. Proof: `test_the_pages_cannot_be_framed_by_another_site`.
- `_Handler.timeout` is None: 200 idle connections held 200 threads. Only programs on this computer can do that.
- Smallest fix: add the two directives; set `timeout = 30`.

### S1-SEC-09 A saved stock table proves nothing about its own content
- `stock/store.py:88-120`: weights doubled in the file load without a word and with the same provenance, NREL's
  checksums included. Parquet's page checksums find damage, not changes.
- Smallest fix now: say so in the runbook. To detect changes that are not deliberate, store a digest of the rows. Only
  a signature, or building the table again from the downloads, proves origin.

### S1-SEC-10 CI installs unpinned packages for stage 1
- `.github/workflows/ci.yml`, jobs `lint` and `engine`: `pip install -e ".[dev]"` takes the newest versions and ignores `uv.lock`.
  The `api` job uses its lock. `pyproject.toml` has lower bounds only, and the build needs `setuptools>=68`, not locked.
- Smallest fix: `uv sync --locked --extra dev`, as in the `api` job.

### S1-SEC-11 Every output is made readable by all users of the computer
- `stock/output.py:226`, `reports/output.py:47`, `datasets/manifest.py` (`write_manifest`): `chmod 0644`, whatever the
  user's own setting is. Harmless for NREL's data, wrong for metered data. Smallest fix: follow the umask.

## What is sound
- **YAML**: safe loaders everywhere, with duplicate keys refused where files are written by hand. No `eval`, `exec` or pickle on data.
- **Mapping profiles** can name only functions registered in `mapping/functions.py`; there is no import by name.
- **Remote names**: `..`, absolute, backslash and unprintable names are refused before anything is written; hourly names must fit a strict pattern.
- **Downloads**: bounded by the listed size, temporary names random and exclusive in `oedi.py`, time-out per read, 5 tries with growing waits,
  a stop when nothing arrives. Certificates are checked. No user name, e-mail or project name is sent.
- **Site pages**: a place name with script, image and link code came out escaped on every page. Nothing loads from outside.
  In the Markdown report it is escaped too. The JSON has it raw, which is right for JSON.
- **Server**: 127.0.0.1 only; `Host` checked; only listed files; links out of the folder, `..` and `%00` refused; GET and HEAD only.
- **Writers**: temporary file then rename; tracked files and the data root are refused.
  *Correction, 2026-12-28:* this said that `--force` replaces only an earlier report or site. That is true for the report
  and site commands. For `stock --out` and `--save-table`, `--force` replaces any untracked file with the right ending.
- **Regular expressions**: none seen with catastrophic backtracking (by reading).
- **Secrets**: no known token or key format in the 366 commits of this branch. A broader search hit only
  `docs/infrastructure.md` and `docs/handoff/wip/` among documents; those are outside stage 1 and were not judged.
- **Lock file**: all 60 packages come from PyPI and have hashes. Stage 1 fetches no code at run time.

## Not checked
- Known advisories for the locked versions: `pip-audit` is not installed, and nothing was looked up.
- macOS behaviour (case, Finder files, quarantine), network drives, power loss.
- The real store, its redirects and its checksums. `check_site_in_browser.js` was read, not run.
- Zip and Excel bombs in census and EIA files (`reference/files.py`): suspected to fill memory, not proven. The owner fetches these by hand.

## To decide before stage 2 exposes any of this over a network
1. **Where metered data lives**: a folder outside the repository and outside the NREL data root, private permissions, a refusal to
   write derived results into a repository, and whether hourly results from it count as private too.
2. **Which files are accepted from others.** Saved tables, profiles and places files should be refused as uploads, or
   treated as hostile: limits on size, rows and memory, in a separate process with a time limit.
3. **`reports serve` is not a web server for others.** It has no login, no encryption and no limits. The web app must serve pages itself.
4. **Paths from users**: no web request may choose `--out`, `--dir`, `--data-root`, `--table` or a `tract_file`. No web request may reach the git calls.
5. **Error messages**: full paths and raw values must stay in the server's log.
6. **How NREL's data is trusted**: accept the store as it is, or keep reviewed checksums in the repository.
