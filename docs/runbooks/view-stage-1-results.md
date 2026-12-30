# Runbook: see the stage 1 results in a browser

This makes a small website of the stage 1 results, one page per place, and opens it on your own computer. It shows the
[stock reports](./make-a-stock-report.md) as tables and charts, and the hourly electricity of the places that have it.

The site is only for looking. It changes nothing in your data folder, needs no internet, and sends nothing anywhere.
Nobody else can open it: it answers only to browsers on the same computer.

## Before you start

You need what the [stock report](./make-a-stock-report.md#before-you-start) needs, for each state you want to see. For
the hourly charts, also the [hourly profiles](./download-hourly-profiles.md) of the counties. Without them, the
page of the place says that there is no hourly data.

## Make the site

From the repository folder:

```bash
uv run --extra dev python -m microgrid.reports site --all-places --state MD \
    --census-vintage 2015-2019 --data-root ~/microgrid-data --out ~/stage-1-site
```

It prints a line for each place as it goes. Allow about half a minute for a place.

| Option | Meaning |
|---|---|
| `--place` | One or more keys of places in `outside/places.yaml`, such as `--place dc cleveland` |
| `--all-places` | Every place in that file. Give this or `--place` |
| `--state` | One or more two-letter codes, for whole states. Can be added to either |
| `--census-vintage` | The five years of the census survey that homes are counted by |
| `--out` | The folder to write. It must be new or empty, and cannot be inside the data folder. A folder inside a git repository, such as this project's, is refused |
| `--allow-in-repository` | Accept a folder inside a git repository after all. One in which git tracks files is still refused |
| `--data-root` | The data folder. You can set `MICROGRID_DATA_DIR` instead |
| `--seed` | The starting number for the random draws behind the ranges |
| `--force` | Replace an earlier site in that folder. Files that the site did not make are left alone. The new site is made whole beside the old one and then takes its place, so a run that fails leaves the old one as it was |

If anything is wrong, it prints one line that starts with `error:`, writes no site and ends with code 2.

## Open it

```bash
uv run --extra dev python -m microgrid.reports serve --dir ~/stage-1-site
```

Then open the address it prints, `http://127.0.0.1:8000/`. Stop it with Ctrl+C. If another program uses that number, add
`--port 8010`. You can also open `index.html` in the folder directly.

## What is on it

- **All places**: a card per place with the main figures and the number of data warnings.
- **A place**: the warnings in full at the top, then five parts.
  - *Overview*: the headline figures, what they mean, and the state's totals beside what utilities sold.
  - *Homes* and *Commercial*: charts first, then every table of the report.
  - *Hourly*: when electricity is used. The highest hour, that day, average days in January and July, each month, and the
    load-duration curve (the hours of the year in order, highest first). Read the box beside the charts.
  - *Method and sources*: how the place was selected, which figures have no range, and where the data is from.
- **Method and sources**: the same for all places in short, with links to each report as text and as data.

Point at a mark such as `(fixed)` or `[few models]`, or tap it, to see what it means. A click on `[warning 1]` goes to the
warning. The dark line across the end of a bar is the range: how far the figure could move if NREL had simulated other
buildings. It is not the accuracy of the figure.

If the annual electricity has a data warning, the hourly figures made from it have the same mark: beside the figure in the
headline and in the table of the highest hours, and in one line above each chart and each chart's table.

## Which figures are the site's own

The annual figures are the report's, word for word. The hourly tab has figures that are in no report. They come from
NREL's hours for each model, multiplied by the model's weight and added up. The site then only picks the highest hours,
adds up months, averages days and sorts. It has no ranges for them, and every place has the same caution about that beside its highest
hour.

- Each time, the hours are compared with the annual electricity of the same models. If they differ by more than 0.01%, no
  site is made.
- A few models have no hourly data, because the download refused their files. If they have less than 1% of the electricity
  of homes, or of commercial buildings, they are left out and the page says how much is missing. If they have more, there
  are no charts.
- If the hourly data of a place is damaged or unfinished, its page says so and what was found, and has no hourly charts.
  The rest of the site is made.
- A city has no hourly charts of its own; its page leads to that of its county.

## Check the site in a browser (for developers)

The tests read the pages but do not see them. After a change to the style or the script of the site, make a site and run:

```bash
node scripts/check_site_in_browser.js ~/stage-1-site
```

It opens every page at 1440, 390 and 320 pixels wide (other widths can be given after the folder). It checks that each tab
shows its own part, that range lines and warnings can be seen, that no text overlaps, that explanations stay open under
the pointer, and that nothing is loaded from outside. It prints each problem and ends with code 1 if there is one, and
with 2 if it could not check. It needs Node and the package `playwright` with its Chromium, and installs nothing. It is
not part of the tests.

Code: `src/microgrid/reports/site/`.
