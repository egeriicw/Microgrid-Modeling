"""Fetch NREL's 15-minute files for a state's models and keep hourly energy by fuel and main end use (S1-8).

    python -m microgrid.profiles --product resstock --release 2025_release_1 --weather amy2018 --state DC --list

Without ``--list`` the files are fetched, reduced (``reduce.py``) and deleted, and the result is stored under
``<data root>/hourly/``. See docs/runbooks/download-hourly-profiles.md.
"""

from __future__ import annotations

import argparse
import sys
import urllib.request
from pathlib import Path

from microgrid.datasets.catalog import CatalogError, resolve_data_root
from microgrid.datasets.identity import PRODUCTS
from microgrid.datasets.manifest import _human
from microgrid.datasets.oedi import Opener, _HttpsOnlyRedirects, _urlopen, select
from microgrid.datasets.timeseries import dictionary_path, download_series, list_models, recorded_parts, series_folder
from microgrid.mapping import MappingError
from microgrid.profiles.errors import ClockError, ProfileError
from microgrid.profiles.places import read_places
from microgrid.profiles.reduce import NEGATIVE_KWH, HourlyReducer, read_units


def main(argv: list[str] | None = None, *, opener: Opener = _urlopen) -> int:
    ap = argparse.ArgumentParser(
        prog="python -m microgrid.profiles",
        description="Download NREL's 15-minute series of a state's models and keep hourly energy.",
    )
    ap.add_argument("--product", required=True, choices=PRODUCTS)
    ap.add_argument("--release", required=True, help="for example 2025_release_1")
    ap.add_argument("--weather", required=True, help="for example amy2018")
    ap.add_argument("--state", required=True, help="two-letter code")
    ap.add_argument("--data-root", default=None, help="data root (else env MICROGRID_DATA_DIR); must exist")
    ap.add_argument("--list", action="store_true", help="print file count and total size; download nothing")
    ap.add_argument("--models-file", type=Path, help="only these models: a text file with one model id per line")
    ap.add_argument("--limit", type=int, help="only the first N models (by id), for a trial")
    ap.add_argument("--workers", type=int, default=8, help="files fetched at the same time (default 8, at most 16)")
    ap.add_argument(
        "--negative-kwh",
        type=float,
        default=NEGATIVE_KWH,
        help="refuse a model if negative consumption in one of NREL's columns adds up to more than this in the year "
        f"(default {NEGATIVE_KWH:g}); smaller traces are stored as zero and recorded",
    )
    args = ap.parse_args(argv)
    if opener is _urlopen:  # process-wide, so only when this is the program that is running
        urllib.request.install_opener(urllib.request.build_opener(_HttpsOnlyRedirects))
    try:
        sel = select(args.product, args.release, args.weather, args.state)
        models = None
        if args.models_file is not None:
            models = [line.strip() for line in args.models_file.read_text().splitlines() if line.strip()]
        if args.list:
            listed = list_models(sel, opener=opener)
            absent = sorted(set(models or ()) - set(listed))
            if absent:
                raise ProfileError(f"the store has no time series for {len(absent)} models: {', '.join(absent[:5])}")
            chosen = [o for m, o in listed.items() if models is None or m in set(models)][: args.limit]
            size = sum(o.size for o in chosen)
            print(f"{sel}: {len(chosen)} models, {size:,} bytes ({_human(size)}) to fetch; only a small part is kept")
            return 0
        root = resolve_data_root(args.data_root)
        units_file = root / dictionary_path(sel)
        if not units_file.is_file():
            raise ProfileError(
                f"{units_file} is missing; it gives the units. Download the state's annual tables first, with "
                "python -m microgrid.datasets.oedi and the same options"
            )
        places = read_places(sel, root)
        reducer = HourlyReducer(
            sel.product,
            sel.release,
            sel.weather,
            sel.state,
            read_units(units_file),
            negative_kwh=args.negative_kwh,
            places=places,
        )
        result = download_series(
            sel,
            root,
            reducer,
            settings=reducer.settings,
            facts={model: place.facts for model, place in places.items()},
            models=models,
            limit=args.limit,
            workers=args.workers,
            opener=opener,
        )
        for model, why in result.failed.items():
            print(f"failed: {model}: {why}")
        kept = sum(p.stat().st_size for p in (root / series_folder(sel)).glob("part-*.parquet"))
        print(
            f"done: {result.downloaded} models fetched ({_human(result.bytes_downloaded)}), {result.skipped} already "
            f"here, {len(result.failed)} failed; {_human(kept)} kept in {series_folder(sel)}"
        )
        if result.not_tried:
            print(f"{result.not_tried} models were not tried, because the store could not be reached; run it again")
        sources = [s for p in recorded_parts(sel, root) for s in p.sources]
        tested = sum("minutes_off_est" in s.details for s in sources)
        print(
            f"clock: the daylight in {tested} of the {len(sources)} files here confirms Eastern Standard Time; the "
            "others do not show it or were stored before this was tested"
        )
        print("the state is complete" if result.complete else "the state is not complete: some models are not here")
        return 1 if result.failed else 0
    except KeyboardInterrupt:
        print("interrupted: finished parts are kept; run the same command again to continue", file=sys.stderr)
        return 130
    except (CatalogError, MappingError, ProfileError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except ClockError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except (OSError, RuntimeError) as exc:
        print(f"error: filesystem problem: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
