"""Write a report on the building stock of a place.

    python -m microgrid.reports stock --place cleveland --census-vintage 2015-2019 --data-root /path/to/data \\
        --out cleveland.md

Writes the report and, beside it, a .json file of the same name with every figure unrounded. Exits with 2 if anything
is refused.

    python -m microgrid.reports site --all-places --census-vintage 2015-2019 --data-root /path/to/data --out site
    python -m microgrid.reports serve --dir site

The first writes a website of the results of many places, the second shows it in a browser on this computer.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

from microgrid.datasets.catalog import CatalogError, resolve_data_root
from microgrid.datasets.outputs import ALLOW_OPTION
from microgrid.reference import ReferenceDataError
from microgrid.reports.errors import ReportError
from microgrid.reports.output import check_output, write_report
from microgrid.reports.site import build_site, make_server
from microgrid.reports.stock_report import build_stock_report
from microgrid.stock import DEFAULT_SEED, StockError


def _vintage(value: str) -> int:
    """2015-2019 -> 2019, the last of the survey's five years."""
    years = re.fullmatch(r"([0-9]{4})-([0-9]{4})", value)
    if not years or int(years[2]) - int(years[1]) != 4:
        raise argparse.ArgumentTypeError(f"give the survey's five years, such as 2015-2019, not {value!r}")
    return int(years[2])


def _serve(folder: Path, port: int) -> int:
    with make_server(folder, port) as server:
        print(f"open http://127.0.0.1:{server.server_port}/ in a browser on this computer; Ctrl+C stops", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("stopped")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m microgrid.reports", description="Reports on a place.")
    commands = ap.add_subparsers(dest="report", required=True)
    stock = commands.add_parser(
        "stock", help="the homes and commercial buildings of a place, and the electricity and gas they use"
    )
    where = stock.add_mutually_exclusive_group(required=True)
    where.add_argument("--place", help="key of a place in outside/places.yaml under the data root")
    where.add_argument("--state", help="two-letter code, for a whole state")
    stock.add_argument("--data-root", default=None, help="data root (else env MICROGRID_DATA_DIR)")
    stock.add_argument(
        "--census-vintage", required=True, type=_vintage, help="years of the census survey, such as 2015-2019"
    )
    stock.add_argument("--out", required=True, type=Path, help="the report to write, ending in .md")
    stock.add_argument("--seed", type=int, default=DEFAULT_SEED, help="for the ranges (default %(default)s)")
    stock.add_argument(
        "--scale-homes-to-census",
        action="store_true",
        help="multiply the energy totals of homes by the census count of homes over NREL's",
    )
    stock.add_argument("--force", action="store_true", help="replace an earlier report")
    stock.add_argument(
        ALLOW_OPTION, action="store_true", help="let --out be in a git repository (never a file that git tracks)"
    )
    site = commands.add_parser("site", help="a website of the reports of many places, with hourly electricity")
    several = site.add_mutually_exclusive_group()
    several.add_argument("--place", nargs="+", action="extend", default=[], help="keys in outside/places.yaml")
    several.add_argument("--all-places", action="store_true", help="every place in outside/places.yaml")
    site.add_argument("--state", nargs="+", action="extend", default=[], help="two-letter codes, for whole states")
    site.add_argument("--data-root", default=None, help="data root (else env MICROGRID_DATA_DIR)")
    site.add_argument(
        "--census-vintage", required=True, type=_vintage, help="years of the census survey, such as 2015-2019"
    )
    site.add_argument("--out", required=True, type=Path, help="the folder to write")
    site.add_argument("--seed", type=int, default=DEFAULT_SEED, help="for the ranges (default %(default)s)")
    site.add_argument("--force", action="store_true", help="replace an earlier site")
    site.add_argument(
        "--allow-in-repository",
        action="store_true",
        help="let --out be a folder in a git repository (never one in which git tracks files)",
    )
    serve = commands.add_parser("serve", help="show a site in a browser, on this computer only")
    serve.add_argument("--dir", required=True, type=Path, help="the folder of the site")
    serve.add_argument("--port", type=int, default=8000, help="(default %(default)s)")
    args = ap.parse_args(argv)
    if args.report == "site" and not (args.place or args.all_places or args.state):
        site.error("give --place, --all-places or --state")
    try:
        if args.report == "serve":
            return _serve(args.dir, args.port)
        root = resolve_data_root(args.data_root)
        if args.report == "site":
            files = build_site(
                root,
                args.out,
                places=args.place,
                all_places=args.all_places,
                states=args.state,
                census_vintage=args.census_vintage,
                seed=args.seed,
                overwrite=args.force,
                allow_in_repository=args.allow_in_repository,
                say=lambda message: print(message, flush=True),
            )
            print(f"wrote {len(files)} files; to see them: python -m microgrid.reports serve --dir {args.out}")
            return 0
        options = {"overwrite": args.force, "allow_in_repository": args.allow_in_repository}
        check_output(args.out, root, **options)  # before the work, not after it
        report = build_stock_report(
            root,
            place=args.place,
            state=args.state,
            census_vintage=args.census_vintage,
            seed=args.seed,
            scale_homes_to_census=args.scale_homes_to_census,
        )
        for path in write_report(report, args.out, root, **options):
            print(f"wrote {path}")
        return 0
    except (ReportError, StockError, ReferenceDataError, CatalogError) as exc:
        print(f"error: {exc}", file=sys.stderr)
    except (OSError, RuntimeError) as exc:
        print(f"error: filesystem problem: {exc}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
