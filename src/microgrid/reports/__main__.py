"""Write a report on the building stock of a place.

    python -m microgrid.reports stock --place cleveland --census-vintage 2015-2019 --data-root /path/to/data \\
        --out cleveland.md

Writes the report and, beside it, a .json file of the same name with every figure unrounded. Exits with 2 if anything
is refused.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

from microgrid.datasets.catalog import CatalogError, resolve_data_root
from microgrid.reference import ReferenceDataError
from microgrid.reports.errors import ReportError
from microgrid.reports.output import check_output, write_report
from microgrid.reports.stock_report import build_stock_report
from microgrid.stock import DEFAULT_SEED, StockError


def _vintage(value: str) -> int:
    """2015-2019 -> 2019, the last of the survey's five years."""
    years = re.fullmatch(r"([0-9]{4})-([0-9]{4})", value)
    if not years or int(years[2]) - int(years[1]) != 4:
        raise argparse.ArgumentTypeError(f"give the survey's five years, such as 2015-2019, not {value!r}")
    return int(years[2])


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m microgrid.reports", description="Reports on a place.")
    stock = ap.add_subparsers(dest="report", required=True).add_parser(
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
    args = ap.parse_args(argv)
    try:
        root = resolve_data_root(args.data_root)
        check_output(args.out, root, overwrite=args.force)  # before the work, not after it
        report = build_stock_report(
            root,
            place=args.place,
            state=args.state,
            census_vintage=args.census_vintage,
            seed=args.seed,
            scale_homes_to_census=args.scale_homes_to_census,
        )
        for path in write_report(report, args.out, root, overwrite=args.force):
            print(f"wrote {path}")
        return 0
    except (ReportError, StockError, ReferenceDataError, CatalogError) as exc:
        print(f"error: {exc}", file=sys.stderr)
    except (OSError, RuntimeError) as exc:
        print(f"error: filesystem problem: {exc}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
