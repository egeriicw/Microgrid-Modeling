"""Summarise the building stock of one state.

    python -m microgrid.stock --product comstock --release 2025_release_3 --weather amy2018 --state DC \\
        --data-root /path/to/data --by building_use --out stock.csv

The files must have been downloaded with ``python -m microgrid.datasets.oedi``. ``--save-table md.parquet`` keeps the
stock table, and ``--table md.parquet`` summarises it later without the files. Known problems with the data are printed
before the figures. Exits with 2 if anything is refused.

Of the package, only this command looks into ``microgrid.reference``, for those problems and for the states' codes.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from microgrid.datasets.catalog import DATA_ROOT_ENV, CatalogError, resolve_data_root
from microgrid.datasets.identity import PRODUCTS
from microgrid.datasets.outputs import ALLOW_OPTION
from microgrid.datasets.pathsafety import is_inside
from microgrid.reference import DataWarning, ReferenceDataError, warnings_for
from microgrid.reference.states import STATE_FIPS
from microgrid.stock.errors import StockError
from microgrid.stock.output import check_destination, format_summary, printable, write_summary
from microgrid.stock.store import DOWNLOADS, check_table_destination, load_stock_table, save_stock_table
from microgrid.stock.summary import (
    DEFAULT_MAX_SINGLE_MODEL_SHARE,
    DEFAULT_MIN_MODELS,
    DEFAULT_RESAMPLES,
    DEFAULT_SEED,
    summarize,
)
from microgrid.stock.table import StockTable, build_stock_table

_SOURCE = ("product", "release", "weather", "state")
DEFAULT_MEASURES = ("floor_area", "annual_energy.electricity.total", "annual_energy.natural_gas.total")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        prog="python -m microgrid.stock", description="Weighted summaries of one state's building stock, with ranges."
    )
    ap.add_argument("--product", choices=PRODUCTS, help="needed, with the next three, unless --table is given")
    ap.add_argument("--release", help="for example 2025_release_1")
    ap.add_argument("--weather", help="for example amy2018")
    ap.add_argument("--state", help="two-letter code")
    ap.add_argument(
        "--table",
        type=Path,
        help="summarise this .parquet file made with --save-table, not the downloads. It is refused if its content was "
        "changed by accident or a careless edit; that does not detect a determined forger, so use only files whose "
        "origin you know. A loaded table is not compared with the downloads again",
    )
    ap.add_argument(
        "--accept-other-versions",
        action="store_true",
        help="read a --table that was made with another version of the ontology or the mapping profile, or before it "
        "could be checked for changes. The output says what differs. A profile this program does not have is refused",
    )
    ap.add_argument(
        "--county", action="append", help="only this county, by five-digit census code such as 42101; repeatable"
    )
    ap.add_argument("--data-root", default=None, help="data root (else env MICROGRID_DATA_DIR)")
    ap.add_argument(
        "--by",
        action="append",
        default=[],
        help="concept to group by: a category such as building_use, or a location such as --by location_county "
        "(also location_puma; location_place for ResStock; location_tract for ComStock); repeat to cross several",
    )
    ap.add_argument("--measure", action="append", help=f"number concept; repeatable (default: {DEFAULT_MEASURES})")
    ap.add_argument("--seed", type=int, default=DEFAULT_SEED, help="for the ranges (default %(default)s)")
    ap.add_argument("--resamples", type=int, default=DEFAULT_RESAMPLES, help="default %(default)s")
    ap.add_argument(
        "--min-models", type=int, default=DEFAULT_MIN_MODELS, help="fewer models give no range (default %(default)s)"
    )
    ap.add_argument(
        "--max-single-model-share",
        type=float,
        default=DEFAULT_MAX_SINGLE_MODEL_SHARE,
        help="mark a figure when groups of three models or fewer leave out more than this share of its variation "
        "(default %(default)s)",
    )
    ap.add_argument("--out", type=Path, default=None, help="also write the figures to this .csv or .json file")
    ap.add_argument(
        "--save-table",
        type=Path,
        help="also save the stock table (after --county) to this .parquet file; never among the downloads",
    )
    ap.add_argument("--force", action="store_true", help="replace the --out or --save-table file if it exists")
    ap.add_argument(
        ALLOW_OPTION,
        action="store_true",
        help="let --out and --save-table be in a git repository (never a file that git tracks)",
    )
    args = ap.parse_args(argv)
    absent = [f"--{name}" for name in _SOURCE if getattr(args, name) is None]
    if args.table is None and absent:
        ap.error(f"the following arguments are required: {', '.join(absent)} (or --table)")
    try:
        if args.state is not None and args.state.upper() not in STATE_FIPS:
            raise StockError(f"{args.state!r} is not a state code; give two letters, such as DC or OH")
        # A saved table needs no data root, but if one is known, nothing is written into it.
        known = args.data_root or os.environ.get(DATA_ROOT_ENV)
        root = resolve_data_root(args.data_root) if args.table is None or known else None
        if args.save_table is not None:
            check_table_destination(args.save_table, overwrite=args.force, allow_in_repository=args.allow_in_repository)
            if root is not None and is_inside(root / DOWNLOADS, args.save_table):
                raise StockError(
                    f"cannot write {args.save_table}: it is among the downloaded files, which are only read"
                )
        if args.out is not None:  # before the work, not after it
            check_destination(args.out, overwrite=args.force, allow_in_repository=args.allow_in_repository)
            if root is not None and is_inside(root, args.out):
                raise StockError(f"cannot write {args.out}: it is inside the data root, which is only read")
        if args.table is not None:
            stock = _load(args)
        else:
            assert root is not None
            stock = build_stock_table(args.product, args.release, args.weather, args.state, root)
        if args.county:
            stock = stock.in_counties(args.county)
        if args.save_table is not None:
            save_stock_table(stock, args.save_table, overwrite=args.force, allow_in_repository=args.allow_in_repository)
        summary = summarize(
            stock,
            by=args.by,
            measures=args.measure or DEFAULT_MEASURES,
            resamples=args.resamples,
            seed=args.seed,
            min_models=args.min_models,
            max_single_model_share=args.max_single_model_share,
        )
        if args.out is not None:
            write_summary(
                summary,
                stock.provenance,
                args.out,
                overwrite=args.force,
                allow_in_repository=args.allow_in_repository,
            )
        print(format_summary(summary, stock.provenance, _known_problems(stock), stock.load_remarks))
        if written := [str(path) for path in (args.out, args.save_table) if path is not None]:
            print("\n" + "\n".join(f"wrote {path}" for path in written))
        return 0
    except (StockError, CatalogError, ReferenceDataError) as exc:
        print(printable(f"error: {exc}"), file=sys.stderr)
    except (OSError, RuntimeError) as exc:
        print(printable(f"error: filesystem problem: {exc}"), file=sys.stderr)
    return 2


def _known_problems(stock: StockTable) -> list[DataWarning]:
    """The registered warnings about the state and about any county that the table has rows of."""
    counties = stock.table["location_county"]
    here, unknown = set(counties.dropna().astype(str)), bool(counties.isna().any())
    found = warnings_for(stock.provenance.product, stock.provenance.state)
    return [w for w in found if w.county is None or w.county in here or unknown]


def _load(args: argparse.Namespace) -> StockTable:
    """The saved table, which must be of the product, release, weather and state named, where they are."""
    stock = load_stock_table(args.table, accept_other_versions=args.accept_other_versions)
    for name in _SOURCE:
        asked, held = getattr(args, name), getattr(stock.provenance, name)
        if asked is not None and asked.lower() != held.lower():
            raise StockError(f"{args.table} is a table of {name} {held}, not {asked}")
    return stock


if __name__ == "__main__":
    raise SystemExit(main())
