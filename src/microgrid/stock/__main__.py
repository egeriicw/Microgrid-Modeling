"""Summarise the building stock of one state.

    python -m microgrid.stock --product comstock --release 2025_release_3 --weather amy2018 --state DC \\
        --data-root /path/to/data --by building_use --out stock.csv

The files must have been downloaded with ``python -m microgrid.datasets.oedi``. Exits with 2 if anything is refused.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from microgrid.datasets.catalog import CatalogError, resolve_data_root
from microgrid.datasets.identity import PRODUCTS
from microgrid.datasets.pathsafety import is_inside
from microgrid.stock.errors import StockError
from microgrid.stock.output import check_destination, format_summary, write_summary
from microgrid.stock.summary import (
    DEFAULT_MAX_SINGLE_MODEL_SHARE,
    DEFAULT_MIN_MODELS,
    DEFAULT_RESAMPLES,
    DEFAULT_SEED,
    summarize,
)
from microgrid.stock.table import build_stock_table

DEFAULT_MEASURES = ("floor_area", "annual_energy.electricity.total", "annual_energy.natural_gas.total")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        prog="python -m microgrid.stock", description="Weighted summaries of one state's building stock, with ranges."
    )
    ap.add_argument("--product", required=True, choices=PRODUCTS)
    ap.add_argument("--release", required=True, help="for example 2025_release_1")
    ap.add_argument("--weather", required=True, help="for example amy2018")
    ap.add_argument("--state", required=True, help="two-letter code")
    ap.add_argument(
        "--county", action="append", help="only this county, by five-digit census code such as 42101; repeatable"
    )
    ap.add_argument("--data-root", default=None, help="data root (else env MICROGRID_DATA_DIR)")
    ap.add_argument("--by", action="append", default=[], help="category concept to group by; repeat to cross several")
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
    ap.add_argument("--force", action="store_true", help="replace the --out file if it exists")
    args = ap.parse_args(argv)
    try:
        root = resolve_data_root(args.data_root)
        if args.out is not None:  # before the work, not after it
            check_destination(args.out, overwrite=args.force)
            if is_inside(root, args.out):
                raise StockError(f"cannot write {args.out}: it is inside the data root, which is only read")
        stock = build_stock_table(args.product, args.release, args.weather, args.state, root)
        if args.county:
            stock = stock.in_counties(args.county)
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
            write_summary(summary, stock.provenance, args.out, overwrite=args.force)
        print(format_summary(summary, stock.provenance))
        if args.out is not None:
            print(f"\nwrote {args.out}")
        return 0
    except (StockError, CatalogError) as exc:
        print(f"error: {exc}", file=sys.stderr)
    except (OSError, RuntimeError) as exc:
        print(f"error: filesystem problem: {exc}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
