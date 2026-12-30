"""Check the hourly profiles under the data root against NREL's annual tables (S1-8).

    uv run --extra dev python scripts/check_hourly_profiles.py --data-root /path/to/data --state DC

Run by hand after a download; not part of CI, because it needs the files that ``python -m microgrid.datasets.oedi`` and
``python -m microgrid.profiles`` store. Reads only. Exits with 1 if a check fails. ``--county 42101`` (can be repeated)
checks one place instead of the whole state: all its models, with their weights there. ``--refused comstock:123`` names
a model that the download refused: the rest is compared without it, and a state that lacks only such models counts as
complete. ``--partial`` is for a trial download: only the models that are here are compared, and totals are not.

Tolerances are the most that rounding can explain, with nothing added:

  * NREL rounds the annual figures: to 0.001 million Btu in ResStock, to 0.01 GJ in ComStock. Half a step each.
  * NREL rounds every 15-minute value to 0.00001 kWh: half a step each, 35,040 times.
  * Values are 32-bit numbers in NREL's files and in ours: 1 part in 16.8 million, twice.

Where hours below zero were stored as zero, the manifest says how much that added to the year, and it is taken off
before comparing.

One difference is not rounding, and is printed whenever it is there. In ComStock's time series every fuel except
electricity is 0.06695% higher than in its annual table, in every model. A best fit over the DC models gives a ratio of
1.00066953 for natural gas, with an uncertainty of 2 in the last digit. That is what comes of converting energy to the
older thermochemical Btu (1,054.35 J) and back as if it were the international Btu (1,055.056 J): 1.00066947. The store
keeps the series as published. The check expects exactly this ratio, so that any other difference still fails.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from microgrid.datasets.manifest import arrival_checks
from microgrid.datasets.oedi import LAYOUTS, Selection, select
from microgrid.datasets.timeseries import RAW_FOLDER, SeriesState, Source, recorded_parts, recorded_state, series_folder
from microgrid.profiles import ProfileError, load_profiles
from microgrid.profiles.clock import MAX_MINUTES_OFF, MAX_MINUTES_OFF_AT_STATION
from microgrid.profiles.reduce import (
    ANNUAL,
    FLOAT32,
    HALF_STEP,
    HOURLY,
    OTHER_USES,
    SPLIT,
    kept_columns,
    rounding_allowance,
)
from microgrid.stock.errors import StockError
from microgrid.stock.table import build_stock_table

ANNUAL_HALF_STEP = {"resstock": 0.29307107 / 2, "comstock": 1 / 0.36 / 2}  # kWh
BTU_INTERNATIONAL, BTU_THERMOCHEMICAL = 1055.05585262, 1054.35  # joules
BTU_RATIO = BTU_INTERNATIONAL / BTU_THERMOCHEMICAL
CHANCE_DEVIATIONS = 4  # allowed for a state's total, in standard deviations of the summed rounding errors
STATE_SHARE = 1e-6  # and this much of the total, for the 32-bit numbers and the weights
# Weighted electricity of all homes and of all commercial buildings, kWh: the stock tables' figures of S1-7.
KNOWN_ELECTRICITY = {("resstock", "DC"): 2_942_668_744, ("comstock", "DC"): 6_157_578_968}
TRACE_SHOWN = 0.1  # kWh a year; smaller traces of negative consumption are only counted
SAME_CLOCK = "hour beginning, Eastern Standard Time"


@dataclass
class Verdict:
    ok: bool = True

    def __call__(self, what: str, good: bool) -> bool:
        print(f"[{'ok' if good else 'FAILED'}] {what}")
        self.ok &= bool(good)
        return bool(good)


def expected_ratio(product: str, fuel: str) -> float:
    return BTU_RATIO if product == "comstock" and fuel != "electricity" else 1.0


def tolerance(product: str, annual: np.ndarray, source_columns: int = 1) -> np.ndarray:
    """The most that rounding can put between the sum of a year's hours and the annual figure, in kWh.

    ``source_columns``: how many of NREL's columns were added up for the figure.
    """
    return source_columns * (ANNUAL_HALF_STEP[product] + 35_040 * HALF_STEP) + 2 * FLOAT32 * np.abs(annual)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check hourly profiles against NREL's annual tables.")
    ap.add_argument("--data-root", required=True, type=Path)
    ap.add_argument("--state", required=True, help="two-letter code")
    ap.add_argument("--product", choices=sorted(ANNUAL_HALF_STEP), action="append", help="default: both")
    ap.add_argument("--county", action="append", help="only this place: a five-digit census code; can be repeated")
    ap.add_argument(
        "--refused",
        action="append",
        help="a model the download refused, as product:id (resstock:130280); the rest is compared without it; can be "
        "repeated",
    )
    ap.add_argument("--partial", action="store_true", help="a trial download: do not expect every model")
    args = ap.parse_args(argv)
    refused = [r.partition(":")[::2] for r in args.refused or []]
    if any(p not in ANNUAL_HALF_STEP or not m for p, m in refused):
        ap.error("--refused takes product:id, for example resstock:130280")
    ok = True
    hours: dict[str, pd.Series] = {}
    for key in LAYOUTS:
        if args.product and key[0] not in args.product:
            continue
        verdict = Verdict()
        try:
            sel = select(*key, args.state)
            hours[key[0]] = _check(
                sel, args.data_root, args.partial, args.county or [], [m for p, m in refused if p == key[0]], verdict
            )
        except (ProfileError, StockError, ValueError, OSError) as exc:
            verdict(f"{key[0]}: {exc}", False)
        ok &= verdict.ok
    if len(hours) > 1:
        print(f"\n===== {' and '.join(hours)} together =====")
        _peak(pd.concat(list(hours.values()), axis=1).sum(axis=1))
    print("\nALL CHECKS PASSED" if ok else "\nSOME CHECKS FAILED")
    return 0 if ok else 1


def _check(
    sel: Selection, root: Path, partial: bool, counties: list[str], refused: list[str], verdict: Verdict
) -> pd.Series:
    """Weighted electricity of every hour."""
    product = sel.product
    place = f"{sel.state}, county {' '.join(counties)}" if counties else sel.state
    print(f"\n===== {product}, {place} =====")
    table = build_stock_table(product, sel.release, sel.weather, sel.state, root).table
    all_models = set(table["model_id"])
    if counties:
        absent_counties = sorted(set(counties) - set(table["location_county"]))
        if absent_counties:
            raise ValueError(f"no models in county {absent_counties} of {sel.state}")
        table = table[table["location_county"].isin(counties)]
    if refused:
        table = _without(table, refused)
    columns = kept_columns(product, sel.release, sel.weather)
    annual_of = {c: ANNUAL + c.removeprefix(HOURLY) for c in columns if not c.endswith(OTHER_USES)}
    by_model = table.groupby("model_id", observed=True)
    varies = [a for a in annual_of.values() if (by_model[a].nunique(dropna=False) > 1).any()]
    verdict("each model has one annual figure per concept in all its rows", not varies)
    annual = by_model[list(annual_of.values())].first()
    weights = by_model["weight"].sum()

    state, parts = recorded_state(sel, root), recorded_parts(sel, root)
    here = sorted((s.model_id for p in parts for s in p.sources), key=int)
    size = sum(p.entry.size for p in parts)
    print(f"  {len(here):,} models in {len(parts)} files, {size:,} bytes ({size / max(len(here), 1):,.0f} per model)")
    print(f"  sources {arrival_checks(p.entry for p in parts)}")
    if not here:
        raise ValueError(f"no hourly profiles of {product} for {sel.state} under {root}")
    if refused:
        verdict("the models named as refused are not stored", not set(refused) & set(here))
    verdict("no model is stored twice", len(set(here)) == len(here))
    verdict("no raw files are left", not (root / series_folder(sel) / RAW_FOLDER).exists())
    verdict("every model stored is in the annual table", set(here) <= all_models)
    here = [m for m in here if m in annual.index]
    if counties:
        print(f"  {len(here):,} of them stand for this place")
    sources = {s.model_id: s for p in parts for s in p.sources}
    _traces([sources[m] for m in here])
    off = [d["minutes_off_est"] for m in here if "minutes_off_est" in (d := sources[m].details)]
    print(f"  the daylight in {len(off):,} files shows their clock; for the rest it was not tested or cannot be seen")
    if off:
        worst_clock = max(off, key=abs)
        allowed = MAX_MINUTES_OFF_AT_STATION if product == "resstock" else MAX_MINUTES_OFF
        verdict(
            f"their clock is Eastern Standard Time (noon by the sun at most {abs(worst_clock):.0f} minutes from where "
            f"it should be, {allowed:.0f} allowed)",
            abs(worst_clock) <= allowed,
        )
    if not partial:
        absent = sorted(set(annual.index) - set(here), key=int)
        verdict(f"every model of the annual table is stored ({len(absent)} are not: {absent[:5]})", not absent)
        if not counties:
            _complete(state, set(sources), refused, verdict)
    annual, weights = annual.loc[here], weights.loc[here]
    if not partial:
        unused = [f"{ANNUAL}other.total"] if f"{ANNUAL}other.total" in table else []
        verdict("fuels that the series do not have are zero in the annual table", not table[unused].to_numpy().any())

    print("  sum of the hours against the annual figure, kWh; 'off' is after the known ratio, if there is one")
    state_hours: dict[str, np.ndarray] = {}
    totals: dict[str, np.ndarray] = {}
    whole = True  # every hour there, and no consumption below zero
    for column in columns:
        many = load_profiles(here, product, sel.state, root, columns=[column], release=sel.release, weather=sel.weather)
        values = many.values[column].astype(np.float64)
        fuel, use = column.split(".")[1:]
        if values.shape != (len(here), 8760) or not many.provenance.time_convention.startswith(SAME_CLOCK):
            whole = verdict(f"{column}: 8,760 hours on the expected clock", False)
        bad = ~np.isfinite(values).all(axis=1)
        if use not in ("net", "pv"):
            bad |= (values < 0).any(axis=1)
        if bad.any():
            whole = verdict(f"{column}: gaps or negative consumption in {_some(np.array(here)[bad])}", False)
        state_hours[column] = weights.to_numpy(float) @ values
        if column.split(".")[1] in SPLIT and use not in ("net", "pv"):
            if use == "total":
                totals[fuel] = values.copy()
            else:
                totals[fuel] -= values
        if use != OTHER_USES:
            zeroed = np.array([sources[m].details.get("zeroed_kwh", {}).get(column, 0.0) for m in here])
            _against_annual(product, column, values.sum(axis=1) - zeroed, annual[annual_of[column]], verdict)
            if not partial:
                ours = state_hours[column].sum() - float(weights.to_numpy(float) @ zeroed)
                known = None if counties else sel.state
                _state_total(product, known, column, ours, annual[annual_of[column]], weights, verdict)
    verdict("8,760 hours for every model, with no gap and no negative consumption", whole)
    for fuel, left in totals.items():
        full = load_profiles(here, product, sel.state, root, columns=[f"{HOURLY}{fuel}.total"]).values
        size_now = full[f"{HOURLY}{fuel}.total"].astype(np.float64)
        # Clipping at zero, by at most the source's rounding in the columns that were added up; and our own 32 bits.
        slack = rounding_allowance(4, len(SPLIT[fuel]) + 2, size_now) + 2 * FLOAT32 * size_now
        mine = [sources[m].details.get("zeroed_kwh", {}).items() for m in here]
        slack += np.array([sum(z for c, z in items if c.startswith(f"{HOURLY}{fuel}.")) for items in mine])[:, None]
        worst = np.abs(left).max()
        verdict(
            f"{fuel}: end uses add up to the total in every hour (worst {worst:.6f} kWh)", (np.abs(left) <= slack).all()
        )
    electricity = pd.Series(state_hours[f"{HOURLY}electricity.total"], index=many.hours)
    _peak(electricity)
    return electricity


def _complete(state: SeriesState | None, stored: set[str], refused: list[str], verdict: Verdict) -> None:
    """Whether the whole state was downloaded, but for the models named as refused: those can never be stored."""
    what = "the download is recorded as complete"
    if state is None or state.complete or not refused:
        verdict(what, state is not None and state.complete)
        return
    missing = set(state.models) - stored
    others = sorted(missing - set(refused), key=int)
    if missing and not others:
        verdict(f"{what} but for the models named as refused: {', '.join(sorted(missing, key=int))}", True)
    else:
        verdict(what + (f" (also missing: {_some(np.array(others))})" if others else ""), False)


def _without(table: pd.DataFrame, refused: list[str]) -> pd.DataFrame:
    """The table without these models. Says what is missing from every figure that follows."""
    out = table["model_id"].isin(refused)
    if set(refused) - set(table["model_id"]):
        raise ValueError(f"no such models here: {sorted(set(refused) - set(table['model_id']))}")
    electricity = table[f"{ANNUAL}electricity.total"] * table["weight"]
    share = electricity[out].sum() / electricity.sum()
    print(
        f"  LEFT OUT of all that follows, because the download refused them: models {', '.join(sorted(refused))}; "
        f"{table['weight'][out].sum() / table['weight'].sum():.3%} of the weight, {share:.3%} of the electricity"
    )
    return table[~out]


def _traces(sources: list[Source]) -> None:
    """Models with negative consumption in NREL's file. Older records have it in words only."""
    small = 0
    for source in (s for s in sources if s.note):
        negative = source.details.get("negative_kwh")
        if negative is not None and max(negative.values()) <= TRACE_SHOWN:
            small += 1
            continue
        added = source.details.get("zeroed_kwh")
        extra = f"; stored year higher by {added}" if added else ""
        print(f"  model {source.model_id}: {source.note}{extra}")
    if small:
        print(f"  {small} more models with traces of negative consumption of at most {TRACE_SHOWN} kWh a year")


def _against_annual(product: str, column: str, ours: np.ndarray, annual: pd.Series, verdict: Verdict) -> None:
    fuel, use = column.split(".")[1:]
    theirs = annual.to_numpy(float)
    ratio = expected_ratio(product, fuel)
    parts = 2 if product == "resstock" and use == "heating" else 1  # main heating and heat pump backup
    off, allowed = np.abs(ours / ratio - theirs), tolerance(product, theirs, parts)
    i = int(np.argmax(off))
    raw = np.abs(ours - theirs)
    line = f"{column}: at most {off[i]:.3f} off, {allowed[i]:.3f} allowed there"
    line += f" (model {annual.index[i]}, {theirs[i]:,.0f} a year)"
    if ratio != 1 and theirs.any():
        share = ours.sum() / theirs.sum() - 1
        line += f"; as published {share:+.5%} in all, at most {raw.max():,.1f} kWh"
    if not verdict(line, (off <= allowed).all()):
        for j in np.argsort(-(off / allowed))[: min(10, int((off > allowed).sum()))]:
            print(f"    model {annual.index[j]}: hours {ours[j]:,.3f}, annual {theirs[j]:,.3f}, off {off[j]:.3f}")
        print(f"    {(off > allowed).sum()} models in all")


def _state_total(
    product: str, state: str | None, column: str, ours: float, annual: pd.Series, weights: pd.Series, verdict: Verdict
) -> None:
    ratio = expected_ratio(product, column.split(".")[1])
    theirs, used = float(annual @ weights), weights[annual != 0]
    known = KNOWN_ELECTRICITY.get((product, state or "")) if column == f"{HOURLY}electricity.total" else None
    if known is not None:
        verdict(f"  the annual table's weighted electricity is {known:,} kWh", round(theirs) == known)
    # Rounding goes up as often as down, so over a state it nearly cancels. What chance leaves has this deviation.
    deviation = np.sqrt((used**2).sum() / 3) * tolerance(product, np.zeros(1))[0]
    allowed = CHANCE_DEVIATIONS * deviation + STATE_SHARE * abs(theirs)
    note = " as published" if ratio != 1 else ""
    verdict(
        f"  weighted, all of them: {ours:,.0f} kWh, annual table {theirs:,.0f} ({_share(ours, theirs)}{note}); "
        f"{abs(ours / ratio - theirs):,.0f} off, {allowed:,.0f} allowed",
        abs(ours / ratio - theirs) <= allowed,
    )


def _share(ours: float, theirs: float) -> str:
    return f"{ours / theirs - 1:+.6%}" if theirs else "none"


def _peak(electricity: pd.Series) -> None:
    hours, starts = electricity.to_numpy(float), pd.DatetimeIndex(electricity.index)
    print(
        "  highest weighted electricity demand (hour beginning, Eastern Standard Time; daylight time is an hour later):"
    )
    for i in np.argsort(-hours)[:3]:
        print(f"    {starts[i]:%a %d %b %Y %H:%M}  {hours[i] / 1000:,.1f} MW")
    print(f"    average {hours.mean() / 1000:,.0f} MW, lowest {hours.min() / 1000:,.0f} MW")
    winter = starts.month.isin([12, 1, 2])
    i = int(np.flatnonzero(winter)[np.argmax(hours[winter])])
    print(f"    winter peak {starts[i]:%a %d %b %Y %H:%M}  {hours[i] / 1000:,.1f} MW")


def _some(names: np.ndarray) -> str:
    return ", ".join(map(str, names[:5])) + (f" and {len(names) - 5} more" if len(names) > 5 else "")


if __name__ == "__main__":
    raise SystemExit(main())
