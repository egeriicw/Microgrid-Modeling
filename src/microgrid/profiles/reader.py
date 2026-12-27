"""Read hourly profiles that ``python -m microgrid.profiles`` has stored under the data root."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from functools import cache
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from microgrid.datasets.catalog import CatalogError
from microgrid.datasets.oedi import LAYOUTS, Selection, select
from microgrid.datasets.timeseries import Part, Source, check_part, recorded_parts, recorded_state
from microgrid.ontology import load_ontology
from microgrid.profiles.clock import TIME_CONVENTION, hour_starts, weather_year
from microgrid.profiles.errors import ProfileError
from microgrid.profiles.reduce import HOUR, MODEL, UNIT, kept_columns


@dataclass(frozen=True)
class ProfileProvenance:
    product: str
    release: str
    weather: str
    state: str
    basis: str  # what one model stands for, before weighting: "dwelling_unit" (ResStock) or "building" (ComStock)
    time_convention: str
    sources: tuple[Source, ...]  # NREL's file for each model, in the order of the models
    files: tuple[str, ...]  # our files the data was read from, relative to the data root


@dataclass(frozen=True)
class HourlyProfile:
    """One model. ``data`` has one row per hour, indexed by the start of the hour, and one column per concept."""

    model_id: str
    data: pd.DataFrame
    units: dict[str, str]
    provenance: ProfileProvenance


@dataclass(frozen=True)
class HourlyProfiles:
    """Many models. ``values[column]`` has one row per model, in the order of ``model_ids``, and one column per hour."""

    model_ids: tuple[str, ...]
    hours: pd.DatetimeIndex
    values: dict[str, np.ndarray]
    units: dict[str, str]
    provenance: ProfileProvenance


def load_profile(
    model_id: str,
    product: str,
    state: str,
    data_root: Path | str,
    *,
    columns: Sequence[str] | None = None,
    release: str | None = None,
    weather: str = "amy2018",
) -> HourlyProfile:
    """One model's hourly energy in kWh, for the model itself: not multiplied by its weight."""
    many = load_profiles([model_id], product, state, data_root, columns=columns, release=release, weather=weather)
    data = pd.DataFrame({c: v[0] for c, v in many.values.items()}, index=many.hours)
    return HourlyProfile(model_id, data, many.units, many.provenance)


def load_profiles(
    model_ids: Sequence[str] | None,
    product: str,
    state: str,
    data_root: Path | str,
    *,
    columns: Sequence[str] | None = None,
    release: str | None = None,
    weather: str = "amy2018",
) -> HourlyProfiles:
    """Hourly energy in kWh of many models (all that are here if ``model_ids`` is None), each for one model, unweighted.

    Ask only for the ``columns`` you need: 1,000 models take 35 MB of memory per column. Files are checked against the
    manifest before they are read.
    """
    root = Path(data_root)
    try:
        sel = _selection(product, release, weather, state)
        parts = recorded_parts(sel, root)
        if not parts or recorded_state(sel, root) is None:
            raise ProfileError(f"no hourly profiles of {_name(sel)} under {root}; {_how(sel)}")
        wanted_columns = _check_columns(columns, sel)
        where = {s.model_id: (part, i) for part in parts for i, s in enumerate(part.sources)}
        wanted = _check_models(model_ids, where, sel)
        hours = hour_starts(weather_year(sel.weather))
        values = {c: np.empty((len(wanted), len(hours)), np.float32) for c in wanted_columns}
        groups: dict[str, list[tuple[int, str]]] = {}
        for row, model in enumerate(wanted):
            groups.setdefault(where[model][0].path, []).append((row, model))
        by_path = {p.path: p for p in parts}
        for path, rows in groups.items():
            _read_part(root, by_path[path], rows, where, hours, values)
    except (CatalogError, OSError, pa.ArrowException) as exc:
        raise ProfileError(str(exc)) from exc
    provenance = ProfileProvenance(
        product=sel.product,
        release=sel.release,
        weather=sel.weather,
        state=sel.state,
        basis=_basis(sel.product),
        time_convention=TIME_CONVENTION,
        sources=tuple(where[m][0].sources[where[m][1]] for m in wanted),
        files=tuple(sorted(groups)),
    )
    index = pd.DatetimeIndex(hours, name=HOUR)
    return HourlyProfiles(tuple(wanted), index, values, dict.fromkeys(wanted_columns, UNIT), provenance)


@cache
def _basis(product: str) -> str:
    return dict(load_ontology().concept("annual_energy.electricity.total").basis)[product]


def _read_part(
    root: Path,
    part: Part,
    rows: list[tuple[int, str]],
    where: dict[str, tuple[Part, int]],
    hours: np.ndarray,
    values: dict[str, np.ndarray],
) -> None:
    check_part(root, part)
    with pq.ParquetFile(root / part.path) as file:
        if file.num_row_groups != len(part.sources):
            raise ProfileError(f"{part.path} does not hold the {len(part.sources)} models the manifest lists")
        for row, model in rows:
            table = file.read_row_group(where[model][1], [MODEL, HOUR, *values])
            if table[MODEL].unique().to_pylist() != [model] or not np.array_equal(table[HOUR].to_numpy(), hours):
                raise ProfileError(f"{part.path}: the rows of model {model} are not where the manifest says")
            for column, array in values.items():
                array[row] = table[column].to_numpy()


def _selection(product: str, release: str | None, weather: str, state: str) -> Selection:
    if release is None:
        releases = [r for p, r, w in LAYOUTS if (p, w) == (product, weather)]
        if len(releases) != 1:
            raise ProfileError(f"{len(releases)} releases known for {product!r} with weather {weather!r}; name one")
        release = releases[0]
    return select(product, release, weather, state)


def _name(sel: Selection) -> str:
    return f"{sel.product}/{sel.release}/{sel.weather}/{sel.state}"


def _how(sel: Selection) -> str:
    return (
        f"download with python -m microgrid.profiles --product {sel.product} --release {sel.release} "
        f"--weather {sel.weather} --state {sel.state} --data-root <data root>"
    )


def _check_columns(columns: Sequence[str] | None, sel: Selection) -> tuple[str, ...]:
    kept = kept_columns(sel.product, sel.release, sel.weather)
    if columns is None:
        return kept
    unknown = sorted(set(columns) - set(kept)) if not isinstance(columns, str) else [columns]
    if unknown or not columns:
        raise ProfileError(f"{unknown} are not hourly columns of {sel.product}; there are {', '.join(kept)}")
    return tuple(dict.fromkeys(columns))


def _check_models(model_ids: Sequence[str] | None, here: dict[str, tuple[Part, int]], sel: Selection) -> list[str]:
    if model_ids is None:
        return sorted(here, key=int)
    if isinstance(model_ids, str):
        raise ProfileError(f"give a list of model ids, not {model_ids!r}")
    wanted = list(model_ids)
    if not wanted:
        raise ProfileError("the list of model ids is empty")
    if len(set(wanted)) != len(wanted):
        raise ProfileError("a model id is given twice")
    absent = [m for m in wanted if m not in here]
    if absent:
        some = ", ".join(map(str, absent[:5])) + (f" and {len(absent) - 5} more" if len(absent) > 5 else "")
        raise ProfileError(f"no hourly profile of {_name(sel)} for model {some}; {_how(sel)}")
    return wanted
