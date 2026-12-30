"""Read hourly profiles that ``python -m microgrid.profiles`` has stored under the data root."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from microgrid.datasets.catalog import CatalogError
from microgrid.datasets.oedi import LAYOUTS, Selection, select
from microgrid.datasets.timeseries import Part, Source, check_part, recorded_facts, recorded_parts, recorded_state
from microgrid.profiles.clock import (
    TIME_CONVENTION,
    hour_starts,
    simulated_in_eastern_time,
    state_of_county,
    weather_year,
)
from microgrid.profiles.concepts import basis, definitions, energy_unit, units
from microgrid.profiles.errors import ProfileError
from microgrid.profiles.places import COUNTY_FIELD, read_annual_figure
from microgrid.profiles.reduce import HOUR, MODEL, annual_fields, kept_columns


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
    # Where each model was simulated, in the order of the models, under NREL's field names (``places.py``). ComStock
    # lends models between places, so this is not where the building stands. Empty for a model without a record.
    simulated: tuple[Mapping[str, Any], ...] = ()
    cautions: tuple[str, ...] = ()  # what to know before using the figures, in plain sentences


@dataclass(frozen=True)
class HourlyProfile:
    """One model. ``data`` has one row per hour, indexed by the start of the hour, and one column per concept."""

    model_id: str
    data: pd.DataFrame
    units: dict[str, str]
    definitions: dict[str, str]  # what each column means, in words, from the ontology
    provenance: ProfileProvenance


@dataclass(frozen=True)
class HourlyProfiles:
    """Many models. ``values[column]`` has one row per model, in the order of ``model_ids``, and one column per hour."""

    model_ids: tuple[str, ...]
    hours: pd.DatetimeIndex
    values: dict[str, np.ndarray]
    units: dict[str, str]
    definitions: dict[str, str]
    provenance: ProfileProvenance


@dataclass(frozen=True)
class LeftOut:
    """Models that were asked for and have no profile, because the download refused them."""

    models: tuple[str, ...]
    share_of_weight: float  # of all models asked for, these included
    share_of_electricity: float  # of the year's electricity by NREL's annual table, each model times its weight


@dataclass(frozen=True)
class HourlyTotal:
    """Many models added up, each multiplied by its weight. ``data`` is as in ``HourlyProfile``."""

    data: pd.DataFrame
    units: dict[str, str]
    definitions: dict[str, str]  # of one model's figure; here, each is multiplied by its weight and added up
    models: int
    weight: float  # the sum of their weights: dwelling units (ResStock) or buildings (ComStock)
    provenance: ProfileProvenance
    left_out: LeftOut | None = None  # not in any figure here, nor in ``models`` and ``weight``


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
    return HourlyProfile(model_id, data, many.units, many.definitions, many.provenance)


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
        ask = _find(model_ids, product, state, root, columns, release, weather)
        values = {c: np.empty((len(ask.models), len(ask.hours)), np.float32) for c in ask.columns}
        for part, rows in ask.parts:
            _read_part(root, part, rows, ask, values)
    except (CatalogError, OSError, pa.ArrowException) as exc:
        raise ProfileError(str(exc)) from exc
    index = pd.DatetimeIndex(ask.hours, name=HOUR)
    return HourlyProfiles(
        ask.models, index, values, units(ask.columns, product), definitions(ask.columns, product), ask.provenance
    )


def load_weighted_total(
    weights: Mapping[str, float],
    product: str,
    state: str,
    data_root: Path | str,
    *,
    columns: Sequence[str] | None = None,
    release: str | None = None,
    weather: str = "amy2018",
    leave_out: Sequence[str] = (),
) -> HourlyTotal:
    """Hourly energy in kWh of all models in ``weights`` (model id -> weight) together, for example of one place.

    The weights are the caller's, usually from the stock table. A ComStock model has several rows there: add up its
    weights first. Memory use does not grow with the number of models.

    A model without a profile is an error. If the download refused it, name it in ``leave_out``: the total is then of
    the others, and ``left_out`` says what share is missing. That needs the state's annual tables.
    """
    root = Path(data_root)
    factor = {m: _weight(m, w) for m, w in dict(weights).items()}
    try:
        left_out = _leave_out(leave_out, factor, _selection(product, release, weather, state), root)
        factor = {m: w for m, w in factor.items() if left_out is None or m not in left_out.models}
        ask = _find(list(factor), product, state, root, columns, release, weather)
        total = {c: np.zeros(len(ask.hours)) for c in ask.columns}
        for part, rows in ask.parts:
            values = {c: np.empty((len(rows), len(ask.hours)), np.float32) for c in ask.columns}
            _read_part(root, part, [(i, m) for i, (_, m) in enumerate(rows)], ask, values)
            by = np.array([factor[m] for _, m in rows])
            for c, array in values.items():
                total[c] += by @ array.astype(np.float64)
    except (CatalogError, OSError, pa.ArrowException) as exc:
        raise ProfileError(str(exc)) from exc
    data = pd.DataFrame(total, index=pd.DatetimeIndex(ask.hours, name=HOUR))
    weight = float(sum(factor.values()))
    provenance = ask.provenance
    if left_out is not None:
        caution = (
            f"Not in these figures, because they have no hourly profile: models {', '.join(left_out.models)}, with "
            f"{left_out.share_of_weight:.3%} of the weight and {left_out.share_of_electricity:.3%} of the year's "
            "electricity of all models asked for. Nothing was scaled up for them."
        )
        provenance = replace(provenance, cautions=(caution, *provenance.cautions))
    return HourlyTotal(
        data,
        units(ask.columns, product),
        definitions(ask.columns, product),
        len(ask.models),
        weight,
        provenance,
        left_out,
    )


def _leave_out(models: Sequence[str], factor: Mapping[str, float], sel: Selection, root: Path) -> LeftOut | None:
    """What leaving these models out takes away. Refused unless each has a weight and no profile."""
    if isinstance(models, str):
        raise ProfileError(f"give a list of model ids to leave out, not {models!r}")
    if not models:
        return None
    out = tuple(dict.fromkeys(models))
    if unknown := [m for m in out if m not in factor]:
        raise ProfileError(f"model {_some(unknown)} cannot be left out: it has no weight here")
    stored = {s.model_id for part in recorded_parts(sel, root) for s in part.sources}
    if here := [m for m in out if m in stored]:
        raise ProfileError(f"model {_some(here)} is stored, so there is no reason to leave it out")
    if len(out) == len(factor):
        raise ProfileError("nothing is left: the list of models is empty without those left out")
    (field,) = annual_fields(sel.product, sel.release, sel.weather)["annual_energy.electricity.total"]
    electricity = read_annual_figure(sel, root, field)
    if absent := [m for m in factor if m not in electricity]:
        raise ProfileError(f"the annual tables of {_name(sel)} under {root} do not have model {_some(absent)}")

    def share(of: Mapping[str, float]) -> float:
        whole = sum(of.values())
        return sum(of[m] for m in out) / whole if whole else 0.0

    return LeftOut(out, share(factor), share({m: w * electricity[m] for m, w in factor.items()}))


def _weight(model: str, weight: Any) -> float:
    try:
        value = float(weight)
    except (TypeError, ValueError):
        value = np.nan
    if not np.isfinite(value) or value < 0:
        raise ProfileError(f"the weight of model {model} is {weight!r}; it must be a number, zero or more")
    return value


@dataclass(frozen=True)
class _Request:
    """What is asked for, checked, and where it is."""

    models: tuple[str, ...]
    columns: tuple[str, ...]
    hours: np.ndarray
    where: dict[str, tuple[Part, int]]  # model id -> its part and row group
    parts: list[tuple[Part, list[tuple[int, str]]]]  # each part to read, with (place in ``models``, model id)
    provenance: ProfileProvenance


def _find(
    model_ids: Sequence[str] | None,
    product: str,
    state: str,
    root: Path,
    columns: Sequence[str] | None,
    release: str | None,
    weather: str,
) -> _Request:
    sel = _selection(product, release, weather, state)
    parts = recorded_parts(sel, root)
    if not parts or recorded_state(sel, root) is None:
        raise ProfileError(f"no hourly profiles of {_name(sel)} under {root}; {_how(sel)}")
    wanted_columns = _check_columns(columns, sel)
    where = {s.model_id: (part, i) for part in parts for i, s in enumerate(part.sources)}
    wanted = _check_models(model_ids, where, sel)
    groups: dict[str, tuple[Part, list[tuple[int, str]]]] = {}
    for row, model in enumerate(wanted):
        part = where[model][0]
        groups.setdefault(part.path, (part, []))[1].append((row, model))
    facts = recorded_facts(sel, root)
    simulated = tuple(facts.get(m, {}) for m in wanted)
    provenance = ProfileProvenance(
        product=sel.product,
        release=sel.release,
        weather=sel.weather,
        state=sel.state,
        basis=basis(wanted_columns, sel.product),
        time_convention=TIME_CONVENTION,
        sources=tuple(where[m][0].sources[where[m][1]] for m in wanted),
        files=tuple(sorted(groups)),
        simulated=simulated,
        cautions=_cautions(sel, simulated),
    )
    hours = hour_starts(weather_year(sel.weather))
    return _Request(tuple(wanted), wanted_columns, hours, where, list(groups.values()), provenance)


def _cautions(sel: Selection, simulated: tuple[Mapping[str, Any], ...]) -> tuple[str, ...]:
    """What to know before using these models, in the order of importance."""
    clock = (
        "All hours are in Eastern Standard Time, whatever time zone a model was simulated in. One simulated in another "
        "zone has its whole day shifted: an hour later for Central time. Nothing was moved back."
    )
    if sel.product != "comstock":
        return (clock,)
    counties = [str(f.get(COUNTY_FIELD, "")) for f in simulated]
    states = [state_of_county(c) for c in counties]
    known = [s for s in states if s is not None]
    if known:
        elsewhere, late = (
            sum(s != sel.state for s in known),
            sum(simulated_in_eastern_time(c) is False for c in counties),
        )
        lent = f"Of these {len(states)} models, {elsewhere} were simulated in another state than {sel.state}"
        lent += f" ({len(states) - len(known)} have no record of it)" if len(known) < len(states) else ""
        clock += f" {late} of these {len(states)} models were simulated in Central time or further west."
    else:
        lent = "It is not recorded where these models were simulated; many were in other states"
    return (
        "ComStock's commercial load peaks too early in the day compared with meters: 2.5 hours on the hottest days in "
        "NREL's 2022 comparison with Pepco's meters in DC, made with an earlier release [verify for this one]. Late "
        "afternoon is probably too low and late morning too high, which affects battery sizes, the value of solar and "
        "any peak shared with homes.",
        f"{lent}, on the weather there. Do not pair them hour by hour with the weather of the place they stand for.",
        clock,
        "Gas, fuel oil, propane and district energy are 1.00067 times what the annual table gives, in every model. "
        "They are kept as NREL published them; electricity is not affected.",
    )


def check_stored_units(name: str, schema: pa.Schema, columns: Sequence[str], product: str) -> None:
    """Refuse a file whose columns are not stated to be in the unit that the ontology gives them."""
    for column in columns:
        stated = (schema.field(column).metadata or {}).get(b"unit", b"").decode()
        if stated != (unit := energy_unit(column, product)):
            raise ProfileError(f"{name}: the unit of {column} is {stated or 'not stated'}, not {unit} in each hour")


def _read_part(
    root: Path,
    part: Part,
    rows: list[tuple[int, str]],
    ask: _Request,
    values: dict[str, np.ndarray],
) -> None:
    check_part(root, part)
    with pq.ParquetFile(root / part.path) as file:
        if file.num_row_groups != len(part.sources):
            raise ProfileError(f"{part.path} does not hold the {len(part.sources)} models the manifest lists")
        check_stored_units(part.path, file.schema_arrow, list(values), ask.provenance.product)
        for row, model in rows:
            table = file.read_row_group(ask.where[model][1], [MODEL, HOUR, *values])
            if table[MODEL].unique().to_pylist() != [model] or not np.array_equal(table[HOUR].to_numpy(), ask.hours):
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
        raise ProfileError(
            f"no hourly profile of {_name(sel)} for model {_some(absent)}; {_how(sel)}. If that refused a model, it "
            "will again: load_weighted_total can leave it out by name (leave_out) and report its share"
        )
    return wanted


def _some(models: Sequence[str]) -> str:
    return ", ".join(map(str, models[:5])) + (f" and {len(models) - 5} more" if len(models) > 5 else "")
