"""Where each model of a state was simulated, from NREL's annual tables under the data root (S1-8).

ComStock lends models between places, so ``in.state`` (where the building stands) is not where it was simulated. The
fields read here are those that say the latter; they are recorded under NREL's own names, without ``in.``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from microgrid.datasets.oedi import Selection, state_folder
from microgrid.profiles.clock import STATES, state_of_county
from microgrid.profiles.errors import ProfileError

COUNTY_FIELD = "as_simulated_nhgis_county_gisjoin"
LONGITUDE_FIELD = "weather_file_longitude"
FIELDS = {
    "comstock": ("as_simulated_state_name", COUNTY_FIELD, "as_simulated_weather_file_2018"),
    # A home is simulated for the state it stands in. This is the weather station used.
    "resstock": ("weather_file_city", LONGITUDE_FIELD),
}


@dataclass(frozen=True)
class Place:
    facts: Mapping[str, Any]  # field name -> value
    longitude: float | None  # of the weather station (ResStock) or the middle of the state (ComStock); None: not known


def read_places(sel: Selection, root: Path) -> dict[str, Place]:
    """Model id -> where it was simulated, for all models of the state's annual tables."""
    files = _annual_files(sel, Path(root))
    if not files:
        raise ProfileError(
            f"the annual tables of {sel} are not under {root}; they say where each model was simulated. Download them "
            "first, with python -m microgrid.datasets.oedi and the same options"
        )
    fields = FIELDS[sel.product]
    try:
        tables = [pq.read_table(p, columns=["bldg_id", *(f"in.{f}" for f in fields)]).to_pandas() for p in files]
    except (pa.ArrowException, KeyError, OSError) as exc:
        raise ProfileError(f"cannot read where the models of {sel} were simulated: {exc}") from exc
    rows = pd.concat(tables, ignore_index=True).drop_duplicates()
    absent = [c for c in ("bldg_id", *(f"in.{f}" for f in fields)) if c not in rows]
    if absent:
        raise ProfileError(f"the annual tables of {sel} have no column {absent}")
    twice = rows["bldg_id"][rows["bldg_id"].duplicated()]
    if len(twice):
        raise ProfileError(f"the annual tables of {sel} give model {twice.iloc[0]} two places of simulation")
    if rows.isna().any(axis=None):
        raise ProfileError(f"the annual tables of {sel} do not say of every model where it was simulated")
    places = {}
    for model, *values in rows.itertuples(index=False):
        facts = dict(zip(fields, values, strict=True))
        if LONGITUDE_FIELD in facts:
            facts[LONGITUDE_FIELD] = float(facts[LONGITUDE_FIELD])
            places[str(model)] = Place(facts, facts[LONGITUDE_FIELD])
        else:
            state = state_of_county(facts[COUNTY_FIELD])
            places[str(model)] = Place(facts, STATES[state].longitude if state else None)
    return places


def read_annual_figure(sel: Selection, root: Path, field: str) -> dict[str, float]:
    """Model id -> NREL's figure for the year in ``field``, for all models of the state's annual tables."""
    figures: dict[str, float] = {}
    try:
        for path in _annual_files(sel, Path(root)):
            table = pq.read_table(path, columns=["bldg_id", field])
            models, values = table["bldg_id"].to_pylist(), table[field].to_pylist()
            for model, value in zip(models, values, strict=True):
                if figures.setdefault(str(model), value) != value:
                    raise ProfileError(f"the annual tables of {sel} give model {model} two figures of {field}")
    except (pa.ArrowException, KeyError, OSError) as exc:
        raise ProfileError(f"cannot read {field} in the annual tables of {sel}: {exc}") from exc
    return figures


def _annual_files(sel: Selection, root: Path) -> list[Path]:
    folder = root / state_folder(sel)
    return [p for p in sorted(folder.rglob("*.parquet")) if sel.baseline_pattern.fullmatch(_below(p, folder))]


def _below(path: Path, folder: Path) -> str:
    return path.relative_to(folder).as_posix()
