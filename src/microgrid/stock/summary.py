"""Weighted summaries of a stock table, with a range that says how far sampling alone could move each figure.

**Method** (owner's decision, 2026-12-24). The two products are samples of simulated models, and ComStock repeats one
model in many rows, so the models are resampled, not the rows. From the table's M distinct models, M are drawn with
replacement. Each draw brings all rows of its model, with their weights as they are. Every figure is recomputed from
the drawn rows: a share or a mean is divided inside the resample, never derived from two separate ranges. The range
runs from the 5th to the 95th percentile of the resamples (linear interpolation between neighbouring values).

**What is shown.** Where a product's totals were fixed before its models were drawn (``design.py``), this method
overstates their ranges, so they are withheld while the method is under review. Means and energy per floor area keep
theirs.

The draws depend only on the seed and the number of models, so the same table gives the same resamples for any grouping
or measure. Sums are taken one by one in a fixed order, so results do not depend on the number of processor threads.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa

from microgrid.ontology import Concept, Ontology, OntologyError, load_ontology
from microgrid.stock.design import SAMPLE_DESIGNS
from microgrid.stock.errors import StockError
from microgrid.stock.table import ESTIMATED, SOURCE_COLUMNS, StockTable

MISSING = "(missing)"  # the group of rows without a value; not the same as the ontology's value "none"
TOTAL = "(all)"
DEFAULT_RESAMPLES = 2000
MIN_RESAMPLES = 200  # with fewer, under ten resamples lie beyond each end of a range
MAX_MEMORY = 2**30  # bytes for the resampled sums
DEFAULT_SEED = 20261224
# How often a nominal 90% range from n models of a DC or MD group held the group's true electricity total or mean, in
# simulated samples of five groups: 51 to 75% for n = 5, 72 to 86% for 20, 76 to 87% for 30, 78 to 89% for 50. Below 30
# it falls quickly. 30 is a floor, not a promise: a few heavy models can dominate a larger group (``effective_models``).
DEFAULT_MIN_MODELS = 30
FEW_EFFECTIVE_MODELS = 15  # below this a figure is marked, not withheld (review of 2026-12-24, section 3)
PERCENTILES = (5, 95)
_AREA = "floor_area"
_BASIS = {"dwelling_unit": ("dwelling unit", "dwelling units"), "building": ("building", "buildings")}

SAMPLING_ONLY = "sampling only"
TOO_FEW = "too few models"
UNDEFINED = "undefined in some resamples"
FIXED_TOTALS = "no range: totals are fixed by NREL's allocation; method under review"
_TOTALS = ("count", "share_of_count", "total")


@dataclass(frozen=True)
class Summary:
    """``table`` has one row per group and figure, the total of all groups last, with these columns:

    - one per grouping concept: its value, ``(missing)``, or ``(all)`` for the total
    - ``figure``: ``count`` (sum of weights), ``share_of_count``, and per measure ``total``, ``mean`` (per dwelling unit
      or building, see ``basis``) and ``per_floor_area``
    - ``measure``, ``unit``, ``value``
    - ``low``, ``high``: the range; empty unless ``range`` is "sampling only"
    - ``range``: what the range covers, or why there is none
    - ``rows``, ``models``: rows and distinct models in the group
    - ``effective_models``: how many equally large contributions would be as concentrated as the models' actual ones
      (sum squared over sum of squares). Far below ``models`` means that a few models carry the figure. For a figure
      that is a division, the smaller of its two parts.
    - ``carried_by_few_models``: whether ``effective_models`` is below 15
    - ``estimated_rows``: rows where a value used is marked as an estimate
    """

    table: pd.DataFrame
    by: tuple[str, ...]
    measures: tuple[str, ...]
    basis: str  # what a weight counts: "dwelling units" or "buildings"
    method: dict[str, Any]
    notes: tuple[str, ...]
    filters: tuple[str, ...] | None = None  # from ``StockTable.subset``; None if a plain table was given


def summarize(
    table: StockTable | pd.DataFrame,
    by: list[str] | tuple[str, ...] = (),
    measures: list[str] | tuple[str, ...] = (),
    *,
    resamples: int = DEFAULT_RESAMPLES,
    seed: int = DEFAULT_SEED,
    min_models: int = DEFAULT_MIN_MODELS,
    ontology: Ontology | None = None,
) -> Summary:
    """Weighted figures for each combination of the category concepts ``by`` found in ``table``, and for all rows.

    ``table`` is a StockTable; for part of one use ``StockTable.subset``, which keeps a description of the filter. Its
    ``table`` alone is accepted too, but then the summary cannot say what was left out. Only the models present are
    resampled. A group with fewer than ``min_models`` distinct models gets no range. Raises StockError for a table of
    more than one dataset or with rows twice, and for any gap or invalid value in a number that would be added up.
    """
    filters: tuple[str, ...] | None = None
    if isinstance(table, StockTable):
        filters, table = table.provenance.filters, table.table
    ontology = ontology or load_ontology()
    for name, value, least in (
        ("resamples", resamples, MIN_RESAMPLES),
        ("min_models", min_models, 1),
        ("seed", seed, 0),
    ):
        if isinstance(value, bool) or not isinstance(value, int | np.integer) or value < least:
            raise StockError(f"{name} must be a whole number of at least {least}, got {value!r}")
    if not len(table):
        raise StockError("the table has no rows")
    if not table.columns.is_unique:
        raise StockError(f"the table has columns twice: {sorted(set(table.columns[table.columns.duplicated()]))}")
    unit, units = _basis(table, ontology)
    product = str(table["product"].iloc[0])
    if product not in SAMPLE_DESIGNS:
        raise StockError(f"how {product} was sampled is not declared (microgrid/stock/design.py)")
    design = SAMPLE_DESIGNS[product]
    groupings = _concepts(table, by, "category", ontology)
    measured = _concepts(table, measures, "number", ontology)
    if any(c.key == "weight" for c in measured):
        raise StockError("weight is not a measure: its sum is the count, which every summary has")

    _no_rows_twice(table, ontology)

    notes = [
        f"Ranges run from the {PERCENTILES[0]}th to the {PERCENTILES[1]}th percentile of {resamples:,} resamples of "
        "whole models. These ranges answer one question: how much could the figure move if NREL had happened to draw "
        "other models? They leave out errors in the models, the weights and the source data, which may be larger. Do "
        "not read them as the accuracy of the figure.",
        "Models carrying the figure: if this is far below models, a few models carry the figure.",
    ]
    if design.note:
        notes.insert(1, design.note)
    weight = _numbers(table, ontology.concept("weight"))
    if not weight.sum() > 0:
        raise StockError("weight: the weights add up to zero")
    columns = {c.key: _numbers(table, c) * weight for c in measured}
    area_used = _AREA in columns
    if _AREA in table and any(c.unit == "kWh" for c in measured) and not area_used:
        gaps = int(table[_AREA].isna().sum())
        if gaps:
            notes.append(f"No figures per floor area: {gaps} row{'s have' if gaps > 1 else ' has'} no floor_area.")
        else:
            columns[_AREA] = _numbers(table, ontology.concept(_AREA)) * weight
            area_used = True
    if area_used:
        notes.append("floor_area is a representative value per size band in every row, not a measured area.")

    group_of_row, labels = _groups(table, groupings)
    model_of_row, models = _models(table, ontology.concept("model_id"))
    cells = _Cells(group_of_row, model_of_row, len(labels), models, {"weight": weight, **columns})
    needed = resamples * (len(labels) + 1) * (1 + len(columns)) * 8
    if needed > MAX_MEMORY:
        raise StockError(
            f"{resamples:,} resamples of {len(labels):,} groups need {needed / 2**30:.1f} GB of memory; the limit is "
            f"{MAX_MEMORY / 2**30:.0f} GB. Use fewer resamples, groupings or measures"
        )
    drawn = cells.resample(resamples, int(seed))
    used = [*by, *measures, "weight", *([_AREA] if area_used else [])]
    counts = _row_counts(group_of_row, len(labels), _estimated(table, used)) | {"models": cells.models_per_group()}

    # Figure name, measure, unit, numerator, denominator.
    count_unit, share_unit = units, f"share of {units}"
    figures: list[tuple[str, str | None, str, str, str | None]] = [
        ("count", None, count_unit, "weight", None),
        ("share_of_count", None, share_unit, "weight", "all"),
    ]
    for c in measured:
        figures += [
            ("total", c.key, str(c.unit), c.key, None),
            ("mean", c.key, f"{c.unit} per {unit}", c.key, "weight"),
        ]
        if c.unit == "kWh" and area_used:
            figures.append(("per_floor_area", c.key, "kWh per ft2", c.key, _AREA))

    records = []
    rows_out = [*enumerate(labels), (len(labels), (TOTAL,) * len(groupings))]
    for g, label in rows_out if groupings else rows_out[-1:]:
        for figure, measure, figure_unit, top, bottom in figures:
            value = _figure(cells.point, top, bottom, g)[0]
            low, high, status = _range(value, _figure(drawn, top, bottom, g), counts["models"][g] >= min_models)
            if design.totals_fixed_by_design and figure in _TOTALS:
                low, high, status = np.nan, np.nan, FIXED_TOTALS
            effective = cells.effective_models(top, g)
            if bottom is not None:
                part = ("weight", len(labels)) if bottom == "all" else (bottom, g)
                effective = min(effective, cells.effective_models(*part))
            few = effective < FEW_EFFECTIVE_MODELS * (1 - 1e-9)  # 15 equal models may add up to 14.999...
            records.append(
                dict(zip(by, label, strict=True))
                | {"figure": figure, "measure": measure, "unit": figure_unit}
                | {"value": value, "low": low, "high": high, "range": status}
                | {name: int(n[g]) for name, n in counts.items()}
                | {"effective_models": effective, "carried_by_few_models": few}
            )
    names = [*by, "figure", "measure", "unit", "value", "low", "high", "range"]
    names += ["rows", "models", "effective_models", "carried_by_few_models", "estimated_rows"]
    if models >= min_models and not design.totals_fixed_by_design and cells.equal_model_weights():
        notes.append(
            f"Every model has the same weight, so the total count of {units} is the same in every resample. Its range "
            "has no width by construction; that does not mean the count is certain."
            + (
                " For part of a state, the number of models that fall in it may also vary; this is not shown."
                * bool(filters)
            )
        )
    method = {
        "resampled": "model_id",
        "rows": len(table),
        "models": models,
        "resamples": int(resamples),
        "seed": int(seed),
        "percentiles": list(PERCENTILES),
        "min_models": int(min_models),
        "numpy": np.__version__,
        "pandas": pd.__version__,
        "pyarrow": pa.__version__,
    }
    return Summary(
        pd.DataFrame(records, columns=names), tuple(by), tuple(measures), units, method, tuple(notes), filters
    )


# --- checking the request and the table ------------------------------------------------------------


def _basis(table: pd.DataFrame, ontology: Ontology) -> tuple[str, str]:
    """What one unit of weight counts, in the singular and plural. The table must come from one dataset."""
    for name in SOURCE_COLUMNS:
        if name not in table:
            raise StockError(f"the table has no {name} column, so what its rows count is not known")
        if table[name].isna().any():
            raise StockError(f"{int(table[name].isna().sum())} rows have no {name}")
    known = dict(ontology.concept("weight").basis)
    products = sorted(map(str, table["product"].unique()))
    unknown = [p for p in products if p not in known]
    if unknown:
        raise StockError(f"what a weight counts is not known for product {unknown}; known: {sorted(known)}")
    if len({known[p] for p in products}) > 1:
        listing = " and ".join(f"{p} counts {_BASIS[known[p]][1]}" for p in products)
        raise StockError(f"products that count different things cannot be added up: {listing}")
    for name in SOURCE_COLUMNS:
        values = sorted(map(str, table[name].unique()))
        if len(values) > 1:
            raise StockError(f"the table has more than one {name}, which would count the same stock twice: {values}")
    return _BASIS[known[products[0]]]


def _concepts(table: pd.DataFrame, keys: Any, dtype: str, ontology: Ontology) -> list[Concept]:
    if not isinstance(keys, list | tuple):
        raise StockError(f"give a list of concepts, not {keys!r}")
    found = []
    for key in keys:
        if not isinstance(key, str):
            raise StockError(f"a concept is named by a text, not {key!r}")
        try:
            concept = ontology.concept(key)
        except OntologyError as exc:
            raise StockError(str(exc)) from exc
        if concept.dtype != dtype:
            raise StockError(f"{key} is a {concept.dtype} concept; a {dtype} concept is needed here")
        if key not in table:
            raise StockError(f"{key} is not in the table")
        found.append(concept)
    twice = sorted({k for k in keys if list(keys).count(k) > 1})
    if twice:
        raise StockError(f"{twice} is given twice")
    return found


def _no_rows_twice(table: pd.DataFrame, ontology: Ontology) -> None:
    """A model stands for a place once. Rows with none of the product's location columns cannot be checked."""
    product = str(table["product"].iloc[0])
    places = [c.key for c in ontology.concepts if c.key.startswith("location_") and product in dict(c.basis)]
    key = ["model_id", *(k for k in places if k in table)]  # a location concept the table lacks cannot tell rows apart
    if len(key) > 1 and (twice := int(table.duplicated(key).sum())):
        raise StockError(f"{twice} rows have the same model and place as another row; is the same state in it twice?")


def _no_gaps(table: pd.DataFrame, key: str) -> None:
    if key not in table:
        raise StockError(f"{key} is not in the table")
    gaps = int(table[key].isna().sum())
    if gaps:
        raise StockError(f"{key}: {gaps} row{'s have' if gaps > 1 else ' has'} no value, so a sum would be too low")


def _numbers(table: pd.DataFrame, concept: Concept) -> np.ndarray:
    _no_gaps(table, concept.key)
    problems = concept.validate(table[concept.key])
    if problems:
        raise StockError("; ".join(p.message for p in problems))
    return table[concept.key].to_numpy(dtype=np.float64)


def _models(table: pd.DataFrame, concept: Concept) -> tuple[np.ndarray, int]:
    """Each row's model as a number, in the order of the sorted identifiers, and how many models there are."""
    _no_gaps(table, concept.key)
    kinds = sorted({type(v).__name__ for v in table[concept.key].astype(object)})
    if len(kinds) > 1:  # 7 and "7" may or may not be one model
        raise StockError(f"{concept.key}: mixes identifiers of different types: {kinds}")
    names, codes = np.unique(table[concept.key].astype(str).to_numpy(dtype=object), return_inverse=True)
    return codes, len(names)


def _groups(table: pd.DataFrame, concepts: list[Concept]) -> tuple[np.ndarray, list[tuple[str, ...]]]:
    """Each row's group as a number, and the groups found, in the order of the ontology's values, missing last."""
    code = np.zeros(len(table), dtype=np.int64)
    values = [(*c.allowed_values, MISSING) for c in concepts]
    for concept, allowed in zip(concepts, values, strict=True):
        column = table[concept.key].astype(object)
        problems = concept.validate(column)
        if problems:
            raise StockError("; ".join(p.message for p in problems))
        position = {v: i for i, v in enumerate(allowed)}
        own = column.where(column.notna(), MISSING).map(position).to_numpy(dtype=np.int64)
        code = code * len(allowed) + own
    found, group = np.unique(code, return_inverse=True)
    labels = []
    for c in found.tolist():
        label: list[str] = []
        for allowed in reversed(values):
            c, i = divmod(c, len(allowed))
            label.insert(0, allowed[i])
        labels.append(tuple(label))
    return group, labels


def _estimated(table: pd.DataFrame, keys: list[str]) -> np.ndarray:
    """Whether any value used in a row is marked as an estimate. An absent flag means that it is not."""
    flagged = np.zeros(len(table), dtype=bool)
    for key in keys:
        if key + ESTIMATED in table:
            flagged |= table[key + ESTIMATED].astype("boolean").fillna(False).to_numpy(dtype=bool)
    return flagged


def _row_counts(group: np.ndarray, groups: int, estimated: np.ndarray) -> dict[str, np.ndarray]:
    counts = {
        "rows": np.bincount(group, minlength=groups),
        "estimated_rows": np.bincount(group[estimated], minlength=groups),
    }
    return {name: np.append(n, n.sum()) for name, n in counts.items()}


# --- adding up and resampling ------------------------------------------------------------


class _Cells:
    """Weighted sums per model and group. A resample only changes how many times each model's sums are counted.

    Results are arrays of (resample, group), with the total of all groups as the last group.
    """

    def __init__(self, group: np.ndarray, model: np.ndarray, groups: int, models: int, columns: dict[str, np.ndarray]):
        self.groups, self.models = groups, models
        pairs, cell = np.unique(model * groups + group, return_inverse=True)  # only the pairs that occur
        self.model, self.group = np.divmod(pairs, groups)
        self.sums = {name: np.bincount(cell, weights=v, minlength=len(pairs)) for name, v in columns.items()}
        self.point = {name: self._add_up(v)[None, :] for name, v in self.sums.items()}

    def _add_up(self, per_cell: np.ndarray) -> np.ndarray:
        by_group = np.bincount(self.group, weights=per_cell, minlength=self.groups)
        return np.append(by_group, by_group.sum())

    def resample(self, resamples: int, seed: int) -> dict[str, np.ndarray]:
        rng = np.random.default_rng(seed)
        out = {name: np.empty((resamples, self.groups + 1)) for name in self.sums}
        for r in range(resamples):
            drawn = rng.integers(0, self.models, self.models)
            times = np.bincount(drawn, minlength=self.models)[self.model]
            for name, v in self.sums.items():
                out[name][r] = self._add_up(times * v)
        return out

    def models_per_group(self) -> np.ndarray:
        return np.append(np.bincount(self.group, minlength=self.groups), self.models)

    def _per_model(self, name: str) -> np.ndarray:
        return np.bincount(self.model, weights=self.sums[name], minlength=self.models)

    def equal_model_weights(self) -> bool:
        w = self._per_model("weight")
        return self.models > 1 and bool(np.allclose(w, w[0], rtol=1e-9, atol=0))

    def effective_models(self, name: str, g: int) -> float:
        parts = self._per_model(name) if g == self.groups else self.sums[name][self.group == g]
        squares = (parts**2).sum()
        return float(np.abs(parts).sum() ** 2 / squares) if squares > 0 else 0.0


def _figure(sums: dict[str, np.ndarray], top: str, bottom: str | None, g: int) -> np.ndarray:
    """One figure of group ``g`` in every resample. Not a number where it would divide by zero."""
    x = sums[top][:, g]
    if bottom is None:
        return x
    y = sums["weight"][:, -1] if bottom == "all" else sums[bottom][:, g]
    return np.divide(x, y, out=np.full(len(x), np.nan), where=y != 0)


def _range(value: float, values: np.ndarray, enough: bool) -> tuple[float, float, str]:
    if not enough:
        return np.nan, np.nan, TOO_FEW
    if np.isnan(values).any():
        return np.nan, np.nan, UNDEFINED
    low, high = np.percentile(values, PERCENTILES)
    # A figure that cannot vary still differs in its last digits, because each resample adds up in other steps.
    low, high = (value if np.isclose(end, value, rtol=1e-9, atol=0) else end for end in (low, high))
    return float(low), float(high), SAMPLING_ONLY
