"""Weighted summaries of a stock table, with a range that says how far sampling alone could move each figure.

**Method** (owner's decision, 2026-12-24). The two products are samples of simulated models, and ComStock repeats one
model in many rows, so the models are resampled, not the rows. From the table's M distinct models, M are drawn with
replacement. Each draw brings all rows of its model, with their weights as they are. Every figure is recomputed from
the drawn rows: a share or a mean is divided inside the resample, never derived from two separate ranges. The range
runs from the 5th to the 95th percentile of the resamples (linear interpolation between neighbouring values).

**Floor area allocated in advance** (owner's decision, 2026-12-24; ``design.py`` says for which products). NREL gave
each allocation (a census tract, building type and size) its floor area first and then chose models to fill it, from a
pool (a stratum: sampling region, building type and size). So models are drawn only within their own stratum, as many
as it has, and floor area is held: in each resample every allocation uses its own floor area at the intensity of the
models drawn for its stratum, weighted by their floor area. Added over the allocations of a stratum, that is the drawn
models' sum times one factor, the stratum's floor area over the drawn floor area, which is how it is computed.

Strata and their floor areas are formed from all models of the place. Rows left out by a property of the models (a
vintage) are left out of the sums only, so a subset has the range of the same group in a breakdown
(``StockTable.subset``).

In a breakdown by place (``by`` names a county, census microdata area, tract, city or town) the strata are formed within
each place, as for a subset by place. The one factor above fits whole strata only: with the strata of the whole table, a
county's floor area would seem to depend on the draw. The total of all groups keeps the strata of the whole table, so it
is the same with and without a breakdown. Whole models (ResStock) are resampled as in any breakdown.

A stratum of n models shows only (n - 1)/n of its variation: nothing for one model. The share of each figure's variation
that is left out in this way, by strata of one, two and three models, is reported.

The draws depend only on the seed, the models and their strata, so the same table gives the same resamples for any
grouping or measure. Sums are taken one by one in a fixed order, so results do not depend on the number of processor
threads.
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
from microgrid.stock.table import ESTIMATED, SOURCE_COLUMNS, RangeBasis, StockTable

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
# How much of its variation a stratum of so many models leaves out (review S1-5b, section 5). Larger ones count as none.
LEFT_OUT = {1: 1.0, 2: 1 / 2, 3: 1 / 3}
# With a share S of a figure's variation left out, and equally large models, the range is too narrow by the factor
# sqrt(1 - S): 5% at 0.1, 11% at 0.2, 29% at 0.5. Up to 0.1 that is lost in the rounding of a printed percentage.
DEFAULT_MAX_SINGLE_MODEL_SHARE = 0.1
FEW_EFFECTIVE_MODELS = 15  # below this a figure is marked, not withheld (review of 2026-12-24, section 3)
PERCENTILES = (5, 95)
_AREA = "floor_area"
_LOCATION = "location_"  # the concepts that say where a building is
_COUNTY = "location_county"
_ALL = "all groups"
_BASIS = {"dwelling_unit": ("dwelling unit", "dwelling units"), "building": ("building", "buildings")}

SAMPLING_ONLY = "sampling only"
TOO_FEW = "too few models"
UNDEFINED = "undefined in some resamples"
NO_ALLOCATION = "no range: floor area or NREL's sampling fields are missing in some rows"
UNKNOWN_SUBSET = "no range: it is not known whether rows were left out by place or by a property of the models"
HOMES_BY_PLACE = (
    "Ranges by place: the ranges of counts and totals in this breakdown, and of shares of them, are wider than for the "
    "place alone, because here the number of homes that falls in each place varies too. For a county, use --county: "
    "its range is narrower and the better one."
)
SHARES_BY_COUNTY = (
    "Shares by county: for a county with a large part of the state's total, the range of its share of that total can "
    "be up to about twice too wide (docs/validation/s1-final-round-review.md, section 1)."
)
SHARES = ("share_of_count", "share_of_total")  # always 1 for the total of all groups


@dataclass(frozen=True)
class Summary:
    """``table`` has one row per group and figure, the total of all groups last, with these columns:

    - one per grouping concept: its value (for a location, its code or name), ``(missing)``, or ``(all)`` for the
      total
    - ``figure``: ``count`` (sum of weights), ``share_of_count``, and per measure ``total``, ``share_of_total`` (the
      group's part of the total of all groups), ``mean`` (per dwelling unit or building, see ``basis``) and
      ``per_floor_area``
    - ``measure``, ``unit``, ``value``
    - ``low``, ``high``: the range; empty unless ``range`` is "sampling only"
    - ``range``: what the range covers, or why there is none
    - ``rows``, ``models``: rows and distinct models in the group
    - ``effective_models``: how many equally large contributions would be as concentrated as the models' actual ones
      (sum squared over sum of squares). Far below ``models`` means that a few models carry the figure. For a figure
      that is a division, the smaller of its two parts.
    - ``carried_by_few_models``: whether ``effective_models`` is below 15. Never for a figure of 0 or an undefined one.
    - ``single_model_share``: how much of the figure's sampling variation the range leaves out because strata are small:
      the share of the figure on strata of one model, plus 1/2 of the share on strata of two, plus 1/3 of the share on
      strata of three. For a division, the larger of its two parts. Empty where whole models are resampled.
    - ``range_too_narrow``: whether that share exceeds ``max_single_model_share``, where there is a range. Never
      for a fixed floor area.
    - ``range_too_wide``: whether there is a range and the group is one by a concept that NREL steered and the method
      takes for chance (``design.py``: heating fuel and heating system in ComStock).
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
    max_single_model_share: float = DEFAULT_MAX_SINGLE_MODEL_SHARE,
    ontology: Ontology | None = None,
) -> Summary:
    """Weighted figures for each combination of the concepts ``by`` found in ``table``, and for all rows. ``by`` takes
    categories and locations (``location_county``, ``location_place``, ``location_puma``, ``location_tract``).

    ``table`` is a StockTable; for part of one use ``StockTable.subset``, which keeps a description of the filter and
    what ranges must know about it. Its ``table`` alone is accepted too, but then the summary cannot say what was left
    out, and strata are formed from the rows present, which is wrong if some were left out by a property of the models.
    A group with fewer than ``min_models`` distinct models gets no range; a figure is marked if small strata leave out
    more than ``max_single_model_share`` of its variation (``Summary``: ``single_model_share``). Raises StockError for a
    table of more than one dataset or with rows twice, for a model in more than one stratum, and for any gap or invalid
    value in a number that would be added up.
    """
    filters: tuple[str, ...] | None = None
    basis = RangeBasis()
    if isinstance(table, StockTable):
        filters, basis, table = table.provenance.filters, table.range_basis, table.table
        if basis.kept is not None and basis.kept.sum() != len(table):
            raise StockError("the rows of this subset were changed after it was made; use StockTable.subset")
    ontology = ontology or load_ontology()
    for name, value, least in (
        ("resamples", resamples, MIN_RESAMPLES),
        ("min_models", min_models, 1),
        ("seed", seed, 0),
    ):
        if isinstance(value, bool) or not isinstance(value, int | np.integer) or value < least:
            raise StockError(f"{name} must be a whole number of at least {least}, got {value!r}")
    limit = max_single_model_share
    if isinstance(limit, bool) or not isinstance(limit, int | float | np.number) or not 0 <= limit <= 1:
        raise StockError(f"max_single_model_share must be a number from 0 to 1, got {limit!r}")
    if not len(table):
        raise StockError("the table has no rows")
    if not table.columns.is_unique:
        raise StockError(f"the table has columns twice: {sorted(set(table.columns[table.columns.duplicated()]))}")
    unit, units = _basis(table, ontology)
    product = str(table["product"].iloc[0])
    if product not in SAMPLE_DESIGNS:
        raise StockError(f"how {product} was sampled is not declared (microgrid/stock/design.py)")
    design = SAMPLE_DESIGNS[product]
    groupings = _concepts(table, by, "category or location", ontology)
    measured = _concepts(table, measures, "number", ontology)
    places = [c for c in groupings if c.key.startswith(_LOCATION)]
    if any(c.key == "weight" for c in measured):
        raise StockError("weight is not a measure: its sum is the count, which every summary has")

    _no_rows_twice(table, ontology)

    notes = [
        f"Ranges run from the {PERCENTILES[0]}th to the {PERCENTILES[1]}th percentile of {resamples:,} resamples of "
        f"{'models, each exchanged only for one of its own pool' if design.floor_area_allocated else 'whole models'}. "
        "These ranges answer one question: how much could the figure move if NREL had happened to draw other models? "
        "They leave out errors in the models, the weights and the source data, which may be larger. Do not read them "
        "as the accuracy of the figure.",
        "Models carrying the figure: if this is far below models, a few models carry the figure.",
    ]
    notes[1:1] = [*design.notes, *([design.regional_note] if design.regional_note else [])]
    steered = [key for key in by if key in design.too_wide_by]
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
    # Models are drawn from ``pool``: the table, or what it was before rows were left out by a property of the models.
    pool, kept = table, np.ones(len(table), dtype=bool)
    if design.floor_area_allocated and basis.table is not None and basis.kept is not None:
        pool, kept = basis.table, basis.kept
    model_of_pool_row, models = _models(pool, ontology.concept("model_id"))
    model_of_row = model_of_pool_row[kept]
    strata, no_strata = None, NO_ALLOCATION
    area = np.empty(0)  # of the rows of ``table``
    if design.floor_area_allocated:
        unusable = [c for c in design.strata if c not in pool]
        if _AREA not in pool or pool[_AREA].isna().any():
            unusable.insert(0, _AREA)
        if unusable:
            notes.append(f"There are no ranges: they need a value in every row of {', '.join(unusable)}.")
        elif not basis.known:
            no_strata = UNKNOWN_SUBSET
            notes.append(
                "There are no ranges: rows were left out in a way that does not say whether NREL had set the floor "
                "area of what is left. Choose rows in one step for the place and then one for the property of the "
                "models, or say which it is (StockTable.subset, kind)."
            )
        else:
            pool_area = _numbers(pool, ontology.concept(_AREA)) * _numbers(pool, ontology.concept("weight"))
            of_model = _stratum_of_model(pool, design.strata, model_of_pool_row, models)
            strata, area = _Strata(of_model, model_of_pool_row, pool_area), pool_area[kept]
    cells = _Cells(group_of_row, model_of_row, len(labels), models, {"weight": weight, **columns})
    needed = resamples * (len(labels) + 1) * (1 + len(columns)) * 8 * (2 if strata is not None and places else 1)
    if needed > MAX_MEMORY:
        raise StockError(
            f"{resamples:,} resamples of {len(labels):,} groups need {needed / 2**30:.1f} GB of memory; the limit is "
            f"{MAX_MEMORY / 2**30:.0f} GB. Use fewer resamples, groupings or measures"
        )
    whole = _Sample(cells, cells.resample(resamples, int(seed), strata), strata)
    in_groups = whole
    if strata is not None and places:
        in_groups = _sample_within_places(
            _groups(pool, places)[0],
            kept,
            group_of_row,
            strata,
            model_of_pool_row,
            pool_area,
            cells,
            resamples,
            int(seed),
        )
        notes.append(
            "Ranges by place: the pools are formed within each place, whose floor area NREL set in advance. The total "
            "of all places uses the pools of the whole table, so its range does not follow from those of the places."
        )
    used = [*by, *measures, "weight", *([_AREA] if area_used else [])]
    counts = _row_counts(group_of_row, len(labels), _estimated(table, used)) | {"models": cells.models_per_group()}

    # Figure name, measure, unit, numerator, denominator. A share is divided by the same column of all groups together.
    figures: list[tuple[str, str | None, str, str, str | None]] = [
        ("count", None, units, "weight", None),
        ("share_of_count", None, f"share of {units}", "weight", _ALL),
    ]
    for c in measured:
        figures += [
            ("total", c.key, str(c.unit), c.key, None),
            ("share_of_total", c.key, f"share of {c.unit}", c.key, _ALL),
            ("mean", c.key, f"{c.unit} per {unit}", c.key, "weight"),
        ]
        if c.unit == "kWh" and area_used:
            figures.append(("per_floor_area", c.key, "kWh per ft2", c.key, _AREA))

    records = []
    rows_out = [*enumerate(labels), (len(labels), (TOTAL,) * len(groupings))]
    for g, label in rows_out if groupings else rows_out[-1:]:
        sample = in_groups if g < len(labels) else whole
        for figure, measure, figure_unit, top, bottom in figures:
            value = _figure(cells.point, top, bottom, g)[0]
            low, high, status = _range(value, _figure(sample.drawn, top, bottom, g), counts["models"][g] >= min_models)
            if design.floor_area_allocated and strata is None and status != TOO_FEW:
                low, high, status = np.nan, np.nan, no_strata
            parts = [(top, g)]
            if bottom is not None:
                parts.append((top, len(labels)) if bottom == _ALL else (bottom, g))
            effective = min(cells.effective_models(*part) for part in parts)
            left_out = max(map(sample.left_out, *zip(*parts, strict=True)))
            fixed_area = figure in ("total", "share_of_total") and measure == _AREA and low == high
            shown = status == SAMPLING_ONLY and not fixed_area
            few = effective < FEW_EFFECTIVE_MODELS * (1 - 1e-9)  # 15 equal models may add up to 14.999...
            few = few and value != 0 and not np.isnan(value)  # nothing is carried
            steered_group = basis.too_wide or (bool(steered) and g < len(labels))
            records.append(
                dict(zip(by, label, strict=True))
                | {"figure": figure, "measure": measure, "unit": figure_unit}
                | {"value": value, "low": low, "high": high, "range": status}
                | {name: int(n[g]) for name, n in counts.items()}
                | {"effective_models": effective, "carried_by_few_models": few}
                | {"single_model_share": left_out, "range_too_narrow": bool(left_out > limit) and shown}
                | {"range_too_wide": steered_group and status == SAMPLING_ONLY and low < high}
            )
    if any(record["range_too_wide"] for record in records):
        notes.append(design.too_wide_note)
    names = [*by, "figure", "measure", "unit", "value", "low", "high", "range"]
    names += ["rows", "models", "effective_models", "carried_by_few_models"]
    names += ["single_model_share", "range_too_narrow", "range_too_wide", "estimated_rows"]
    if places and not design.floor_area_allocated:
        notes.append(HOMES_BY_PLACE)
    if design.floor_area_allocated and strata is not None and any(c.key == _COUNTY for c in places):
        notes.append(SHARES_BY_COUNTY)
    if models >= min_models and not design.floor_area_allocated and cells.equal_model_weights():
        notes.append(
            f"Every model has the same weight, so the total count of {units} is the same in every resample. Its range "
            "has no width by construction; that does not mean the count is certain."
            + (
                " For part of a state, the number of models that fall in it may also vary; this is not shown."
                * bool(filters)
            )
        )
    method: dict[str, Any] = {
        "name": "models within strata, floor area held fixed" if design.floor_area_allocated else "whole models",
        "resampled": "model_id",
        "rows": len(table),
        "models": int(counts["models"][-1]),
        "resamples": int(resamples),
        "seed": int(seed),
        "percentiles": list(PERCENTILES),
        "min_models": int(min_models),
        "numpy": np.__version__,
        "pandas": pd.__version__,
        "pyarrow": pa.__version__,
    }
    if strata is not None:
        amounts = {_AREA: area} | {c.key: columns[c.key] for c in measured}
        alone, left_out_of = (
            {key: _average(per_model[model_of_row], amount) for key, amount in amounts.items()}
            for per_model in ((strata.size == 1).astype(float), strata.left_out)
        )
        method |= {
            "held_fixed": _AREA,
            "strata_fields": list(design.strata),
            "allocation_fields": list(design.allocation),
            "strata": len(strata.sizes),
            "strata_formed_from_rows": len(pool),
            "single_model_strata": int((strata.sizes == 1).sum()),
            "one_model_strata_share": alone,
            "single_model_share": left_out_of,
            **({"strata_within": [c.key for c in places]} if places else {}),
            "share_left_out_by_models_in_stratum": {str(n): share for n, share in LEFT_OUT.items()},
            "max_single_model_share": float(limit),
        }
        if any(alone.values()):
            of = [f"{_percent(share)} of {_in_words(key)}" for key, share in alone.items()]
            listed = " and ".join(filter(None, [", ".join(of[:-1]), of[-1]]))
            notes.append(
                f"{listed} comes from groups with a single model. The ranges leave out its variation, so they are "
                "somewhat too narrow."
            )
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
        location = concept.key.startswith(_LOCATION) and dtype != "number"
        if concept.dtype not in dtype.split(" or ") and not location:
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
    places = [c.key for c in ontology.concepts if c.key.startswith(_LOCATION) and product in dict(c.basis)]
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


def _stratum_of_model(
    table: pd.DataFrame, fields: tuple[str, ...], model_of_row: np.ndarray, models: int
) -> np.ndarray:
    """Each model's stratum as a number, in the order of the fields' values as text."""
    code = np.zeros(len(table), dtype=np.int64)
    for field in fields:
        gaps = int(table[field].isna().sum())
        if gaps:
            raise StockError(
                f"{field}: {gaps} row{'s have' if gaps > 1 else ' has'} no value, so its models have no pool"
            )
        values, own = np.unique(table[field].astype(str).to_numpy(dtype=object), return_inverse=True)
        code = code * len(values) + own
    found, stratum = np.unique(code, return_inverse=True)
    pairs = np.unique(model_of_row * len(found) + stratum)
    model, stratum = np.divmod(pairs, len(found))
    several = int((np.bincount(model, minlength=models) > 1).sum())
    if several:
        raise StockError(f"{several} model{'s are' if several > 1 else ' is'} in more than one group of {list(fields)}")
    return stratum


def _average(per_row: np.ndarray, amount: np.ndarray) -> float:
    """The average of ``per_row``, weighted by the size of ``amount``. 0 where there is nothing to weight by."""
    size = np.abs(amount)
    return float((per_row * size).sum() / size.sum()) if size.sum() > 0 else 0.0


def _in_words(measure: str) -> str:
    """``annual_energy.natural_gas.total`` as "natural gas"."""
    return measure.removeprefix("annual_energy.").removesuffix(".total").replace(".", " ").replace("_", " ")


def _percent(share: float) -> str:
    if 0 < share < 0.001:
        return "less than 0.1%"
    return f"{share:.0%}" if share == 0 or share >= 0.1 else f"{share:.1%}"


def _groups(table: pd.DataFrame, concepts: list[Concept]) -> tuple[np.ndarray, list[tuple[str, ...]]]:
    """Each row's group as a number, and the groups found, in the order of the ontology's values, missing last.
    Locations have no list of values and come in alphabetical order."""
    code = np.zeros(len(table), dtype=np.int64)
    values: list[tuple[str, ...]] = []
    for concept in concepts:
        column = table[concept.key].astype(object)
        problems = concept.validate(column)
        if problems:
            raise StockError("; ".join(p.message for p in problems))
        allowed = (*(concept.allowed_values or sorted(set(column.dropna()))), MISSING)
        values.append(allowed)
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


class _Strata:
    """The pools that models are drawn within, and the floor area that each keeps in every resample."""

    def __init__(self, of_model: np.ndarray, model_of_row: np.ndarray, area: np.ndarray):
        self.of_model = of_model
        self.sizes = np.bincount(of_model)
        self.size = self.sizes[of_model]  # per model
        self.left_out = np.array([LEFT_OUT.get(n, 0.0) for n in self.size.tolist()])  # per model
        self._area = np.bincount(model_of_row, weights=area, minlength=len(of_model))
        self._held = np.bincount(of_model, weights=self._area)
        self._order = np.argsort(of_model, kind="stable")  # models by stratum
        self._size = self.sizes[of_model[self._order]]
        self._start = (np.cumsum(self.sizes) - self.sizes)[of_model[self._order]]

    def draw(self, rng: np.random.Generator) -> np.ndarray:
        """How much each model counts in one resample: the times it was drawn, times its stratum's factor."""
        drawn = self._order[self._start + rng.integers(0, self._size)]
        times = np.bincount(drawn, minlength=len(self.of_model))
        got = np.bincount(self.of_model, weights=times * self._area)
        # Not a number where the drawn models have no floor area to scale. A stratum of no floor area at all is either
        # empty (no weight, so that its factor does not matter) or cannot be held.
        factor = np.divide(self._held, got, out=np.full(len(got), np.nan), where=got > 0)
        return times * factor[self.of_model]


class _Cells:
    """Weighted sums per model and group. A resample only changes how many times each model's sums are counted.

    Results are arrays of (resample, group), with the total of all groups as the last group. ``models`` counts the
    models that can be drawn, of which some may have no cell.
    """

    def __init__(self, group: np.ndarray, model: np.ndarray, groups: int, models: int, columns: dict[str, np.ndarray]):
        self.groups, self.models, self.columns = groups, models, columns
        pairs, cell = np.unique(model * groups + group, return_inverse=True)  # only the pairs that occur
        self.model, self.group = np.divmod(pairs, groups)
        self.sums = {name: np.bincount(cell, weights=v, minlength=len(pairs)) for name, v in columns.items()}
        self.point = {name: self._add_up(v)[None, :] for name, v in self.sums.items()}

    def _add_up(self, per_cell: np.ndarray) -> np.ndarray:
        by_group = np.bincount(self.group, weights=per_cell, minlength=self.groups)
        return np.append(by_group, by_group.sum())

    def resample(self, resamples: int, seed: int, strata: _Strata | None = None) -> dict[str, np.ndarray]:
        rng = np.random.default_rng(seed)
        out = {name: np.empty((resamples, self.groups + 1)) for name in self.sums}
        for r in range(resamples):
            if strata is None:
                times = np.bincount(rng.integers(0, self.models, self.models), minlength=self.models)
            else:
                times = strata.draw(rng)
            for name, v in self.sums.items():
                # A cell that adds nothing stays zero, even where its stratum has no factor.
                out[name][r] = self._add_up(np.multiply(times[self.model], v, out=np.zeros(len(v)), where=v != 0))
        return out

    def models_per_group(self) -> np.ndarray:
        return np.append(np.bincount(self.group, minlength=self.groups), len(np.unique(self.model)))

    def average(self, per_model: np.ndarray, name: str, g: int) -> float:
        """The average of a value per model over a sum's parts."""
        return _average(per_model[self.model], self.sums[name] * (1 if g == self.groups else self.group == g))

    def _per_model(self, name: str) -> np.ndarray:
        return np.bincount(self.model, weights=self.sums[name], minlength=self.models)

    def equal_model_weights(self) -> bool:
        w = self._per_model("weight")
        return self.models > 1 and bool(np.allclose(w, w[0], rtol=1e-9, atol=0))

    def effective_models(self, name: str, g: int) -> float:
        parts = self._per_model(name) if g == self.groups else self.sums[name][self.group == g]
        squares = (parts**2).sum()
        return float(np.abs(parts).sum() ** 2 / squares) if squares > 0 else 0.0


@dataclass(frozen=True)
class _Sample:
    """The resampled sums, and the strata they were drawn within."""

    cells: _Cells
    drawn: dict[str, np.ndarray]
    strata: _Strata | None

    def left_out(self, name: str, g: int) -> float:
        """The share of a sum's variation that small strata leave out."""
        return self.cells.average(self.strata.left_out, name, g) if self.strata else np.nan


def _sample_within_places(
    place_of_pool_row: np.ndarray,
    kept: np.ndarray,
    group_of_row: np.ndarray,
    strata: _Strata,
    model_of_pool_row: np.ndarray,
    pool_area: np.ndarray,
    cells: _Cells,
    resamples: int,
    seed: int,
) -> _Sample:
    """Resamples in which each place draws from its own strata. What is drawn is a model in one place, so a model that
    stands in two places is drawn for each of them apart. With a single place this is the same as without places."""
    pairs, unit_of_row = np.unique(place_of_pool_row * cells.models + model_of_pool_row, return_inverse=True)
    place, model = np.divmod(pairs, cells.models)
    of_unit = np.unique(place * len(strata.sizes) + strata.of_model[model], return_inverse=True)[1]
    own = _Strata(of_unit, unit_of_row, pool_area)
    units = _Cells(group_of_row, unit_of_row[kept], cells.groups, len(pairs), cells.columns)
    return _Sample(units, units.resample(resamples, seed, own), own)


def _figure(sums: dict[str, np.ndarray], top: str, bottom: str | None, g: int) -> np.ndarray:
    """One figure of group ``g`` in every resample. Not a number where it would divide by zero."""
    x = sums[top][:, g]
    if bottom is None:
        return x
    y = sums[top][:, -1] if bottom == _ALL else sums[bottom][:, g]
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
