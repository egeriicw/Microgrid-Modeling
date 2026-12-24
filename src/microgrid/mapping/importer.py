"""Apply a mapping profile to a table.

Nothing is dropped or filled silently: one row out per row in, and every value that was not carried over, filled or
estimated is counted in the report.
"""

from __future__ import annotations

import copy
import re
from collections import Counter
from collections.abc import Hashable, Iterable
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq

from microgrid.mapping.errors import MappingError
from microgrid.mapping.functions import get_transform
from microgrid.mapping.profile import FamilyPattern, FieldRule, MappingProfile
from microgrid.mapping.report import ConceptReport, ImportReport
from microgrid.mapping.units import is_convertible
from microgrid.ontology import Concept, Ontology, OntologyError, Problem

_NUMBER = re.compile(r"[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?")
_WHOLE = re.compile(r"[+-]?[0-9]+")


@dataclass(frozen=True)
class ImportResult:
    """``table`` has one column per mapped concept: numbers as float64, whole numbers as Int64, categories as a pandas
    categorical over the ontology's allowed values, codes and text as string. It keeps the source's row index.
    """

    table: pd.DataFrame
    report: ImportReport


def import_table(df: pd.DataFrame, profile: MappingProfile, ontology: Ontology) -> ImportResult:
    """Map ``df`` onto the ontology. Raises MappingError if a source field is missing, or, when the profile says
    ``unmapped_values: fail``, if any value is not recognised or has the wrong type.
    """
    plan = _plan(profile, ontology, list(df.columns))
    return _run(df, plan, profile, ontology)


def import_file(path: Path | str, profile: MappingProfile, ontology: Ontology) -> ImportResult:
    """``import_table`` for a Parquet or CSV file, reading only the fields the profile needs. Everything in a CSV is
    read as text and only an empty cell is missing, so codes keep their leading zeros and "NA" stays a value.
    """
    path = Path(path)
    readers = {".parquet": (_parquet_fields, _read_parquet), ".csv": (_csv_fields, _read_csv)}
    if path.suffix.lower() not in readers:
        raise MappingError(f"cannot import {path}: only {sorted(readers)} files are supported")
    list_fields, read = readers[path.suffix.lower()]
    try:
        fields = list_fields(path)
        plan = _plan(profile, ontology, fields)
        # With no field needed (constants only), one is still read, for the number of rows.
        needed = [f for f in fields if f in plan.used] or fields[:1]
        df = read(path, needed)
    except (OSError, pa.ArrowException) as exc:
        raise MappingError(f"cannot read {path}: {exc}") from exc
    except MappingError as exc:
        raise MappingError(f"{path}: {exc}") from exc
    return _run(df, plan, profile, ontology)


def _parquet_fields(path: Path) -> list[str]:
    return list(pq.read_schema(path).names)


def _read_parquet(path: Path, fields: list[str]) -> pd.DataFrame:
    table = pq.read_table(path, columns=fields)
    # ignore_metadata: a field that pandas saved as an index is a field like any other.
    return table.to_pandas(ignore_metadata=True, integer_object_nulls=True)


_CSV_PARSE = {"newlines_in_values": True, "ignore_empty_lines": False}


def _csv_fields(path: Path) -> list[str]:
    with pa_csv.open_csv(path, parse_options=pa_csv.ParseOptions(**_CSV_PARSE)) as reader:
        return list(reader.schema.names)


def _read_csv(path: Path, fields: list[str]) -> pd.DataFrame:
    options = pa_csv.ConvertOptions(
        include_columns=fields,
        column_types={f: pa.string() for f in fields},
        null_values=[""],
        strings_can_be_null=True,
    )
    table = pa_csv.read_csv(path, parse_options=pa_csv.ParseOptions(**_CSV_PARSE), convert_options=options)
    return table.to_pandas()


# --- which source field feeds which concept -------------------------------------------------------------------------


@dataclass(frozen=True)
class _Plan:
    rules: tuple[tuple[Concept, FieldRule], ...]
    fields: tuple[Any, ...]  # every field of the source
    used: frozenset[str]
    unmapped_fields: tuple[str, ...]


def _plan(profile: MappingProfile, ontology: Ontology, fields: list[Any]) -> _Plan:
    if profile.ontology_version != ontology.version:
        raise MappingError(
            f"profile {profile.name} is for ontology version {profile.ontology_version}, not {ontology.version}"
        )
    have = set(fields)
    wanted = {f for r in profile.rules for f in r.inputs}
    errors = []
    absent = sorted(wanted - have)
    if absent:
        errors.append(f"field(s) named by the profile are not in the source: {', '.join(map(repr, absent))}")

    matched: list[tuple[FamilyPattern, str, str]] = []  # pattern, field, concept
    for pattern in profile.patterns:
        hits = [(f, target) for f, target in pattern.targets if f in have]
        matched += [(pattern, f, concept) for f, (concept, _, _) in hits]
        if not hits:
            errors.append(f"pattern {pattern.template!r} matches no source field")
            continue
        for table, position in ((pattern.fuels, 1), (pattern.end_uses, 2)):
            seen = {target[position] for _, target in hits}
            idle = [token for token, _ in table if token not in seen]
            if idle:
                errors.append(f"pattern {pattern.template!r}: no source field for {', '.join(map(repr, idle))}")

    by_concept: dict[str, list[str]] = {}
    for _, f, concept in matched:
        by_concept.setdefault(concept, []).append(f)
    for concept, sources in by_concept.items():
        if len(sources) > 1:
            errors.append(f"{concept}: more than one source field lands on it: {', '.join(map(repr, sources))}")

    used = frozenset(wanted | {f for _, f, _ in matched})
    unmapped: dict[str, None] = {}
    for pattern in profile.patterns:
        before, middle, after = map(re.escape, pattern.parts)
        shape = re.compile(f"{before}.+{middle}.+{after}", re.DOTALL)
        extra = [f for f in fields if isinstance(f, str) and f not in used and shape.fullmatch(f)]
        if extra and pattern.unmapped_fields == "fail":
            errors.append(
                f"pattern {pattern.template!r}: field(s) fit it but have no concept in its tables: "
                f"{', '.join(map(repr, extra))}"
            )
        unmapped |= dict.fromkeys(extra)

    repeated = sorted(f for f, n in Counter(fields).items() if n > 1 and f in used)
    if repeated:
        errors.append(f"field(s) appear more than once in the source: {', '.join(map(repr, repeated))}")
    if errors:
        raise MappingError(f"cannot import through {profile.name}: " + "; ".join(errors))

    rules = list(profile.rules)
    for p, f, concept in matched:
        rules.append(FieldRule(concept, "pattern", (f,), p.unit, p.factor, missing_tokens=p.missing_tokens))
    try:
        pairs = tuple((ontology.concept(r.concept), r) for r in rules)
    except OntologyError as exc:
        raise MappingError(f"profile {profile.name} does not fit this ontology: {exc}") from exc
    return _Plan(pairs, tuple(fields), used, tuple(unmapped))


# --- applying the rules ---------------------------------------------------------------------------------------------


def _run(df: pd.DataFrame, plan: _Plan, profile: MappingProfile, ontology: Ontology) -> ImportResult:
    columns: dict[str, Any] = {}
    concepts: list[ConceptReport] = []
    problems: list[Problem] = []
    for concept, rule in plan.rules:
        column, counts, found = _apply(concept, rule, df)
        columns[concept.key] = column
        concepts.append(counts)
        problems += found
    if problems and profile.unmapped_values == "fail":
        listing = "\n".join(f"  {p.message}" for p in problems)
        raise MappingError(
            f"cannot import through {profile.name}; values not recognised or of the wrong type:\n{listing}"
        )
    table = pd.DataFrame(columns, index=df.index)
    report = ImportReport(
        profile=profile.name,
        profile_version=profile.version,
        source=profile.source,
        ontology_version=ontology.version,
        rows_in=len(df),
        rows_out=len(table),
        concepts=tuple(concepts),
        unrecognised=tuple(p for p in problems if p.kind == "unrecognised_value"),
        type_problems=tuple(p for p in problems if p.kind != "unrecognised_value"),
        unmapped_fields=plan.unmapped_fields,
        unused_fields=tuple(str(f) for f in plan.fields if f not in plan.used),
    )
    return ImportResult(table, report)


def _apply(concept: Concept, rule: FieldRule, df: pd.DataFrame) -> tuple[Any, ConceptReport, list[Problem]]:
    """One output column, its report, and what was wrong with it. Rows with a problem come back missing."""
    rows = len(df)
    # On a plain row number, so a function that reorders rows is noticed even if the source index repeats.
    inputs = [_input(df[f], rule.missing_tokens) for f in rule.inputs]
    problems: list[Problem] = []
    if rule.kind == "constant":
        gap = pd.Series(False, index=pd.RangeIndex(rows))
        values = pd.Series([rule.constant] * rows, dtype=object)
    else:
        gap = pd.concat([s.isna() for s in inputs], axis=1).all(axis=1)  # no input has a value
        if rule.kind == "values":
            values, problems = _translate(concept, rule, inputs[0])
        elif rule.kind == "function":
            values, problems = _call(concept, rule, inputs, gap)
        else:
            values = inputs[0]
    if concept.dtype in ("number", "integer"):
        values = _to_numbers(values)
        if rule.factor != 1:
            values = _scale(values, float(rule.factor))

    filled = 0
    if rule.default is not None and gap.any():
        values = values.astype(object).mask(gap, rule.default)
        filled = int(gap.sum())

    found = concept.validate(values)
    if found:
        values = values.astype(object).mask(_is_bad(concept, values), None)
    problems += found

    present = int(values.notna().sum())
    estimated = (filled if rule.default_is_estimate else 0) + (present - filled if rule.is_estimate else 0)
    report = ConceptReport(
        concept=concept.key,
        rule=rule.kind,
        source_fields=rule.inputs,
        source_unit=rule.unit,
        unit=concept.unit,
        unit_assumed=bool(rule.inputs) and rule.unit is None and is_convertible(concept.unit),
        rows=rows,
        present=present,
        filled_by_default=filled,
        estimated=estimated,
    )
    return _store(concept, values), report, problems


def _input(source: pd.Series, missing_tokens: tuple[str, ...]) -> pd.Series:
    s = source.reset_index(drop=True)
    if not _is_plain_number(s):
        s = s.astype(object)
    if missing_tokens and s.dtype == object:
        s = s.mask(pd.Series([isinstance(v, str) and v in missing_tokens for v in s], index=s.index, dtype=bool), None)
    return s


def _translate(concept: Concept, rule: FieldRule, source: pd.Series) -> tuple[pd.Series, list[Problem]]:
    table = {_value_key(k): target for k, target in rule.values}
    out: list[str | None] = []
    unknown = []
    for v, missing in zip(source, source.isna(), strict=True):
        target = None if missing else table.get(_value_key(v))
        out.append(target)
        if target is None and not missing:
            unknown.append(v)
    text = f"{{value!r}} in {rule.inputs[0]!r} is not in the profile's values table"
    return pd.Series(out, index=source.index, dtype=object), _unrecognised(concept, unknown, text)


def _value_key(v: Any) -> Hashable:
    """Keeps true apart from 1, which Python treats as the same key. A value that cannot be a key matches nothing."""
    if isinstance(v, (str, bool, int, float, np.generic)):
        return isinstance(v, (bool, np.bool_)), v
    return None


def _call(
    concept: Concept, rule: FieldRule, inputs: list[pd.Series], gap: pd.Series
) -> tuple[pd.Series, list[Problem]]:
    assert rule.function is not None
    where = f"{concept.key}: function {rule.function!r}"
    try:
        # Copies, so a function cannot change the source table, what is reported below, or the profile.
        out = get_transform(rule.function)(*(s.copy() for s in inputs), **copy.deepcopy(dict(rule.args)))
    except Exception as exc:
        raise MappingError(f"{where} failed: {type(exc).__name__}: {exc}") from exc
    if not isinstance(out, pd.Series):
        raise MappingError(f"{where} must return a Series, got {type(out).__name__}")
    if not out.index.equals(gap.index):
        raise MappingError(f"{where} must return the same rows in the same order")
    if (gap & out.notna()).any():
        raise MappingError(f"{where} gave a value where every input is missing; use default in the profile for that")
    lost = out.isna() & ~gap
    rows = list(zip(*(_nones(s[lost]) for s in inputs), strict=True))
    unknown = [r[0] for r in rows] if len(inputs) == 1 else rows
    text = f"function {rule.function!r} gave no value for {{value!r}} in {', '.join(map(repr, rule.inputs))}"
    values = out if _is_plain_number(out) else out.astype(object)
    return values, _unrecognised(concept, unknown, text)


def _nones(s: pd.Series) -> list[Any]:
    return [None if missing else v for v, missing in zip(s, s.isna(), strict=True)]


def _unrecognised(concept: Concept, values: Iterable[Any], text: str) -> list[Problem]:
    first: dict[Hashable, Any] = {}
    counts: Counter[Hashable] = Counter()
    for v in values:
        k = (type(v), repr(v))
        first.setdefault(k, v)
        counts[k] += 1
    return [
        Problem(
            concept.key,
            "unrecognised_value",
            n,
            f"{concept.key}: {text.replace('{value!r}', repr(first[k]))} ({n} row{'s' if n > 1 else ''})",
            first[k],
        )
        for k, n in counts.most_common()
    ]


def _is_plain_number(s: pd.Series) -> bool:
    return pd.api.types.is_integer_dtype(s.dtype) or pd.api.types.is_float_dtype(s.dtype)


def _to_numbers(s: pd.Series) -> pd.Series:
    """Text that is exactly a plain number becomes one. Anything else is left for validation to report."""
    if _is_plain_number(s):
        return s

    def read(v: Any) -> Any:
        if not isinstance(v, str) or not _NUMBER.fullmatch(v):
            return v
        if _WHOLE.fullmatch(v) and len(v) < 1000:
            return int(v)
        number = float(v)
        return number if np.isfinite(number) else v

    return pd.Series([read(v) for v in s], index=s.index, dtype=object)


def _scale(s: pd.Series, factor: float) -> pd.Series:
    if _is_plain_number(s):
        return pd.Series(s.to_numpy(dtype="float64", na_value=np.nan) * factor, index=s.index)

    def times(v: Any) -> Any:
        is_number = isinstance(v, (int, float, Decimal, np.integer, np.floating)) and not isinstance(v, bool)
        return float(v) * factor if is_number else v

    return pd.Series([times(v) for v in s], index=s.index, dtype=object)


def _is_bad(concept: Concept, s: pd.Series) -> pd.Series:
    """The rows ``concept.validate`` objects to. It is asked about one distinct value at a time, so there is only one
    definition of what is valid.
    """
    verdicts: dict[Hashable, bool] = {}

    def bad(v: Any) -> bool:
        k = (type(v), repr(v))
        if k not in verdicts:
            verdicts[k] = bool(concept.validate(pd.Series([v], dtype=object)))
        return verdicts[k]

    return pd.Series([bad(v) for v in s.astype(object)], index=s.index, dtype=bool)


def _store(concept: Concept, s: pd.Series) -> Any:
    """The validated column in the concept's storage type."""
    try:
        if concept.dtype == "number":
            if _is_plain_number(s):
                return s.to_numpy(dtype="float64", na_value=np.nan)
            return np.array([np.nan if v is None else float(v) for v in _nones(s)], dtype="float64")
        if concept.dtype == "integer":
            # Built from int64 and a mask: pd.array may pass through float and lose digits.
            whole = np.array([0 if v is None else int(v) for v in _nones(s)], dtype="int64")
            return pd.arrays.IntegerArray(whole, s.isna().to_numpy(dtype=bool))
    except OverflowError as exc:
        raise MappingError(f"{concept.key}: a value is too large to store ({exc})") from exc
    if concept.dtype == "category":
        return pd.Categorical(_nones(s), categories=list(concept.allowed_values))
    return pd.array(_nones(s), dtype="string")
