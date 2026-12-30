"""Apply a mapping profile to a table.

Nothing is dropped or filled silently: one row out per row in, and every value that was not carried over, filled or
estimated is counted in the report. Three things are left as they are; the report has a note where one applies:

- A concept's allowed range is checked on the result of a sum, not its parts.
- Number text that is not exactly a whole number is rounded to the nearest float.
- A blank line is not a row, which in a CSV with one column means that an empty cell must be written as "".

A cell in a CSV may hold up to ``MAX_CELL`` characters, and a row up to ``_CSV_BLOCK`` bytes. A file may have up to
``MAX_FILE_BYTES`` bytes, ``MAX_ROWS`` rows (in a CSV: lines) and, for Parquet, ``MAX_UNPACKED_BYTES`` bytes unpacked.
More is refused before the rows are read.
"""

from __future__ import annotations

import copy
import csv
import io
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq

from microgrid.mapping.errors import MappingError
from microgrid.mapping.functions import get_transform, picked_input, usable_part
from microgrid.mapping.profile import FamilyPattern, FieldRule, MappingProfile
from microgrid.mapping.report import ConceptReport, ImportReport, describe
from microgrid.mapping.units import is_convertible
from microgrid.mapping.values import (
    distinct,
    in_units,
    is_plain_number,
    missing,
    normalise,
    read_number,
    text_holding,
    too_large,
    value_key,
    with_none,
)
from microgrid.ontology import Concept, Ontology, OntologyError, Problem


@dataclass(frozen=True)
class ImportResult:
    """``table`` has one column per mapped concept: numbers as float64, whole numbers as Int64, categories as a pandas
    categorical over the ontology's allowed values, codes and text as string. It keeps the source's row index.

    A concept with any estimated or default-filled row is followed by a true/false column ``<concept>__estimated``,
    true for the rows whose value is an estimate.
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
    read as text and only an empty cell is missing, so codes keep their leading zeros and "NA" stays a value. A blank
    line in a CSV is not a row, and a header alone is a table without rows.
    """
    path = Path(path)
    readers = {".parquet": (_parquet_fields, _read_parquet), ".csv": (_csv_fields, _read_csv)}
    if path.suffix.lower() not in readers:
        raise MappingError(f"cannot import {path}: only {sorted(readers)} files are supported")
    list_fields, read = readers[path.suffix.lower()]
    try:
        _check_size(path)
        fields = list_fields(path)
        plan = _plan(profile, ontology, fields)
        # With no field needed (constants only), one is still read, for the number of rows.
        needed = [f for f in fields if f in plan.used] or fields[:1]
        notes = (
            ("a blank line in a CSV with one column is not a row",) if read is _read_csv and len(fields) == 1 else ()
        )
        return _run(read(path, needed), plan, profile, ontology, notes)
    except (OSError, UnicodeDecodeError, pa.ArrowException) as exc:
        raise MappingError(f"cannot read {path}: {exc}") from exc
    except MappingError as exc:
        raise MappingError(f"{path}: {exc}", exc.problems) from exc


# The largest file of NREL's among those in use has 37,800 rows, 33 MB, and 36 MB unpacked.
MAX_FILE_BYTES = 2 << 30
MAX_ROWS = 10_000_000
MAX_UNPACKED_BYTES = 8 << 30


def _check_size(path: Path) -> None:
    """Refuse a file that would fill the memory. A small Parquet file can unpack to any size."""
    found = [(path.stat().st_size, MAX_FILE_BYTES, "bytes")]
    if found[0][0] <= MAX_FILE_BYTES:
        if path.suffix.lower() == ".parquet":
            about = pq.read_metadata(path)
            unpacked = sum(about.row_group(i).total_byte_size for i in range(about.num_row_groups))
            found += [(about.num_rows, MAX_ROWS, "rows"), (unpacked, MAX_UNPACKED_BYTES, "bytes when unpacked")]
        else:
            with path.open("rb") as raw:
                lines = sum(block.count(b"\n") for block in iter(lambda: raw.read(1 << 20), b""))
            found.append((lines, MAX_ROWS, "lines"))
    for n, most, what in found:
        if n > most:
            raise MappingError(f"the file has {n:,} {what}; more than {most:,} are not read")


def _parquet_fields(path: Path) -> list[str]:
    return list(pq.read_schema(path).names)


def _read_parquet(path: Path, fields: list[str]) -> pd.DataFrame:
    table = pq.read_table(path, columns=fields)
    # ignore_metadata: a field that pandas saved as an index is a field like any other.
    return table.to_pandas(ignore_metadata=True, integer_object_nulls=True)


MAX_CELL = 10_000_000
_CSV_BLOCK = 1 << 26  # Arrow needs every row to fit in one block; this holds the longest cell in any alphabet
_CSV_PARSE = pa_csv.ParseOptions(newlines_in_values=True)


def _csv_read_options() -> pa_csv.ReadOptions:
    return pa_csv.ReadOptions(block_size=_CSV_BLOCK)


def _csv_source(path: Path) -> Any:
    """The file, with a line end added to a short one that lacks it: Arrow refuses a header line that never ends."""
    size = path.stat().st_size
    if not 0 < size < _CSV_BLOCK:
        return path
    data = path.read_bytes()
    return path if data.endswith((b"\n", b"\r")) else io.BytesIO(data + b"\n")


def _explain_csv(exc: pa.ArrowException) -> MappingError:
    if "straddling" in str(exc):
        return MappingError(f"a row is longer than {_CSV_BLOCK:,} bytes, or a quote is never closed")
    return MappingError(f"cannot be read as CSV: {exc}")


def _csv_fields(path: Path) -> list[str]:
    try:
        with pa_csv.open_csv(_csv_source(path), _csv_read_options(), _CSV_PARSE) as reader:
            return list(reader.schema.names)
    except pa.ArrowInvalid as exc:
        raise _explain_csv(exc) from exc


def _read_csv(path: Path, fields: list[str]) -> pd.DataFrame:
    options = pa_csv.ConvertOptions(
        include_columns=fields,
        column_types={f: pa.string() for f in fields},
        null_values=[""],
        strings_can_be_null=True,
    )
    try:
        table = pa_csv.read_csv(_csv_source(path), _csv_read_options(), _CSV_PARSE, options)
    except pa.ArrowInvalid as exc:
        raise _explain_csv(exc) from exc
    _check_csv_quoting(path, table.num_rows)
    return table.to_pandas()


def _check_csv_quoting(path: Path, rows: int) -> None:
    """Arrow accepts a quote that is never closed, or closed too early, and swallows the rows after it. A second reader
    that refuses both has to find the same number of rows.
    """
    with path.open("rb") as raw:
        if not any(b'"' in block for block in iter(lambda: raw.read(1 << 20), b"")):
            return
    with path.open(encoding="utf-8-sig", newline="") as text:
        reader = csv.reader(text, strict=True)
        usual_limit = csv.field_size_limit(MAX_CELL)
        try:
            found = sum(1 for record in reader if record) - 1
        except csv.Error as exc:
            if "field limit" in str(exc):
                raise MappingError(
                    f"a cell at or before line {reader.line_num} is longer than {MAX_CELL:,} characters, or its quote "
                    "is never closed"
                ) from exc
            raise MappingError(f"broken quoting at or before line {reader.line_num}: {exc}") from exc
        finally:
            csv.field_size_limit(usual_limit)
    if found != rows:
        raise MappingError(f"broken quoting: the file reads as {rows} or as {found} rows depending on its quotes")


# --- which source field feeds which concept -------------------------------------------------------------------------


@dataclass(frozen=True)
class _Plan:
    rules: tuple[tuple[Concept, FieldRule], ...]
    fields: tuple[Any, ...]  # every field of the source
    used: frozenset[str]
    unmapped_fields: tuple[str, ...]
    ignored_fields: tuple[str, ...]
    absent_pairs: tuple[tuple[str, str], ...]


def _plan(profile: MappingProfile, ontology: Ontology, fields: list[Any]) -> _Plan:
    if profile.ontology_version != ontology.version:
        raise MappingError(
            f"profile {profile.name} is for ontology version {profile.ontology_version}, not {ontology.version}"
        )
    have = set(fields)
    wanted = {f for r in profile.rules for f in r.inputs}
    errors = []
    unknown = sorted(wanted - have)
    if unknown:
        errors.append(f"field(s) named by the profile are not in the source: {', '.join(map(repr, unknown))}")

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
        gone = [f for f in pattern.ignore if f not in have]
        read = [f for f in pattern.ignore if f in wanted or any(f == m for _, m, _ in matched)]
        if read:
            errors.append(f"pattern {pattern.template!r}: ignore: read by a rule: {', '.join(map(repr, read))}")
        if gone:
            errors.append(f"pattern {pattern.template!r}: ignore: not in the source: {', '.join(map(repr, gone))}")

    by_concept: dict[str, list[str]] = {}
    by_field: dict[str, list[str]] = {}
    for _, f, concept in matched:
        by_concept.setdefault(concept, []).append(f)
        by_field.setdefault(f, []).append(concept)
    for concept, sources in by_concept.items():
        if len(sources) > 1:
            errors.append(f"{concept}: more than one source field lands on it: {', '.join(map(repr, sources))}")
    for f, concepts in by_field.items():
        if len(concepts) > 1:
            errors.append(f"field {f!r} is read by two patterns, as {' and as '.join(concepts)}")

    absent: dict[tuple[str, str], None] = {}
    for pattern in profile.patterns:
        lacking = [(c, f) for f, (c, _, _) in pattern.targets if f not in have and c not in by_concept]
        if lacking and pattern.absent_pairs == "fail":
            names = ", ".join(f"{f!r} ({c})" for c, f in lacking)
            errors.append(f"pattern {pattern.template!r}: covered by its tables but not in the source: {names}")
        absent |= dict.fromkeys(lacking)

    used = frozenset(wanted | {f for _, f, _ in matched})
    unmapped: dict[str, None] = {}
    for pattern in profile.patterns:
        shape, skip = pattern.shape, used.union(pattern.ignore)
        extra = [f for f in fields if isinstance(f, str) and f not in skip and shape.fullmatch(f)]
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
        rules.append(
            FieldRule(concept, "pattern", (f,), p.unit, p.factor, missing_tokens=p.missing_tokens, pattern=p.template)
        )
    try:
        pairs = tuple((ontology.concept(r.concept), r) for r in rules)
    except OntologyError as exc:
        raise MappingError(f"profile {profile.name} does not fit this ontology: {exc}") from exc
    ignored = dict.fromkeys(f for p in profile.patterns for f in p.ignore)
    return _Plan(pairs, tuple(fields), used, tuple(unmapped), tuple(ignored), tuple(absent))


# --- applying the rules ---------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Column:
    values: Any
    estimated: np.ndarray
    counts: ConceptReport
    problems: list[Problem]
    seen: set[tuple[str, Any]]  # (setting, listed value) that did occur in the source
    notes: tuple[str, ...]


def _run(
    df: pd.DataFrame, plan: _Plan, profile: MappingProfile, ontology: Ontology, notes: tuple[str, ...] = ()
) -> ImportResult:
    columns: dict[str, Any] = {}
    concepts: list[ConceptReport] = []
    problems: list[Problem] = []
    seen: dict[tuple[str, str, Any], bool] = {}
    for concept, rule in plan.rules:
        column = _apply(concept, rule, df)
        columns[concept.key] = column.values
        if column.counts.filled_by_default or column.counts.estimated:
            columns[f"{concept.key}__estimated"] = column.estimated
        concepts.append(column.counts)
        problems += column.problems
        notes += column.notes
        # A pattern's tokens are shared by all its fields, so they count as seen if any one field holds them.
        where = rule.pattern or concept.key
        listed = [("missing_tokens", t) for t in rule.missing_tokens] + [
            ("estimate_when", v) for v in rule.estimate_when
        ]
        for setting, item in listed:
            seen[where, setting, item] = seen.get((where, setting, item), False) or (setting, item) in column.seen
    if problems and profile.unmapped_values == "fail":
        listing = "\n".join(describe(problems))
        raise MappingError(
            f"cannot import through {profile.name}; these values cannot be used:\n{listing}", tuple(problems)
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
        problems=tuple(problems),
        never_seen=tuple(
            (where, setting, item[1] if setting == "missing_tokens" else item)
            for (where, setting, item), hit in seen.items()
            if not hit
        ),
        notes=notes,
        absent_pairs=plan.absent_pairs,
        unmapped_fields=plan.unmapped_fields,
        ignored_fields=plan.ignored_fields,
        unused_fields=tuple(str(f) for f in plan.fields if f not in plan.used),
    )
    return ImportResult(table, report)


def _apply(concept: Concept, rule: FieldRule, df: pd.DataFrame) -> _Column:
    """One output column and everything the report says about it. Rows with a problem come back missing."""
    rows = pd.RangeIndex(len(df))
    problems: list[Problem] = []
    seen: set[tuple[str, Any]] = set()
    removed = partly = 0

    # On a plain row number, so a function that reorders rows is noticed even if the source index repeats.
    inputs = [normalise(df[f].reset_index(drop=True)) for f in rule.inputs]
    for i, field in enumerate(rule.inputs):
        for token in rule.missing_tokens:
            if token[0] in (None, field):
                hits = _find(concept, "missing_tokens", token[1], field, inputs[i])
                if hits.any():
                    inputs[i] = _without(inputs[i], hits)
                    removed += int(hits.sum())
                    seen.add(("missing_tokens", token))
        if concept.dtype in ("code", "text") and inputs[i].dtype == object:
            blank = pd.Series([isinstance(v, str) and not v.strip() for v in inputs[i]], index=rows, dtype=bool)
            inputs[i] = _without(inputs[i], blank)

    # After the missing tokens are gone: a discarded value says nothing about the result.
    listed = [pd.Series(False, index=rows) for _ in inputs]
    for v in rule.estimate_when:
        for i, field in enumerate(rule.inputs):
            hits = _find(concept, "estimate_when", v, field, inputs[i])
            if hits.any():
                listed[i] |= hits
                seen.add(("estimate_when", v))

    if rule.kind == "constant":
        gap = pd.Series(False, index=rows)
        values = pd.Series([rule.constant] * len(rows), index=rows, dtype=object)
    else:
        gap = pd.concat([missing(s) for s in inputs], axis=1).all(axis=1)  # no input has a value
        values, what = inputs[0], f"{rule.inputs[0]!r}"
        if rule.function is not None:
            values, partly, found = _call(concept, rule, inputs, gap)
            problems += found
            what = f"the result of function {rule.function!r}"
        if rule.values:
            values, found = _translate(concept, rule, values, what)
            problems += found

    source = values  # as the source or the function gave it, which is what a problem should show
    if concept.dtype in ("number", "integer"):
        values = _to_numbers(values, float(rule.factor) if rule.factor != 1 else None)
        big = _too_large(concept, values)
        if big.any():
            values = _without(values, big)
            problems += _problems(concept, "too_large", source[big], "is too large to store", rule.unit)

    filled = gap if rule.default is not None else pd.Series(False, index=rows)
    if filled.any():
        values = values.astype(object).mask(filled, rule.default)

    if concept.validate(values):
        kinds = pd.Series([concept.problem_kind(v) for v in values], index=rows, dtype=object)
        for kind, text in (
            ("unrecognised_value", "is not an allowed value"),
            ("wrong_type", f"is not a valid {concept.dtype}"),
            (
                "out_of_range",
                f"is outside the allowed range ({concept.range}{f' {concept.unit}' if concept.unit else ''})",
            ),
        ):
            problems += _problems(concept, kind, source[kinds == kind], text, rule.unit)
        values = _without(values, kinds.notna())

    flagged = pd.Series(False, index=rows)
    if rule.estimate_when:
        picks = picked_input(rule.function) if rule.function is not None else None
        picked = picks(*inputs, **dict(rule.args)) if picks else None
        for i, hits in enumerate(listed):
            flagged |= hits if picked is None else hits & (picked == i)

    notes = []
    checked = [source]
    if rule.function is not None and usable_part(rule.function):
        checked = inputs
        if concept.range:
            notes.append(f"{concept.key}: the allowed range applies to the result, not to each part")
    if concept.dtype == "number" and any(_has_decimal_text(s) for s in checked):
        notes.append(f"{concept.key}: number text with decimals is rounded to the nearest float")

    present = ~missing(values)
    estimated = present & ((filled & rule.default_is_estimate) | (~filled & (flagged | rule.is_estimate)))
    counts = ConceptReport(
        concept=concept.key,
        rule=rule.kind,
        source_fields=rule.inputs,
        source_unit=rule.unit,
        unit=concept.unit,
        unit_assumed=bool(rule.inputs) and rule.unit is None and is_convertible(concept.unit),
        rows=len(rows),
        present=int(present.sum()),
        filled_by_default=int(filled.sum()),
        estimated=int(estimated.sum()),
        removed_by_missing_tokens=removed,
        partly_missing=partly,
    )
    return _Column(_store(concept, values), estimated.to_numpy(dtype=bool), counts, problems, seen, tuple(notes))


def _find(concept: Concept, setting: str, value: Any, field: str, s: pd.Series) -> pd.Series:
    """The rows of one input that hold a value the profile lists. A number the source only holds as text is refused:
    it would never match, and nothing else would say so.
    """
    hits = _equal(s, value)
    text = None if hits.any() else text_holding(s, value)
    if text is not None:
        raise MappingError(
            f"{concept.key}: {setting} lists the number {value!r}, but {field!r} holds the text {text!r}; "
            "put it in quotes in the profile"
        )
    return hits


def _has_decimal_text(s: pd.Series) -> bool:
    return s.dtype == object and any(isinstance(v, str) and isinstance(read_number(v), float) for v in s)


def _equal(s: pd.Series, value: Any) -> pd.Series:
    """The rows holding exactly ``value``, by the rules of ``value_key``."""
    if is_plain_number(s):
        return s == value if not isinstance(value, str) else pd.Series(False, index=s.index)
    key = value_key(value)
    return pd.Series([value_key(v) == key for v in s], index=s.index, dtype=bool)


def _without(s: pd.Series, rows: pd.Series) -> pd.Series:
    """``s`` with ``rows`` made missing. Whole numbers become objects: as floats they could lose digits."""
    if not rows.any():
        return s
    if is_plain_number(s) and s.dtype.kind == "f":
        return s.mask(rows)
    return s.astype(object).mask(rows, None)


def _translate(concept: Concept, rule: FieldRule, source: pd.Series, what: str) -> tuple[pd.Series, list[Problem]]:
    table = {value_key(k): target for k, target in rule.values}
    out = pd.Series(
        [None if v is None else table.get(value_key(v)) for v in with_none(source)], index=source.index, dtype=object
    )
    unknown = out.isna() & ~missing(source)
    text = f"in {what} is not in the profile's values table"
    return out, _problems(concept, "unrecognised_value", source[unknown], text)


def _call(
    concept: Concept, rule: FieldRule, inputs: list[pd.Series], gap: pd.Series
) -> tuple[pd.Series, int, list[Problem]]:
    """The function's result, the number of partly missing rows, and the rows it could not interpret."""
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
    out = normalise(out)
    if (gap & ~missing(out)).any():
        raise MappingError(f"{where} gave a value where every input is missing; use default in the profile for that")
    lost = missing(out) & ~gap
    partly = 0
    rows: list[Any] = list(zip(*(with_none(s[lost]) for s in inputs), strict=True))
    usable = usable_part(rule.function)
    if usable is not None:
        bad = [r for r in rows if None not in r or not all(v is None or usable(v) for v in r)]
        partly, rows = len(rows) - len(bad), bad
    if len(inputs) == 1:
        rows = [r[0] for r in rows]
    text = f"in {', '.join(map(repr, rule.inputs))}: function {rule.function!r} gave no value"
    return out, partly, _problems(concept, "unrecognised_value", rows, text)


def _problems(concept: Concept, kind: str, values: Iterable[Any], text: str, unit: str | None = None) -> list[Problem]:
    """One per distinct value. ``text`` completes the sentence that starts with the value."""
    unit = f" {unit}" if unit else ""
    return [
        Problem(concept.key, kind, n, f"{concept.key}: {shown}{unit} {text} ({n} row{'s' if n > 1 else ''})", v)
        for v, shown, n in distinct(values)
    ]


def _to_numbers(s: pd.Series, factor: float | None) -> pd.Series:
    """Text that is exactly a plain number becomes one, and every number is converted by ``factor``."""
    if is_plain_number(s):
        if factor is None:
            return s
        before = s.to_numpy(dtype="float64")
        with np.errstate(over="ignore"):
            after = before * factor
        if not (np.isinf(after) & ~np.isinf(before)).any():
            return pd.Series(after, index=s.index)
    numbers = [read_number(v) for v in s]
    if factor is not None:
        numbers = [in_units(v, factor) for v in numbers]
    return pd.Series(numbers, index=s.index, dtype=object)


def _too_large(concept: Concept, s: pd.Series) -> pd.Series:
    if is_plain_number(s) and (concept.dtype == "number" or not (s.abs() >= 2.0**63).any()):
        return pd.Series(False, index=s.index)
    return pd.Series([too_large(v, concept.dtype) for v in s], index=s.index, dtype=bool)


def _store(concept: Concept, s: pd.Series) -> Any:
    """The validated column in the concept's storage type."""
    if concept.dtype == "number":
        if is_plain_number(s):
            return s.to_numpy(dtype="float64")
        return np.array([np.nan if v is None else float(v) for v in with_none(s)], dtype="float64")
    if concept.dtype == "integer":
        # Built from int64 and a mask: pd.array may pass through float and lose digits.
        whole = np.array([0 if v is None else int(v) for v in with_none(s)], dtype="int64")
        return pd.arrays.IntegerArray(whole, missing(s).to_numpy(dtype=bool))
    if concept.dtype == "category":
        return pd.Categorical(with_none(s), categories=list(concept.allowed_values))
    return pd.array(with_none(s), dtype="string")
