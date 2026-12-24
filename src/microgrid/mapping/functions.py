"""Transform functions a mapping profile may name. A profile can use nothing that is not registered here.

A function takes one Series per input, in the order the profile lists them, plus the profile's ``args`` as keyword
arguments, and returns one Series with the same index. Inputs arrive as plain numbers or Python objects, with missing
values as missing. Where it cannot interpret an input it returns a missing value: the import step then stops or reports
that row, so it must never guess. It must not fill a row whose inputs are all missing (a profile does that with
``default``), and it must accept empty Series, because loading a profile calls it once with no rows to check the inputs
and arguments.
"""

from __future__ import annotations

import operator
import re
from collections.abc import Callable, Mapping
from functools import reduce
from typing import Any

import numpy as np
import pandas as pd

from microgrid.mapping.errors import MappingError
from microgrid.mapping.values import (
    TOO_LARGE,
    is_number,
    is_plain_number,
    is_usable_number,
    read_number,
    text_holding,
    value_key,
    with_none,
)

Transform = Callable[..., pd.Series]
_REGISTRY: dict[str, Transform] = {}
_USABLE_PART: dict[str, Callable[[Any], bool]] = {}
_PICKS: dict[str, Transform] = {}


def transform(
    name: str, *, usable_part: Callable[[Any], bool] | None = None, picks: Transform | None = None
) -> Callable[[Transform], Transform]:
    """Register a function under ``name``.

    ``usable_part`` is for a function that needs every input: it says whether one input value is good. A row without a
    result where some inputs are missing and the others are good is counted as partly missing. Any other row without a
    result is a value the function could not interpret.

    ``picks`` is for a function that passes on one of its inputs: called the same way, it gives the position of that
    input for each row, or -1.
    """

    def register(fn: Transform) -> Transform:
        if name in _REGISTRY:
            raise MappingError(f"transform function {name!r} is already registered")
        _REGISTRY[name] = fn
        if usable_part:
            _USABLE_PART[name] = usable_part
        if picks:
            _PICKS[name] = picks
        return fn

    return register


def get_transform(name: str) -> Transform:
    if name not in _REGISTRY:
        raise MappingError(f"transform function {name!r} is not registered; known: {sorted(_REGISTRY)}")
    return _REGISTRY[name]


def usable_part(name: str) -> Callable[[Any], bool] | None:
    return _USABLE_PART.get(name)


def picked_input(name: str) -> Transform | None:
    return _PICKS.get(name)


def _each(series: pd.Series, fn: Callable[[Any], Any]) -> pd.Series:
    out = [None if v is None else fn(v) for v in with_none(series)]
    return pd.Series(out, index=series.index, dtype=object)


@transform("code_from_template")
def code_from_template(source: pd.Series, *, template: str) -> pd.Series:
    """Pick digits out of a fixed-format code. In ``template``, ``#`` is a digit to keep, ``?`` a digit to drop, and
    any other character must appear as written. ``X##-###`` turns ``X01-002`` into ``01002``. Text that does not fit
    the whole template gives no value.
    """
    if not isinstance(template, str) or "#" not in template:
        raise MappingError(f"template must be text with at least one #, got {template!r}")
    pattern = re.compile("".join({"#": "([0-9])", "?": "[0-9]"}.get(c, re.escape(c)) for c in template))

    def pick(v: Any) -> str | None:
        m = pattern.fullmatch(v) if isinstance(v, str) else None
        return "".join(m.groups()) if m else None

    return _each(source, pick)


@transform("swap_parts")
def swap_parts(source: pd.Series, *, separator: str) -> pd.Series:
    """Text in two parts, with the parts changed over: with ``separator: ", "``, ``OH, Cleveland`` becomes
    ``Cleveland, OH``. Text without exactly two parts, or with a part that is empty or has spaces around it, gives no
    value.
    """
    if not isinstance(separator, str) or not separator:
        raise MappingError(f"separator must be non-empty text, got {separator!r}")

    def swap(v: Any) -> str | None:
        parts = v.split(separator) if isinstance(v, str) else []
        clean = len(parts) == 2 and all(p and p == p.strip() for p in parts)
        return separator.join(reversed(parts)) if clean else None

    return _each(source, swap)


def _pick(inputs: tuple[pd.Series, ...], skip: list[list[Any]]) -> pd.Series:
    skips = [{value_key(v) for v in s} for s in skip]

    def pick(row: tuple[Any, ...]) -> int:
        says = (i for i, v in enumerate(row) if v is not None and value_key(v) not in skips[i])
        return next(says, -1)

    rows = zip(*(with_none(s) for s in inputs), strict=True)
    return pd.Series([pick(r) for r in rows], index=inputs[0].index, dtype="int64")


@transform("first_non_missing", picks=lambda *inputs: _pick(inputs, [[] for _ in inputs]))
def first_non_missing(first: pd.Series, *others: pd.Series) -> pd.Series:
    """For each row, the first input that has a value, in the order the profile lists them."""
    out = first.astype(object)
    for other in others:
        out = out.where(out.notna(), other.astype(object))
    return out


@transform("band_to_integer")
def band_to_integer(source: pd.Series, *, bands: Mapping[str, int]) -> pd.Series:
    """Whole numbers as they are, and each named band as the number the profile gives it, for example
    ``bands: {over_25: 26}``. Anything else gives no value.
    """
    if not isinstance(bands, Mapping):
        raise MappingError(f"bands must be a mapping of band to whole number, got {bands!r}")
    for band, number in bands.items():
        if isinstance(number, bool) or not isinstance(number, int):
            raise MappingError(f"bands: {band!r} must be a whole number, got {number!r}")

    def read(v: Any) -> int | None:
        if isinstance(v, str):
            return bands[v] if v in bands else int(v) if re.fullmatch("[+-]?[0-9]{1,18}", v) else None
        if pd.api.types.is_integer(v) or (pd.api.types.is_float(v) and float(v).is_integer()):
            return int(v)
        return None

    return _each(source, read)


@transform("sum_fields", usable_part=is_usable_number)
def sum_fields(first: pd.Series, *others: pd.Series, missing_as_zero: bool = False) -> pd.Series:
    """The inputs added up. A row with any part missing has no sum, unless ``missing_as_zero`` is true: then missing
    parts count as 0 where at least one part has a value. A part that is not a finite number gives no value.
    """
    if not isinstance(missing_as_zero, bool):
        raise MappingError(f"missing_as_zero must be true or false, got {missing_as_zero!r}")
    parts = [first, *others]
    if all(is_plain_number(p) and p.dtype.kind == "f" for p in parts):
        parts = [p.astype("float64") for p in parts]
        total = reduce(operator.add, (p.fillna(0) for p in parts) if missing_as_zero else parts)
        return total.mask(pd.concat([p.isna() for p in parts], axis=1).all(axis=1))

    def add(row: tuple[Any, ...]) -> Any:
        numbers = [read_number(v) for v in row if v is not None]
        if not numbers or (len(numbers) < len(row) and not missing_as_zero):
            return None
        if any(n is TOO_LARGE or not is_number(n) for n in numbers):
            return None
        try:
            return sum(int(n) if pd.api.types.is_integer(n) else float(n) for n in numbers)
        except (OverflowError, ValueError):
            return None

    rows = zip(*(with_none(p) for p in parts), strict=True)
    return pd.Series([add(r) for r in rows], index=first.index, dtype=object)


@transform("whole_number_to_text")
def whole_number_to_text(source: pd.Series) -> pd.Series:
    """A whole number written out in full: ``7`` and ``7.0`` become ``"7"``. Text that is only digits stays as it is,
    leading zeros included. A float too large to hold every whole number exactly gives no value, because its last digits
    may already be wrong: from 2**53 in double precision, from 2**24 in single precision.
    """
    kind = source.dtype.type if is_plain_number(source) and source.dtype.kind == "f" else None

    def exact_below(v: Any) -> int:
        return 2 ** (int(np.finfo(kind or type(v)).nmant) + 1)

    def write(v: Any) -> str | None:
        if isinstance(v, str) and re.fullmatch("[0-9]+", v):
            return v
        n = read_number(v)
        if n is TOO_LARGE or not is_number(n):
            return None
        if isinstance(n, (float, np.floating)) and not abs(float(n)) < exact_below(n):
            return None
        try:
            return str(int(n)) if n == int(n) else None
        except (ArithmeticError, ValueError):
            return None

    return _each(source, write)


@transform("first_informative", picks=lambda *inputs, skip: _pick(inputs, skip))
def first_informative(*inputs: pd.Series, skip: list[list[Any]]) -> pd.Series:
    """For each row, the first input that says something: not missing and not in that input's skip list. ``skip`` holds
    one list per input, in the same order; use ``[]`` for an input whose every value counts.
    """
    if not isinstance(skip, list) or not all(isinstance(s, list) for s in skip) or len(skip) != len(inputs):
        raise MappingError(f"skip must be a list of {len(inputs)} lists, one per input, got {skip!r}")
    for s, values in zip(inputs, skip, strict=True):
        present = {value_key(v) for v in s}
        for number in values:
            text = None if value_key(number) in present else text_holding(s, number)
            if text is not None:
                raise MappingError(
                    f"skip lists the number {number!r}, but the source holds the text {text!r}: use quotes"
                )
    picked = _pick(inputs, skip)
    rows = zip(*(with_none(s) for s in inputs), strict=True)
    out = [row[i] if i >= 0 else None for i, row in zip(picked, rows, strict=True)]
    return pd.Series(out, index=inputs[0].index, dtype=object)
