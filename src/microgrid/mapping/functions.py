"""Transform functions a mapping profile may name. A profile can use nothing that is not registered here.

A function takes one Series per input, in the order the profile lists them, plus the profile's ``args`` as keyword
arguments, and returns one Series with the same index. Missing inputs arrive as missing. Where it cannot interpret an
input it returns a missing value: the import step then stops or reports that row, so it must never guess. It must not
fill a row whose inputs are all missing (a profile does that with ``default``), and it must accept empty Series,
because loading a profile calls it once with no rows to check the inputs and arguments.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from typing import Any

import pandas as pd

from microgrid.mapping.errors import MappingError

Transform = Callable[..., pd.Series]
_REGISTRY: dict[str, Transform] = {}


def transform(name: str) -> Callable[[Transform], Transform]:
    """Register a function under ``name``."""

    def register(fn: Transform) -> Transform:
        if name in _REGISTRY:
            raise MappingError(f"transform function {name!r} is already registered")
        _REGISTRY[name] = fn
        return fn

    return register


def get_transform(name: str) -> Transform:
    if name not in _REGISTRY:
        raise MappingError(f"transform function {name!r} is not registered; known: {sorted(_REGISTRY)}")
    return _REGISTRY[name]


def _each(series: pd.Series, fn: Callable[[Any], Any]) -> pd.Series:
    out = [None if missing else fn(v) for v, missing in zip(series.astype(object), series.isna(), strict=True)]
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


@transform("first_non_missing")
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
