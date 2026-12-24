"""What single source values mean: which are missing, which are the same, and which are numbers."""

from __future__ import annotations

import math
import numbers
import re
from collections import Counter
from collections.abc import Hashable, Iterable
from decimal import Decimal, DecimalException
from typing import Any

import numpy as np
import pandas as pd

_NUMBER = re.compile(r"[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?")
_MAX_DIGITS = 400  # past every number that can be stored; also keeps "1e999999999" from filling memory


class _TooLarge:
    def __repr__(self) -> str:
        return "TOO_LARGE"


TOO_LARGE: Any = _TooLarge()


def is_plain_number(s: pd.Series) -> bool:
    return isinstance(s.dtype, np.dtype) and s.dtype.kind in "iuf"


def normalise(s: pd.Series) -> pd.Series:
    """The column as plain numpy numbers or as Python objects.

    Nullable and Arrow columns keep not-a-number apart from null; here both become missing.
    """
    if is_plain_number(s):
        return s
    if pd.api.types.is_float_dtype(s.dtype):
        # At its own precision, because that decides which whole numbers it can hold exactly.
        dtype = getattr(s.dtype, "numpy_dtype", np.dtype("float64"))
        return pd.Series(s.to_numpy(dtype=dtype, na_value=np.nan), index=s.index)
    return s.astype(object)


def missing(s: pd.Series) -> pd.Series:
    try:
        return s.isna()
    except Exception:  # one value that cannot even be compared, such as a signalling Decimal NaN
        return pd.Series([_is_missing(v) for v in s], index=s.index, dtype=bool)


def _is_missing(v: Any) -> bool:
    try:
        return pd.isna(v) is True
    except Exception:
        return False


def with_none(s: pd.Series) -> list[Any]:
    return [None if gap else v for v, gap in zip(s, missing(s), strict=True)]


def value_key(v: Any) -> Hashable:
    """Two values match when their keys are equal: numbers by amount, text exactly, and true is not 1. A value that
    cannot be looked up has the key None, which matches nothing.
    """
    try:
        hash(v)
    except Exception:
        return None
    return isinstance(v, (bool, np.bool_)), v


def distinct(values: Iterable[Any]) -> list[tuple[Any, str, int]]:
    """(value, how to show it, count), most frequent first. Compares type and printed form, so any value will do."""
    first: dict[tuple[type, str], tuple[Any, str]] = {}
    counts: Counter[tuple[type, str]] = Counter()
    for v in values:
        try:
            shown = repr(v)
        except Exception:
            shown = f"<{type(v).__name__} that cannot be printed>"
        k = (type(v), shown)
        first.setdefault(k, (v, shown if len(shown) <= 120 else f"{shown[:100]}... ({len(shown)} characters)"))
        counts[k] += 1
    return [(*first[k], n) for k, n in counts.most_common()]


def read_number(v: Any) -> Any:
    """Text that is exactly a plain number, as a number; whole numbers keep every digit. Anything else as it is."""
    if not isinstance(v, str) or not _NUMBER.fullmatch(v):
        return v
    try:
        exact = Decimal(v)
    except DecimalException:  # an exponent beyond what Decimal holds: left as text, so it is reported
        return v
    if not exact:
        return 0
    if exact.adjusted() > _MAX_DIGITS:
        return TOO_LARGE
    return int(exact) if exact == exact.to_integral_value() else float(v)


def text_holding(s: pd.Series, number: Any) -> str | None:
    """The first text in ``s`` that spells ``number``. A number listed in a profile never matches text, so this finds
    the profiles that forgot the quotes.
    """
    if isinstance(number, str) or is_plain_number(s):
        return None
    return next((v for v in s if isinstance(v, str) and value_key(read_number(v)) == value_key(number)), None)


def is_number(v: Any) -> bool:
    return isinstance(v, (numbers.Real, Decimal)) and not isinstance(v, bool)


def is_usable_number(v: Any) -> bool:
    """A finite number, or text that spells one, small enough for a float."""
    n = read_number(v)
    try:
        return is_number(n) and math.isfinite(float(n))
    except (OverflowError, ValueError):
        return False


def in_units(v: Any, factor: float) -> Any:
    """A number times ``factor``, or TOO_LARGE. Anything that is not a number as it is, for validation to report."""
    if not is_number(v):
        return v
    try:
        out = float(v) * factor
        return TOO_LARGE if math.isinf(out) and not math.isinf(v) else out
    except OverflowError:
        return TOO_LARGE
    except ValueError:  # a Decimal that is not a number
        return v


def too_large(v: Any, dtype: str) -> bool:
    """Whether ``v`` is a number the storage type of a "number" or "integer" concept has no room for."""
    if v is TOO_LARGE:
        return True
    if not is_number(v):
        return False
    try:
        size = abs(float(v))
    except OverflowError:
        return True
    except ValueError:
        return False
    return dtype == "integer" and math.isfinite(size) and not -(2**63) <= v < 2**63
