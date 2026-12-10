"""CSV export of a run's load profiles (FR-WEB-4): a `# key: value` metadata header, one header row, one row per step.

Every number is copied from the stored results document, never recomputed, and written with ``repr`` (Python's
shortest text that reads back as exactly the same float), so the file round-trips at full precision. A JSON
``null``, NaN or infinity is written as an empty cell, and a ``blank_cells`` header line counts them. Time stamps are
``time.<resolution>.start + i * step_minutes``, as the results schema defines them.

Safety: text that can come from a user or the document (scenario and building-type names, dataset labels, versions)
is cleaned before it is written: control characters and line/paragraph separators become spaces, Unicode format
characters (bidirectional overrides, zero-width characters) are removed, lone surrogates become U+FFFD, and double
quotes become single quotes, so it can never end a comment line, open a quoted cell or display reordered. Metadata
keys taken from the document keep only letters, digits and ``_ . -``. Then any formula character (``= + - @``) at
the start of a cell, or after a comma, semicolon or tab (where a spreadsheet would start a new cell in either the
comma or the semicolon locale), gets a leading apostrophe, which spreadsheets show as text. Data rows hold only
numbers and time stamps and are not altered.

Everything is checked and the header is rendered before the first byte is sent, so nothing can fail mid-stream: a
document that does not have the documented shape is refused (the caller answers with the same safe 404 as the JSON
results endpoint).
"""

from __future__ import annotations

import csv
import io
import math
import re
import sys
import unicodedata
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

#: FR-WEB-8 accuracy caveat. The same wording as web/src/features/results/caveat.tsx (the web should later read it
#: from the API so there is one copy).
ACCURACY_CAVEAT = (
    "Methodology demonstration with benchmark checks — not validated for engineering or investment decisions."
)
AMY2018_LABEL = "2018 actual weather year (AMY2018)"
NOT_RECORDED = "not recorded"

Resolution = Literal["hourly", "15min"]
GROUPS = ("total", "residential", "commercial")
STATS = ("mean", "p10", "p50", "p90")
ROWS_PER_CHUNK = 500
NEWLINE = "\r\n"  # RFC 4180

_FORMULA = re.compile(r"(^|[,;\t])(\s*)([=+\-@])")
_KEY_UNSAFE = re.compile(r"[^A-Za-z0-9_.\-]")
_UNIT_UNSAFE = re.compile(r"[^A-Za-z0-9]")
_SPACE_CATEGORIES = frozenset({"Cc", "Zl", "Zp"})


class ResultsShapeError(ValueError):
    """The results document does not have the documented shape (logged; the client sees a generic 404)."""


class ResolutionUnavailable(LookupError):
    """The document is valid but has nothing to export at this resolution; the message is safe to show."""


def _clean_char(ch: str) -> str:
    cat = unicodedata.category(ch)
    if cat in _SPACE_CATEGORIES:
        return " "
    if cat == "Cf":
        return ""
    if cat == "Cs":
        return "�"
    return "'" if ch == '"' else ch


def clean_text(value: object) -> str:
    """One line of plain, displayable text (see the module docstring)."""
    return "".join(_clean_char(ch) for ch in str(value))


def clean_key(value: object) -> str:
    """A metadata key: cleaned text with everything but letters, digits and ``_ . -`` turned into ``_``."""
    return _KEY_UNSAFE.sub("_", clean_text(value))


def neutralise(text: str) -> str:
    """Prefix an apostrophe to a formula character at the start of the text or right after a , ; or tab."""
    return _FORMULA.sub(r"\1\2'\3", text)


def _txt(value: Any) -> str:
    return NOT_RECORDED if value is None else str(value)


def _obj(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _num(value: Any) -> str:
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return ""
    return repr(value)


@dataclass
class _Blanks:
    null: int = 0
    non_finite: int = 0


@dataclass
class CsvPlan:
    head: str  # metadata lines and the header row, fully rendered
    series: list[list[Any]]
    start: datetime
    step: timedelta
    count: int


def _values(values: Any, what: str, count: int, blanks: _Blanks) -> list[Any]:
    if not isinstance(values, list) or len(values) != count:
        raise ResultsShapeError(f"{what} is not a list of {count} values")
    for v in values:
        if v is None:
            blanks.null += 1
        elif isinstance(v, bool) or not isinstance(v, int | float):
            raise ResultsShapeError(f"{what} holds a value that is not a number")
        elif isinstance(v, int) and abs(v) > sys.float_info.max:  # also keeps repr within Python's digit limit
            raise ResultsShapeError(f"{what} holds an integer beyond the float range")
        elif isinstance(v, float) and not math.isfinite(v):
            blanks.non_finite += 1
    return values


def _series(block: Any, what: str, count: int, blanks: _Blanks) -> list[list[Any]]:
    if not isinstance(block, dict):
        raise ResultsShapeError(f"{what} is not an object")
    return [_values(block.get(f"{stat}_kw"), f"{what}.{stat}_kw", count, blanks) for stat in STATS]


def _axis(time: Any, resolution: str) -> tuple[datetime, timedelta, int]:
    """The time axis, with its LAST stamp computed here so no stamp can overflow while streaming."""
    axis = time.get(resolution) if isinstance(time, dict) else None
    if axis is None:
        raise ResolutionUnavailable(
            "this run has no 15-minute results to download"
            if resolution == "15min"
            else "this run has no hourly results to download"
        )
    if not isinstance(axis, dict):
        raise ResultsShapeError("time axis is not an object")
    start, step_min, count = axis.get("start"), axis.get("step_minutes"), axis.get("count")
    if not isinstance(start, str) or type(step_min) is not int or type(count) is not int or step_min <= 0:
        raise ResultsShapeError("time axis is malformed")
    if count < 0:
        raise ResultsShapeError("time axis count is negative")
    try:
        parsed = datetime.fromisoformat(start)
        step = timedelta(minutes=step_min)
        parsed + step * max(count - 1, 0)  # every stamp lies between start and this one
    except (ValueError, OverflowError):
        raise ResultsShapeError("time axis start or step is out of range") from None
    return parsed, step, count


def weather_year(datasets: Any) -> str:
    """From the dataset ids ("product:release:weather:scenario:state"), only when every id agrees."""
    years = set()
    if isinstance(datasets, dict):
        for entry in datasets.values():
            ds_id = entry.get("dataset_id") if isinstance(entry, dict) else None
            if isinstance(ds_id, str):
                parts = ds_id.split(":" if ":" in ds_id else "/")
                if len(parts) == 5 and parts[2]:
                    years.add(parts[2].upper())
    if not years:
        return "not recorded in the results document (no dataset ids)"
    if len(years) > 1:
        return "the dataset ids disagree: " + "; ".join(sorted(years))
    year = years.pop()
    return AMY2018_LABEL if year == "AMY2018" else f"{year} (from the dataset ids)"


def _composition(snapshot: dict[str, Any]) -> tuple[str, str]:
    comp = _obj(snapshot.get("composition"))
    cats = comp.get("categories")
    parts = []
    for name, b in cats.items() if isinstance(cats, dict) else ():
        b = _obj(b)
        source = f" ({b['source']})" if b.get("source") is not None else ""
        if b.get("fixed_count") is not None:
            parts.append(f"{name}{source}: fixed count {b['fixed_count']}")
        else:
            parts.append(f"{name}{source}: fraction {_txt(b.get('min_fraction'))} to {_txt(b.get('max_fraction'))}")
    return _txt(comp.get("total_buildings")), ("; ".join(parts) or NOT_RECORDED)


def _type_prefixes(names: list[Any]) -> tuple[list[str], list[str]]:
    """A unique column prefix per building type, in document order. A cleaned name that is a load group name or
    already taken gets ``type_`` in front, then ``_2``, ``_3`` ... until free. Returns the prefixes and a note per
    renamed type."""
    taken: set[str] = set(GROUPS)
    prefixes: list[str] = []
    renamed: list[str] = []
    for name in names:
        cleaned = neutralise(clean_text(name))
        prefix = cleaned
        if prefix in taken:
            prefix = f"type_{cleaned}"
            n = 2
            while prefix in taken:
                prefix = f"type_{cleaned}_{n}"
                n += 1
            renamed.append(f"'{prefix}' = building type '{cleaned}'")
        taken.add(prefix)
        prefixes.append(prefix)
    return prefixes, renamed


def build_plan(
    doc: dict[str, Any],
    *,
    run_id: str,
    resolution: Resolution,
    composition_snapshot: dict[str, Any],
    data_files: dict[str, Any],
    api_version: str,
    generated_at: datetime,
) -> CsvPlan:
    """Check the document and render the header. Raises ResultsShapeError / ResolutionUnavailable."""
    res = doc.get("results")
    if not isinstance(res, dict):
        raise ResultsShapeError("results block missing")
    if res.get("n_runs") == 0:
        raise ResolutionUnavailable("this run has no feasible runs, so there is no profile to download")
    start, step, count = _axis(res.get("time"), resolution)
    env = res.get("envelopes")
    env = env.get(resolution) if isinstance(env, dict) else None
    if not isinstance(env, dict):
        raise ResultsShapeError(f"envelopes.{resolution} missing")
    blanks = _Blanks()
    columns: list[str] = []
    series: list[list[Any]] = []
    for group in GROUPS:
        columns += [f"{group}_{s}_kw" for s in STATS]
        series += _series(env.get(group), f"envelopes.{resolution}.{group}", count, blanks)

    by_type = res.get("by_building_type")
    if by_type is None:
        by_type = {}
    if not isinstance(by_type, dict):
        raise ResultsShapeError("by_building_type is not an object")
    renamed: list[str] = []
    if resolution == "hourly":
        prefixes, renamed = _type_prefixes(list(by_type))
        for prefix, entry in zip(prefixes, by_type.values(), strict=True):
            if not isinstance(entry, dict):
                raise ResultsShapeError("by_building_type entry is not an object")
            columns += [f"{prefix}_{s}_kw" for s in STATS]
            series += _series(entry.get("hourly"), "by_building_type.hourly", count, blanks)
        per_type = "included at hourly resolution" if by_type else "none in the results document"
    else:
        per_type = (
            "not included: the results document has per-building-type series at hourly resolution only"
            if by_type
            else "none in the results document"
        )

    units = _obj(res.get("units"))
    temp = res.get("temperature")
    if isinstance(temp, dict) and temp.get("available") is True:
        temp_units = clean_text(temp.get("units") or units.get("temperature") or "unknown units")
        # Letters and digits only: the name can never end in "_kw" and so never equals a load column.
        unit_part = _UNIT_UNSAFE.sub("", temp_units).lower()
        columns.append(f"temperature_{unit_part}" if unit_part else "temperature")
        series.append(_values(temp.get(resolution), f"temperature.{resolution}", count, blanks))
        temp_note = f"included ({temp_units})"
    elif isinstance(temp, dict):
        temp_note = f"not available: {temp.get('reason') or 'no reason given'}"
    else:
        temp_note = "not in the results document"
    if len(set(columns)) != len(columns):  # cannot happen by construction; never emit an ambiguous header
        raise ResultsShapeError("column names are not unique")

    seeds = doc.get("seeds")
    seeds_text = (
        "; ".join(f"{k}={_txt(v)}" for k, v in seeds.items()) if isinstance(seeds, dict) and seeds else NOT_RECORDED
    )
    total, composition = _composition(composition_snapshot)
    conv = _obj(doc.get("convergence"))
    converged = doc.get("converged")
    scenario = composition_snapshot.get("scenario")
    meta: list[tuple[str, str]] = [
        ("run_id", run_id),
        ("scenario_name", _txt(scenario.get("name")) if isinstance(scenario, dict) else NOT_RECORDED),
        ("resolution", f"{resolution} ({int(step.total_seconds() // 60)}-minute steps)"),
        ("engine_version", _txt(doc.get("engine_version"))),
        ("results_schema_version", _txt(res.get("schema_version", doc.get("schema_version")))),
        ("api_version", api_version),
        ("seeds", seeds_text),
        ("total_buildings", total),
        ("composition", composition),
        ("runs_attempted", _txt(doc.get("n_attempted"))),
        ("runs_rejected", _txt(doc.get("n_rejected"))),
        ("runs_accepted", _txt(res.get("n_runs"))),
        (
            "converged",
            (NOT_RECORDED if converged is None else str(converged).lower())
            + (f" (rule: {conv['rule']})" if conv.get("rule") else ""),
        ),
    ]
    datasets = doc.get("datasets")
    for product, entry in sorted(datasets.items(), key=lambda kv: str(kv[0])) if isinstance(datasets, dict) else ():
        if isinstance(entry, dict):
            label = f"{_txt(entry.get('dataset_id'))} (load basis: {_txt(entry.get('load_basis'))})"
            meta.append((f"dataset_{clean_key(product)}", label))
    meta += [
        ("data_file_resstock_characteristics", _txt(data_files.get("resstock_characteristics_file"))),
        ("data_file_comstock_characteristics", _txt(data_files.get("comstock_characteristics_file"))),
        ("weather_year", weather_year(datasets)),
        (
            "units",
            f"power in {_txt(units.get('power', 'kW'))}; each value is the average power over its interval "
            "(interval-average); temperature in deg C when present",
        ),
        ("time_stamp_convention", "as in source data (start + i x step; start or end of interval not stated)"),
        ("time_zone", "not stated (time stamps carry no offset)"),
        ("per_building_type", per_type),
    ]
    if renamed:
        meta.append(("renamed_columns", "; ".join(renamed)))
    meta += [
        ("temperature", temp_note),
        ("columns", "<group>_<mean|p10|p50|p90>_kw: ensemble mean and 10th/50th/90th percentiles across runs"),
        ("numbers", "copied from the results document; written at full precision"),
    ]
    if blanks.null or blanks.non_finite:
        meta.append(
            (
                "blank_cells",
                f"{blanks.null} null and {blanks.non_finite} non-finite (NaN or infinity) values in the document "
                "are written as empty cells",
            )
        )
    meta += [
        ("generated_at", generated_at.isoformat(timespec="seconds")),
        ("caveat", ACCURACY_CAVEAT),
    ]
    head = "".join(neutralise(f"# {clean_key(k)}: {clean_text(v)}") + NEWLINE for k, v in meta)
    buf = io.StringIO()
    csv.writer(buf, lineterminator=NEWLINE).writerow(["timestamp", *columns])
    return CsvPlan(head=head + buf.getvalue(), series=series, start=start, step=step, count=count)


def iter_csv(plan: CsvPlan, rows_per_chunk: int = ROWS_PER_CHUNK) -> Iterator[str]:
    """The file as text chunks: the pre-rendered header, then rows in groups of ``rows_per_chunk``. Nothing here can
    raise on a plan from ``build_plan``: lengths, number types and sizes, and the last time stamp were checked."""
    yield plan.head
    chunk: list[str] = []
    for i in range(plan.count):
        ts = (plan.start + plan.step * i).isoformat()
        chunk.append(",".join([ts, *(_num(s[i]) for s in plan.series)]) + NEWLINE)
        if len(chunk) >= rows_per_chunk:
            yield "".join(chunk)
            chunk = []
    if chunk:
        yield "".join(chunk)
