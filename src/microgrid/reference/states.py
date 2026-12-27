"""The census's two-digit state codes, with which a county or tract code starts, and the states' names."""

from __future__ import annotations

from functools import cache
from pathlib import Path

from microgrid.reference.errors import ReferenceDataError
from microgrid.reference.strict import mapping, read_entries, text

NAMES = Path(__file__).with_name("state_names.yaml")
NAMES_VERSION = 1

STATE_FIPS = {
    **{"AL": "01", "AK": "02", "AZ": "04", "AR": "05", "CA": "06", "CO": "08", "CT": "09", "DE": "10", "DC": "11"},
    **{"FL": "12", "GA": "13", "HI": "15", "ID": "16", "IL": "17", "IN": "18", "IA": "19", "KS": "20", "KY": "21"},
    **{"LA": "22", "ME": "23", "MD": "24", "MA": "25", "MI": "26", "MN": "27", "MS": "28", "MO": "29", "MT": "30"},
    **{"NE": "31", "NV": "32", "NH": "33", "NJ": "34", "NM": "35", "NY": "36", "NC": "37", "ND": "38", "OH": "39"},
    **{"OK": "40", "OR": "41", "PA": "42", "RI": "44", "SC": "45", "SD": "46", "TN": "47", "TX": "48", "UT": "49"},
    **{"VT": "50", "VA": "51", "WA": "53", "WV": "54", "WI": "55", "WY": "56", "PR": "72"},
}
_STATE_OF = {fips: state for state, fips in STATE_FIPS.items()}


def state_of(code: str) -> str:
    """The two-letter state a census code starts with."""
    if code[:2] not in _STATE_OF:
        raise ReferenceDataError(f"{code!r} is not a place code: no state has the number {code[:2]!r}")
    return _STATE_OF[code[:2]]


def state_name(state: str) -> str:
    """``MD`` -> Maryland."""
    if state not in STATE_FIPS:
        raise ReferenceDataError(f"a state is given by its two-letter abbreviation, not {state!r}")
    return _names()[state]


@cache
def _names() -> dict[str, str]:
    out: dict[str, str] = {}
    for i, raw in enumerate(read_entries(NAMES, NAMES_VERSION, "states")):
        where = f"{NAMES.name}: states[{i}]"
        entry = mapping(raw, where, ("code", "name"))
        if entry["code"] not in STATE_FIPS or entry["code"] in out:
            raise ReferenceDataError(f"{where}: {entry['code']!r} is not a state's code, or is there twice")
        out[entry["code"]] = text(entry["name"], f"{where}: name")
    if len(out) != len(STATE_FIPS):
        raise ReferenceDataError(f"{NAMES.name}: no name for {sorted(set(STATE_FIPS) - set(out))}")
    return out
