"""The census's two-digit state codes. A county or tract code starts with its state's."""

from __future__ import annotations

from microgrid.reference.errors import ReferenceDataError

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
