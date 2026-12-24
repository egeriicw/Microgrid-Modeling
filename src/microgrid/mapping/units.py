"""Unit conversion. Factors are held as exact fractions and rounded once, when applied."""

from __future__ import annotations

from fractions import Fraction

from microgrid.mapping.errors import MappingError

_KWH_PER_KBTU = Fraction("1055.05585262") / 3600  # International Table Btu in joules; 1 kWh is 3,600,000 J

# dimension -> unit -> size in that dimension's base unit
_UNITS: dict[str, dict[str, Fraction]] = {
    "area": {"ft2": Fraction("0.3048") ** 2, "m2": Fraction(1)},
    "energy": {
        "kWh": Fraction(1),
        "MWh": Fraction(1000),
        "kBtu": _KWH_PER_KBTU,
        "MMBtu": _KWH_PER_KBTU * 1000,
        "therm": _KWH_PER_KBTU * 100,
    },
}


def is_convertible(unit: str | None) -> bool:
    return any(unit in table for table in _UNITS.values())


def conversion_factor(source: str, target: str | None) -> Fraction:
    """What to multiply a value in ``source`` by to get ``target``. Unit names are case-sensitive."""
    if source == target:
        return Fraction(1)
    for table in _UNITS.values():
        if source in table and target in table:
            return table[source] / table[target]
    known = next((sorted(table) for table in _UNITS.values() if target in table), [target])
    raise MappingError(f"no conversion from unit {source!r} to {target!r}; known source units: {known}")
