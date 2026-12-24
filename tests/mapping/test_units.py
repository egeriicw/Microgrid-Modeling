from __future__ import annotations

from fractions import Fraction

import pytest

from microgrid.mapping import MappingError
from microgrid.mapping.units import conversion_factor


@pytest.mark.parametrize(
    ("source", "target", "factor"),
    [
        ("ft2", "ft2", 1.0),
        ("m2", "ft2", 1 / 0.09290304),  # 1 ft = 0.3048 m by definition
        ("ft2", "m2", 0.09290304),
        ("MWh", "kWh", 1000.0),
        ("kWh", "MWh", 0.001),
        ("kBtu", "kWh", 1055.05585262 / 3600),  # International Table Btu; 1 kWh = 3,600,000 J
        ("MMBtu", "kWh", 1055.05585262 / 3.6),
        ("therm", "kWh", 105.505585262 / 3.6),  # 100,000 Btu
        ("therm", "kBtu", 100.0),
        ("MMBtu", "therm", 10.0),
    ],
)
def test_factors(source, target, factor):
    assert float(conversion_factor(source, target)) == pytest.approx(factor, rel=1e-15)


def test_factors_are_held_exactly():
    assert conversion_factor("therm", "kBtu") == 100
    assert conversion_factor("m2", "ft2") * conversion_factor("ft2", "m2") == Fraction(1)


@pytest.mark.parametrize("pair", [("acre", "ft2"), ("kWh", "ft2"), ("kwh", "kWh"), ("ft2", None)])
def test_no_known_conversion(pair):
    with pytest.raises(MappingError, match="no conversion"):
        conversion_factor(*pair)


def test_a_unit_outside_the_table_converts_only_to_itself():
    assert conversion_factor("stories", "stories") == 1
