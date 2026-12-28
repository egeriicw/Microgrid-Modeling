"""Which electric end-use columns the end-use factors scale, and in which group (methodology section 4).

Only ``out.electricity.<end_use>.energy_consumption..kwh`` columns count as end uses: never fuels, totals, net, pv,
purchased, intensities, savings or monthly columns. ``END_USE_COLUMN_GROUPS`` states, for every end-use name we know,
the factor group it belongs to, or None when it is deliberately left unscaled. A name that is not in the table is
left unscaled too, and named in the results (``results.end_use_factors.unrecognised_end_uses``): the engine does not
guess a group from part of a name. No imports from the rest of the package (``config`` uses this module).
"""

from __future__ import annotations

import re

#: Factor groups, in the fixed order their random draws are made (``perturbation.draw_end_use_factors``). Part of the
#: stream definition: reordering or inserting a group changes every result with factors on; append only.
END_USE_GROUPS = ("lighting", "plug_loads", "hvac", "hot_water")

END_USE_COLUMN_GROUPS: dict[str, str | None] = {
    # The 27 end uses of the real ResStock 2025 Release 1 files (read from five DC files).
    "lighting_exterior": "lighting",
    "lighting_garage": "lighting",
    "lighting_interior": "lighting",
    "plug_loads": "plug_loads",
    "cooling": "hvac",
    "cooling_fans_pumps": "hvac",
    "heating": "hvac",
    "heating_fans_pumps": "hvac",
    "heating_hp_bkup": "hvac",
    "heating_hp_bkup_fa": "hvac",
    "hot_water": "hot_water",
    "hot_water_solar_th": "hot_water",
    "ceiling_fan": None,
    "clothes_dryer": None,
    "clothes_washer": None,
    "dishwasher": None,
    "ev_charging": None,
    "freezer": None,
    "mech_vent": None,
    "permanent_spa_heat": None,
    "permanent_spa_pump": None,
    "pool_heater": None,
    "pool_pump": None,
    "range_oven": None,
    "refrigerator": None,
    "television": None,
    "well_pump": None,
    # Not in those files: the synthetic fixtures' single lighting column, and the older water heater name the
    # engine's first column map listed.
    "lighting": "lighting",
    "water_heater": "hot_water",
}

_ELECTRIC_USE = re.compile(r"out\.electricity\.([a-z0-9_]+)\.energy_consumption\.\.kwh")
_NOT_END_USES = frozenset({"total", "net", "pv", "purchased"})


def end_use_of(column: str) -> str | None:
    """The end-use name of an electric end-use column, or None for any other column."""
    m = _ELECTRIC_USE.fullmatch(column)
    return m.group(1) if m and m.group(1) not in _NOT_END_USES else None
