"""Which electric end-use columns the end-use factors scale, and in which group (methodology section 4).

Homes (ResStock) and commercial buildings (ComStock) each have their own table and their own column spelling, because
the two products name their columns differently and one name may mean different things in them:

* ResStock: ``out.electricity.<end_use>.energy_consumption..kwh`` and ``END_USE_COLUMN_GROUPS``
* ComStock: ``out.electricity.<end_use>.energy_consumption`` (no unit in the name) and
  ``COMMERCIAL_END_USE_COLUMN_GROUPS``

Only those columns count as end uses: never fuels, district energy, totals, net, pv, purchased, intensities, savings or
monthly columns. A table states, for every end-use name we know, the factor group it belongs to, or None when it is
deliberately left unscaled. A name that is not in the table of its product is left unscaled too, and named in the
results (``results.end_use_factors.unrecognised_end_uses``): the engine does not guess a group from part of a name.
No imports from the rest of the package (``config`` uses this module).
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

#: The 11 electric end uses of the real ComStock 2025 Release 3 files (DC; read 2026-12-30). ``hvac`` is NREL's own HVAC
#: group (release data dictionary, ``calc.enduse_group.electricity.hvac``). To move an end use, change its line here.
COMMERCIAL_END_USE_COLUMN_GROUPS: dict[str, str | None] = {
    "exterior_lighting": "lighting",
    "interior_lighting": "lighting",
    "interior_equipment": "plug_loads",  # debatable: also kitchen, laundry, medical, IT and other process equipment
    "cooling": "hvac",
    "fans": "hvac",  # debatable: ventilation fans run whether or not there is heating or cooling
    "heat_recovery": "hvac",
    "heat_rejection": "hvac",
    "heating": "hvac",
    "humidification": "hvac",  # in NREL's HVAC group, but the files read have no such column
    "pumps": "hvac",  # debatable: NREL also counts service hot water pumps, which this column may include
    "water_systems": "hot_water",
    "refrigeration": None,  # debatable: large in grocery stores, but it fits none of the four groups
}

COLUMN_GROUPS_BY_SOURCE: dict[str, dict[str, str | None]] = {
    "resstock": END_USE_COLUMN_GROUPS,
    "comstock": COMMERCIAL_END_USE_COLUMN_GROUPS,
}

#: How each product spells an electric end-use column (kWh per interval in both), for messages.
COLUMN_SPELLING = {
    "resstock": "out.electricity.<end_use>.energy_consumption..kwh",
    "comstock": "out.electricity.<end_use>.energy_consumption",
}
_ELECTRIC_USE = {
    source: re.compile(re.escape(spelling).replace("<end_use>", "([a-z0-9_]+)"))
    for source, spelling in COLUMN_SPELLING.items()
}
_ANY_SPELLING = re.compile(r"out\.electricity\.([a-z0-9_]+)\.energy_consumption(\.\..+)?")
_NOT_END_USES = frozenset({"total", "net", "pv", "purchased"})


def end_use_of(column: str, source: str = "resstock") -> str | None:
    """The end-use name of an electric end-use column in a file of ``source``, or None for any other column."""
    m = _ELECTRIC_USE[source].fullmatch(column)
    return m.group(1) if m and m.group(1) not in _NOT_END_USES else None


def is_misspelt_end_use(column: str, source: str) -> bool:
    """True for an electric end-use column with a unit suffix ``source`` does not use (or without the one it does)."""
    m = _ANY_SPELLING.fullmatch(column)
    return m is not None and m.group(1) not in _NOT_END_USES and end_use_of(column, source) is None
