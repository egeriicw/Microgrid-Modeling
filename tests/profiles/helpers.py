"""Small stand-ins for NREL's 15-minute files: the real column names, made-up numbers, no network."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

STEPS = 35040
# end uses per fuel, as in the real files
RES_USES = {
    "electricity": """ceiling_fan clothes_dryer clothes_washer cooling cooling_fans_pumps dishwasher ev_charging freezer
        heating heating_fans_pumps heating_hp_bkup heating_hp_bkup_fa hot_water hot_water_solar_th lighting_exterior
        lighting_garage lighting_interior mech_vent permanent_spa_heat permanent_spa_pump plug_loads pool_heater
        pool_pump range_oven refrigerator television well_pump""".split(),
    "fuel_oil": "heating hot_water".split(),
    "natural_gas": """clothes_dryer fireplace grill heating heating_hp_bkup hot_water lighting permanent_spa_heat
        pool_heater range_oven""".split(),
    "propane": "clothes_dryer heating hot_water range_oven".split(),
}
COM_USES = {
    "district_cooling": ["cooling"],
    "district_heating": ["heating", "water_systems"],
    "electricity": """cooling exterior_lighting fans heat_recovery heat_rejection heating interior_equipment
        interior_lighting pumps refrigeration water_systems""".split(),
    "fuel_oil": ["heating", "water_systems"],
    "natural_gas": ["heating", "interior_equipment", "water_systems"],
    "propane": ["heating", "water_systems"],
}
USES = {"resstock": RES_USES, "comstock": COM_USES}
SUFFIX = {"resstock": "..kwh", "comstock": ""}
RELEASE = {"resstock": "2025_release_1", "comstock": "2025_release_3"}
FOLDER = {"resstock": "resstock_amy2018_release_1", "comstock": "comstock_amy2018_release_3"}


def column(product: str, fuel: str, use: str) -> str:
    return f"out.{fuel}.{use}.energy_consumption{SUFFIX[product]}"


def stamps(first: str = "2018-01-01T00:15", n: int = STEPS) -> np.ndarray:
    return np.datetime64(first, "ms") + np.arange(n) * np.timedelta64(15 * 60 * 1000, "ms")


def frame(product: str, model: int = 7, seed: int = 0) -> pd.DataFrame:
    """A file's table: end uses in steps of 0.00001 kWh, totals that are their sum, solar in homes only."""
    rng = np.random.default_rng(seed)
    data: dict[str, object] = {"bldg_id": np.full(STEPS, model, np.uint32), "timestamp": stamps()}
    totals = {}
    for fuel, uses in USES[product].items():
        parts = [np.round(rng.random(STEPS) * 0.2, 5) for _ in uses]
        data |= {column(product, fuel, u): p for u, p in zip(uses, parts, strict=True)}
        totals[fuel] = np.round(np.sum(parts, axis=0), 5)
    pv = -np.round(rng.random(STEPS) * 0.1, 5) if product == "resstock" else np.zeros(STEPS)
    data[column(product, "electricity", "pv")] = pv
    data[column(product, "electricity", "net")] = totals["electricity"] + pv
    if product == "comstock":
        data[column(product, "electricity", "purchased")] = totals["electricity"]
    data |= {column(product, f, "total"): t for f, t in totals.items()}
    data[column(product, "site_energy", "total")] = np.sum(list(totals.values()), axis=0)
    data["out.electricity.total.energy_consumption_intensity" + ("..kwh_per_ft2" if SUFFIX[product] else "")] = pv
    out = pd.DataFrame(data)
    for c in out.columns[2:]:
        out[c] = out[c].astype(np.float32)
    return out


def write(path: Path, df: pd.DataFrame) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)
    return path


def dictionary(product: str, unit: str = "kwh") -> dict[str, str]:
    """field name -> unit, as the release's data dictionary has it: annual names, which end in the unit."""
    uses = {
        f: [*u, "total", *(["net", "pv", "purchased"] if f == "electricity" else [])] for f, u in USES[product].items()
    }
    return {f"out.{f}.{u}.energy_consumption..kwh": unit for f, us in uses.items() for u in us}
