"""Hourly weather for DER models (NREL EULP / ResStock AMY CSV layout)."""
from __future__ import annotations

from pathlib import Path

import pandas as pd

COLS = {
    "Dry Bulb Temperature [°C]": "temp_air",
    "Wind Speed [m/s]": "wind_speed",
    "Global Horizontal Radiation [W/m2]": "ghi",
    "Direct Normal Radiation [W/m2]": "dni",
    "Diffuse Horizontal Radiation [W/m2]": "dhi",
}


def read_amy_weather(path: Path | str, hour_ending: bool = True) -> pd.DataFrame:
    """Read a ResStock weather CSV into temp_air, wind_speed, ghi, dni, dhi (W/m2, m/s, degC).

    The AMY files stamp each hour at its END (first row 01:00). With hour_ending=True the
    index shifts back one hour so it matches the start-stamped load profile.
    """
    df = pd.read_csv(path, parse_dates=["date_time"], index_col="date_time")
    missing = [c for c in COLS if c not in df.columns]
    if missing:
        raise ValueError(f"Weather file is missing columns: {', '.join(missing)}")
    out = df[list(COLS)].rename(columns=COLS)
    if hour_ending:
        out.index = out.index - pd.Timedelta(hours=1)
    return out
