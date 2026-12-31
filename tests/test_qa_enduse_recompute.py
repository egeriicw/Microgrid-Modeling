"""Independent QA of the end-use factors: recompute every building straight from its parquet file with pandas.

Only the factors, the shift and the unit count recorded by the engine are taken from the run; the column lists, stamp
rule, unit multiplication, hourly sums, community totals, peaks and annual energy are all worked out here.
"""

from __future__ import annotations

import copy
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import ensemble, loader, perturbation, run
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_run_facade import build_tiny_config

# Written out here on purpose (not imported from the engine): what docs/engine-reference.md section 9 promises.
COLUMNS = {
    "resstock": {
        "lighting": ["lighting", "lighting_exterior", "lighting_garage", "lighting_interior"],
        "plug_loads": ["plug_loads"],
        "hvac": [
            "cooling",
            "cooling_fans_pumps",
            "heating",
            "heating_fans_pumps",
            "heating_hp_bkup",
            "heating_hp_bkup_fa",
        ],
        "hot_water": ["hot_water", "hot_water_solar_th", "water_heater"],
    },
    "comstock": {
        "lighting": ["exterior_lighting", "interior_lighting"],
        "plug_loads": ["interior_equipment"],
        "hvac": ["cooling", "fans", "heat_recovery", "heat_rejection", "heating", "humidification", "pumps"],
        "hot_water": ["water_systems"],
    },
}
RTOL = 1e-6  # the engine's hourly base is summed in float32
FACTORS = {"hvac": {"sigma": 0.4}, "lighting": {"sigma": 0.3}, "plug_loads": {"sigma": 0.5}}


def recompute(path: Path, source: str, units: float, log: dict) -> tuple[np.ndarray, np.ndarray]:
    """(15-minute kWh, hourly kWh) of one building from its file, labelled by interval start."""
    df = pd.read_parquet(path)
    unit = "..kwh" if source == "resstock" else ""
    kwh = df[f"out.electricity.total.energy_consumption{unit}"].to_numpy(dtype="float64")
    for group, factor in log.get("end_use_factors", {}).items():
        for use in COLUMNS[source][group]:
            col = f"out.electricity.{use}.energy_consumption{unit}"
            if col in df:
                original = df[col].to_numpy(dtype="float64")
                kwh = kwh + (factor * original - original)
    first = pd.Timestamp(df["timestamp"].iloc[0])
    assert (first.hour, first.minute) in ((0, 0), (0, 15))  # both conventions: row 0 is the first quarter hour
    kwh = np.roll(units * kwh, 4 * log.get("shift_hours", 0))
    return kwh, kwh.reshape(-1, 4).sum(axis=1)


def check_run(result, used: list[list], data_dirs: dict[str, Path]) -> dict[str, int]:
    """Compare every building the engine used, then the community figures of the results document."""
    seen = {"scaled": 0, "units": 0, "shifted": 0}
    doc = result.to_dict()
    for r, profiles, row in zip(result.ensemble.runs, used, doc["metrics"], strict=True):
        q_total, h_total = np.zeros(35040), np.zeros(8760)
        for sel, log, p in zip(r.selections, r.perturbation_logs, profiles, strict=True):
            path = Path(data_dirs[sel.source]) / "upgrade=0" / "state=DC" / f"{sel.bldg_id}-0.parquet"
            q, h = recompute(path, sel.source, sel.unit_multiplier, log)
            np.testing.assert_allclose(p.kwh_15min.to_numpy(), q, rtol=RTOL, atol=1e-9)
            np.testing.assert_allclose(p.hourly_kwh.to_numpy(), h, rtol=RTOL, atol=1e-9)
            q_total, h_total = q_total + q, h_total + h
            seen["scaled"] += "end_use_factors" in log
            seen["units"] += "end_use_factors" in log and sel.unit_multiplier > 1
            seen["shifted"] += "end_use_factors" in log and log.get("shift_hours", 0) != 0
        np.testing.assert_allclose(r.total_profile.to_numpy(), h_total, rtol=RTOL)
        assert row["annual_energy_kwh"] == pytest.approx(h_total.sum(), rel=RTOL)
        assert row["annual_energy_kwh"] == pytest.approx(q_total.sum(), rel=RTOL)
        assert row["peak_kw"] == pytest.approx(h_total.max(), rel=RTOL)
        assert row["peak_15min_kw"] == pytest.approx(4 * q_total.max(), rel=RTOL)
    for name, key in (("peak_kw", "peak_kw"), ("annual_energy_kwh", "annual_energy_kwh")):
        values = [m[key] for m in doc["metrics"]]
        for p in (10, 50, 90):
            assert doc["results"]["scalars"][name][f"p{p}"] == pytest.approx(np.percentile(values, p), rel=1e-9)
    return seen


def capture(monkeypatch, n_per_run: int) -> list[list]:
    """The very profiles the engine adds up, as ``perturb_building`` returned them, one list per run."""
    used: list[list] = []
    real = perturbation.perturb_building

    def spy(*args):
        out = real(*args)
        if not used or len(used[-1]) == n_per_run:
            used.append([])
        used[-1].append(out)
        return out

    monkeypatch.setattr(ensemble.perturbation, "perturb_building", spy)
    return used


def mixed_config(ds, n: int = 8, **sections) -> dict:
    raw = build_tiny_config(ds)
    raw["composition"] = {
        "total_buildings": n,
        "categories": {
            "sfd": {"min_fraction": 0.1, "max_fraction": 0.7},
            "mf_mid": {"min_fraction": 0.1, "max_fraction": 0.7},
            "office": {"fixed_count": 1, "source": "comstock"},
        },
    }
    raw["archetype_filters"] = {
        "resstock": {
            "sfd": {"building_type_heights": ["Single-Family Detached"]},
            "mf_mid": {"building_type_heights": ["Multi-Family with 5+ Units, 4-7 Stories"]},
        },
        "comstock": {"office": {"building_types": ["SmallOffice", "MediumOffice"]}},
    }
    raw["perturbation"] = {"enabled": True, "max_temporal_shift_hours": 3, "end_use_factors": copy.deepcopy(FACTORS)}
    raw.update(sections)
    return raw


@pytest.mark.parametrize("end_stamped", [False, True], ids=["start_stamped", "end_stamped"])
def test_every_building_and_community_figure_recomputed_from_the_files(tmp_path, monkeypatch, end_stamped):
    loader.clear_cache()
    ds = build_synthetic_dataset(tmp_path, end_stamped=end_stamped)
    used = capture(monkeypatch, 8)
    result = run.run_scenario(mixed_config(ds))
    seen = check_run(result, used, ds.data_dirs)
    assert seen["scaled"] == 6 * 8 and seen["units"] > 5 and seen["shifted"] > 10
