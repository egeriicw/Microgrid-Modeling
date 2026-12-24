"""Independent QA: with ``multifamily`` absent or ``mode: copy`` nothing changes, and mismatched time axes are loud.

The base-versus-port comparison (eight configurations run on the exported pre-port code and on this tree, every
number of the results documents and every CSV compared) was done outside the suite; this file pins the in-tree half:
an explicit ``mode: copy`` is the same run as no section at all, file for file.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader, outputs, run
from microgrid.community_load.synthetic.config import config_from_dict
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_run_facade import build_tiny_config


def _raw(ds, out: Path, explicit_copy: bool) -> dict:
    raw = build_tiny_config(ds)
    raw["composition"] = {
        "total_buildings": 6,
        "method": "uniform_renorm",
        "categories": {
            "mf_small": {"min_fraction": 0.2, "max_fraction": 0.8, "source": "resstock"},
            "mf_mid": {"min_fraction": 0.0, "max_fraction": 0.5, "source": "resstock"},
            "office": {"min_fraction": 0.0, "max_fraction": 0.4, "source": "comstock"},
        },
    }
    raw["archetype_filters"]["comstock"] = {"office": {"building_types": ["SmallOffice", "MediumOffice"]}}
    raw["perturbation"] = {"enabled": True, "max_temporal_shift_hours": 2}
    raw["output"] = {"base_dir": str(out), "per_run_csvs": True}
    if explicit_copy:
        raw["multifamily"] = {"mode": "copy"}
    return raw


def test_explicit_copy_mode_is_the_same_run_as_no_section_file_for_file(synthetic_dataset, tmp_path):
    docs, trees = [], []
    for explicit in (False, True):
        loader.clear_cache()
        out = tmp_path / ("explicit" if explicit else "absent")
        cfg = config_from_dict(_raw(synthetic_dataset, out, explicit))
        res = run.run_scenario(cfg)
        d = res.to_dict()
        d.pop("engine_version")
        d["config_snapshot"]["output"].pop("base_dir")
        docs.append(json.dumps(d, sort_keys=True))
        outputs.save_all_outputs(res.ensemble, cfg, "TS", 0.0)
        trees.append({p.relative_to(out): p.read_bytes() for p in out.rglob("*") if p.is_file()})
    assert docs[0] == docs[1]
    assert set(trees[0]) == set(trees[1]) and len(trees[0]) > 5
    for rel in trees[0]:
        a = trees[0][rel].replace(str(tmp_path / "absent").encode(), b"<OUT>")
        b = trees[1][rel].replace(str(tmp_path / "explicit").encode(), b"<OUT>")
        assert a == b, rel
    sel = next(p for p in trees[0] if p.name.endswith("building_selections.csv"))
    assert trees[0][sel].splitlines()[0] == b"run,category,source,bldg_id,unit_count_multiplier"


def test_residential_and_commercial_on_different_years_are_refused_not_unioned(tmp_path):
    ds = build_synthetic_dataset(tmp_path / "d")
    for f in (ds.root / "input" / "comstock").rglob("*.parquet"):
        df = pd.read_parquet(f)
        df["timestamp"] = pd.date_range("2019-01-01", periods=len(df), freq="15min")
        df.to_parquet(f, index=False)
    raw = build_tiny_config(ds)
    raw["composition"] = {
        "total_buildings": 2,
        "categories": {
            "mf_small": {"fixed_count": 1, "source": "resstock"},
            "office": {"fixed_count": 1, "source": "comstock"},
        },
    }
    raw["archetype_filters"]["comstock"] = {"office": {"building_types": ["SmallOffice"]}}
    raw["ensemble"] = {"mode": "fixed", "max_runs": 1}
    with pytest.raises(ValueError, match="time indexes differ"):
        run.run_scenario(raw)
