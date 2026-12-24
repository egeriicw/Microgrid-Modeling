"""Independent QA of layered scenario files (``extends``), the shipped scenarios, and a guard the port relaxed."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader
from microgrid.community_load.synthetic.config import config_from_dict, load_config
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_run_facade import build_tiny_config

SCENARIOS = Path(__file__).parent.parent / "configs" / "scenarios"
BASE = """
scenario: {name: base}
composition:
  total_buildings: 4
  categories:
    a: {min_fraction: 0.0, max_fraction: 1.0, source: resstock}
    b: {min_fraction: 0.0, max_fraction: 1.0, source: resstock}
archetype_filters:
  resstock:
    a: {building_type_heights: ["Single-Family Detached"]}
    b: {building_type_heights: ["Single-Family Attached"]}
perturbation: {enabled: false}
"""


def _w(d: Path, name: str, text: str) -> Path:
    p = d / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)
    return p


def test_self_reference_and_cycles_are_refused(tmp_path):
    with pytest.raises(ValueError, match="Circular"):
        load_config(_w(tmp_path, "self.yaml", "extends: self.yaml\n"))
    _w(tmp_path, "a.yaml", "extends: b.yaml\n")
    _w(tmp_path, "b.yaml", "extends: [c.yaml]\n")
    with pytest.raises(ValueError, match=r"c\.yaml -> a\.yaml -> b\.yaml -> c\.yaml"):
        load_config(_w(tmp_path, "c.yaml", "extends: a.yaml\n"))


def test_missing_parent_fails_loudly_and_names_the_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError, match="nope.yaml"):
        load_config(_w(tmp_path, "m.yaml", "extends: nope.yaml\n"))


def test_relative_dotdot_and_absolute_parents_resolve(tmp_path):
    _w(tmp_path, "base.yaml", BASE)
    assert load_config(_w(tmp_path, "sub/x.yaml", "extends: ../base.yaml\n")).composition.total_buildings == 4
    assert load_config(_w(tmp_path, "abs.yaml", f"extends: {tmp_path / 'base.yaml'}\n")).name == "base"


def test_an_error_in_a_parent_is_still_loud(tmp_path):
    _w(tmp_path, "bad.yaml", BASE + "bogus_top: 1\n")
    with pytest.raises(ValueError, match="bogus_top: unknown key"):
        load_config(_w(tmp_path, "c.yaml", "extends: bad.yaml\n"))
    _w(tmp_path, "dup.yaml", BASE + "perturbation: {enabled: true}\n")
    with pytest.raises(ValueError, match="duplicate key 'perturbation'"):
        load_config(_w(tmp_path, "c2.yaml", "extends: dup.yaml\n"))


def test_lists_replace_mappings_merge_and_a_key_cannot_be_removed(tmp_path):
    _w(tmp_path, "base.yaml", BASE)
    c = load_config(
        _w(
            tmp_path,
            "l.yaml",
            'extends: base.yaml\narchetype_filters: {resstock: {a: {building_type_heights: ["Single-Family Attached"]}}}\n',
        )
    )
    assert c.archetype_filters.resstock["a"].building_type_heights == ["Single-Family Attached"]  # replaced
    assert c.archetype_filters.resstock["b"].building_type_heights == ["Single-Family Attached"]  # kept
    # an empty mapping removes nothing (documented: "A key cannot be removed by an overlay")
    assert list(
        load_config(
            _w(tmp_path, "e.yaml", "extends: base.yaml\ncomposition: {categories: {}}\n")
        ).composition.categories
    ) == ["a", "b"]
    # null is not a way to remove a key either: it is refused by the strict check, not silently dropped
    with pytest.raises(ValueError, match="composition.categories.b: expected a mapping"):
        load_config(_w(tmp_path, "n.yaml", "extends: base.yaml\ncomposition: {categories: {b: null}}\n"))
    with pytest.raises(ValueError, match="composition: expected a mapping"):
        load_config(_w(tmp_path, "t.yaml", "extends: base.yaml\ncomposition: 5\n"))


def test_parents_merge_in_the_order_listed_then_the_child(tmp_path):
    _w(tmp_path, "base.yaml", BASE)
    _w(tmp_path, "on.yaml", "extends: base.yaml\nperturbation: {enabled: true}\n")
    assert load_config(_w(tmp_path, "x.yaml", "extends: [base.yaml, on.yaml]\n")).perturbation.enabled is True
    assert load_config(_w(tmp_path, "y.yaml", "extends: [on.yaml, base.yaml]\n")).perturbation.enabled is False
    z = _w(tmp_path, "z.yaml", "extends: [on.yaml, base.yaml]\nperturbation: {enabled: true}\n")
    assert load_config(z).perturbation.enabled is True


def test_a_deep_chain_loads(tmp_path):
    _w(tmp_path, "base.yaml", BASE)
    prev = "base.yaml"
    for i in range(15):
        prev = _w(tmp_path, f"d{i}.yaml", f"extends: {prev}\n").name
    assert load_config(tmp_path / prev).name == "base"


@pytest.mark.parametrize("value", ["[]", "3", "null", "['']"])
def test_a_malformed_extends_is_refused(tmp_path, value):
    with pytest.raises(ValueError, match="'extends' must be"):
        load_config(_w(tmp_path, "m.yaml", f"extends: {value}\n"))


def test_extends_is_only_a_top_level_file_key(tmp_path):
    _w(tmp_path, "base.yaml", BASE)
    nested = BASE.replace("perturbation: {enabled: false}", "perturbation: {enabled: false, extends: base.yaml}")
    with pytest.raises(ValueError, match="perturbation.extends: unknown key"):
        load_config(_w(tmp_path, "n.yaml", nested))


def test_the_dict_path_used_by_the_api_never_follows_extends(tmp_path):
    """The API builds configs with config_from_dict; 'extends' there must be refused, so a client can never make the
    server read a file of its choosing."""
    _w(tmp_path, "base.yaml", BASE)
    with pytest.raises(ValueError, match="extends: unknown key"):
        config_from_dict({"extends": str(tmp_path / "base.yaml")})


# --- shipped scenario files -----------------------------------------------------------------------------------


def test_shipped_scenarios_load_or_are_refused_exactly_as_reported():
    outcome = {}
    for p in sorted(SCENARIOS.glob("*.yaml")):
        try:
            load_config(p)
            outcome[p.name] = "loads"
        except ValueError as exc:
            outcome[p.name] = "refused: " + ", ".join(
                sorted({line.split(":")[0].rsplit(".", 1)[-1] for line in str(exc).splitlines()[1:]})
            )
    assert outcome == {
        "dc_mixed_adaptive.yaml": "loads",
        "dc_multifamily_baseline.yaml": "loads",
        "dc_multifamily_diverse.yaml": "loads",
    }


# --- the guard test_qa_w1_temp relaxed ----------------------------------------------------------------------------


def test_two_valid_full_years_on_different_calendars_still_fail_the_temperature_comparison(tmp_path):
    """test_qa_w1_temp's shortened-file case is now caught by the stamp rule first, so the temperature module's own
    "different temperature time stamps" check was no longer reached by any test. Two VALID files (2018 and 2019, both
    full years) pass the stamp rule and must still be refused by that check."""
    from microgrid.community_load.synthetic import temperature as temp_mod
    from microgrid.community_load.synthetic._types import BuildingSelection

    ds = build_synthetic_dataset(tmp_path / "d", temperature_column="t")
    files = sorted((ds.root / "input" / "resstock").rglob("*.parquet"))
    df = pd.read_parquet(files[1])
    df["timestamp"] = pd.date_range("2019-01-01", periods=len(df), freq="15min")
    df.to_parquet(files[1], index=False)
    a_id, b_id = (int(f.name.split("-")[0]) for f in files[:2])
    raw = build_tiny_config(ds)
    raw["data"].update(temperature_source="timeseries_column", temperature_column="t", temperature_units="C")

    class _R:
        selections = [BuildingSelection(a_id, "x", "resstock", 1.0), BuildingSelection(b_id, "x", "resstock", 1.0)]

    assert loader.align_interval_stamps(pd.DatetimeIndex(df["timestamp"]), "f")[1] == "start"
    with pytest.raises(ValueError, match="different temperature time stamps"):
        temp_mod._from_buildings(config_from_dict(raw), [_R()], ds.data_dirs)  # type: ignore[arg-type]
    assert np.isfinite(df["t"]).all()
