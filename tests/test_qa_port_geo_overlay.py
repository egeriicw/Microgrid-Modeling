"""Independent QA review of `microgrid.community_load.acs_inputs` (ACS profile -> scenario overlay).

Shares are checked against values worked out by hand in the comments. The categories the overlay emits are
fed to the real scenario validator (`config_from_dict`). Tests marked "DEFECT" fail on the reviewed code on
purpose; they stay failing until fixed.
"""

from __future__ import annotations

import pytest

from microgrid.community_load.acs_inputs import (
    DEFAULT_STRUCTURE_MAP,
    bedroom_mix,
    category_shares,
    overlay_dict,
    write_overlay,
)
from microgrid.community_load.registry import default_registry
from microgrid.community_load.synthetic.config import config_from_dict
from microgrid.community_load.synthetic.strict_yaml import load_yaml_strict
from microgrid.geo.acs import AcsHousingProfile

BINS = (
    "sf_detached",
    "sf_attached",
    "units_2",
    "units_3_4",
    "units_5_9",
    "units_10_19",
    "units_20_49",
    "units_50_plus",
    "mobile_home",
    "other",
)


def _profile(structures: dict[str, int], bedrooms: dict[int, int] | None = None, **kw) -> AcsHousingProfile:
    s = {b: 0 for b in BINS} | structures
    bd = {n: 0 for n in range(6)} | (bedrooms if bedrooms is not None else {1: 1, 2: 1})
    return AcsHousingProfile(
        geography=kw.pop("geography", "Test area"),
        year=2023,
        n_geographies=1,
        structures=s,
        bedrooms=bd,
        source=kw.pop("source", "test"),
        retrieved="2026-01-01",
    )


# Case A (a zero bin): sf_detached 0, sf_attached 30, 2 units 10, 3-4 units 10, 20-49 units 20, 50+ 30,
# mobile 5, other 5. Modeled = 30 + (10+10) + 20 + 30 = 100, unmodeled = 10.
# Shares: sf_attached .30, mf_small .20, mf_mid .20, mf_large .30; sf_detached has none.
# spread .10 -> bounds .20-.40, .10-.30, .10-.30, .20-.40.
CASE_A = {
    "sf_attached": 30,
    "units_2": 10,
    "units_3_4": 10,
    "units_20_49": 20,
    "units_50_plus": 30,
    "mobile_home": 5,
    "other": 5,
}

# Case B (all multifamily bins zero): sf_detached 600, sf_attached 300, mobile 100.
# Modeled 900: sf_detached 2/3 = .666667, sf_attached 1/3 = .333333; unmodeled 100.
# spread .10 -> sf_detached .5667-.7667, sf_attached .2333-.4333 (rounded to 4 places).
CASE_B = {"sf_detached": 600, "sf_attached": 300, "mobile_home": 100}


def test_case_a_shares_by_hand():
    shares, unmodeled = category_shares(_profile(CASE_A))
    assert shares == pytest.approx({"sf_attached": 0.3, "mf_small": 0.2, "mf_mid": 0.2, "mf_large": 0.3})
    assert unmodeled == 10
    cats = overlay_dict(_profile(CASE_A), "base.yaml", keep_empty=False)["composition"]["categories"]
    assert {k: (v["min_fraction"], v["max_fraction"]) for k, v in cats.items()} == {
        "sf_attached": (0.2, 0.4),
        "mf_small": (0.1, 0.3),
        "mf_mid": (0.1, 0.3),
        "mf_large": (0.2, 0.4),
    }


def test_case_b_all_multifamily_zero_by_hand():
    shares, unmodeled = category_shares(_profile(CASE_B))
    assert shares == pytest.approx({"sf_detached": 2 / 3, "sf_attached": 1 / 3})
    assert unmodeled == 100
    cats = overlay_dict(_profile(CASE_B), "base.yaml", keep_empty=False)["composition"]["categories"]
    assert cats["sf_detached"]["min_fraction"] == 0.5667 and cats["sf_detached"]["max_fraction"] == 0.7667
    assert cats["sf_attached"]["min_fraction"] == 0.2333 and cats["sf_attached"]["max_fraction"] == 0.4333
    assert set(cats) == {"sf_detached", "sf_attached"}


def test_clamping_at_zero_and_one():
    # sf_detached 95, mf_large 5 -> .95 and .05; spread .10 -> .85-1.0 and 0.0-.15
    cats = overlay_dict(_profile({"sf_detached": 95, "units_50_plus": 5}), "b")["composition"]["categories"]
    assert (cats["sf_detached"]["min_fraction"], cats["sf_detached"]["max_fraction"]) == (0.85, 1.0)
    assert (cats["mf_large"]["min_fraction"], cats["mf_large"]["max_fraction"]) == (0.0, 0.15)


def test_bedroom_mix_by_hand_with_studios_folded():
    # studios 10 + one-bed 20 = 30; two-bed 30; total 60 -> {1: .5, 2: .5}; zero bins omitted
    mix = bedroom_mix(_profile(CASE_A, {0: 10, 1: 20, 2: 30}))
    assert mix == pytest.approx({1: 0.5, 2: 0.5})


@pytest.mark.parametrize("structures", [CASE_A, CASE_B], ids=["case_a", "case_b"])
@pytest.mark.parametrize("spread", [0.0, 0.05, 0.10, 0.5])
def test_generated_categories_pass_the_real_scenario_validator(structures, spread):
    cats = overlay_dict(_profile(structures), "base.yaml", spread=spread)["composition"]["categories"]
    config_from_dict({"composition": {"total_buildings": 50, "categories": cats}})


def test_rounding_never_makes_an_exact_split_infeasible():
    """DEFECT (minor): bounds are rounded to 4 places independently. Shares 4/6, 1/6, 1/6 with spread 0
    round to .6667 + .1667 + .1667 = 1.0001, which the scenario validator rejects ('Sum of min_fraction
    exceeds 1'). Shares 1/3 x 3 round to .9999 and fail the max-sum check. Rounding must keep sum(min) <= 1
    <= sum(max) (round mins down and maxes up, or use a largest-remainder split)."""
    for structures in (
        {"sf_detached": 4, "sf_attached": 1, "units_50_plus": 1},
        {"sf_detached": 1, "sf_attached": 1, "units_50_plus": 1},
    ):
        cats = overlay_dict(_profile(structures), "b", spread=0.0)["composition"]["categories"]
        config_from_dict({"composition": {"total_buildings": 6, "categories": cats}})


def test_unit_mix_written_sums_to_one():
    """DEFECT (minor): the docs say the unit mix 'sums to 1'; three equal bins are written as .3333 each
    (sum .9999). Use a largest-remainder rounding so the written shares add to exactly 1."""
    mix = overlay_dict(_profile(CASE_A, {1: 1, 2: 1, 3: 1}), "b")["multifamily"]["unit_mix"]
    assert sum(mix.values()) == pytest.approx(1.0, abs=1e-9)


def test_default_map_only_names_registry_types():
    reg = default_registry()
    assert all(cat in reg for cat in DEFAULT_STRUCTURE_MAP.values())


def test_structure_map_naming_a_type_the_registry_does_not_define_is_refused():
    """DEFECT: a custom map may send bins to any name, e.g. 'mf_huge'. The overlay then carries a category
    the building-type registry does not define, which only fails (if at all) much later."""
    with pytest.raises((ValueError, KeyError)):
        overlay_dict(_profile(CASE_A), "b", structure_map={"sf_attached": "mf_huge", "units_2": "mf_small"})


def test_sources_for_an_unknown_category_or_with_a_bogus_value_are_refused():
    """DEFECT (minor): `sources` entries for categories not in the overlay are dropped silently and an
    invalid source string ('bogus') is written as is."""
    with pytest.raises(ValueError):
        overlay_dict(_profile(CASE_A), "b", sources={"no_such_type": "comstock"})
    with pytest.raises(ValueError):
        overlay_dict(_profile(CASE_A), "b", sources={"sf_attached": "bogus"})


@pytest.mark.parametrize("bad", [2.7, "5", 1e30 + 0.5])
def test_total_buildings_that_is_not_an_int_is_refused_not_truncated(bad):
    """DEFECT: total_buildings=2.7 is silently written as 2; the string '5' is accepted."""
    with pytest.raises((ValueError, TypeError)):
        overlay_dict(_profile(CASE_A), "b", total_buildings=bad)


@pytest.mark.parametrize("bad", [-0.01, 1.01, float("nan"), float("inf")])
def test_spread_out_of_range_refused(bad):
    with pytest.raises(ValueError):
        overlay_dict(_profile(CASE_A), "b", spread=bad)


def test_bounds_never_inverted_and_mins_never_exceed_one():
    for structures in (CASE_A, CASE_B, {"units_2": 1}, {"sf_detached": 999, "units_50_plus": 1}):
        for spread in (0.0, 0.1, 1.0):
            cats = overlay_dict(_profile(structures), "b", spread=spread)["composition"]["categories"]
            assert all(0 <= c["min_fraction"] <= c["max_fraction"] <= 1 for c in cats.values())
            assert sum(c["min_fraction"] for c in cats.values()) <= 1 + 1e-12


# ---------------------------------------------------------------------------------------------
# Writing the file
# ---------------------------------------------------------------------------------------------


def test_written_yaml_round_trips_with_the_strict_loader(tmp_path):
    p = _profile(CASE_A, {0: 3, 1: 5, 2: 7, 5: 1})
    path = write_overlay(tmp_path / "o.yaml", p, extends="base.yaml", total_buildings=40)
    assert load_yaml_strict(path.read_text()) == overlay_dict(p, "base.yaml", total_buildings=40)


@pytest.mark.parametrize("field", ["geography", "source"])
def test_newline_in_provenance_text_cannot_inject_yaml(tmp_path, field):
    """DEFECT: the header comment embeds the Census NAME (geography) and the source path verbatim. A
    newline in either ends the comment, and the following text becomes live YAML in the overlay (here an
    `rng` section the overlay never meant to set). Provenance must be written so it stays a comment."""
    payload = "Tract 1\nrng: {composition_seed: 999}\n#"
    p = _profile(CASE_A, **{field: payload})
    path = write_overlay(tmp_path / "o.yaml", p, extends="base.yaml")
    assert load_yaml_strict(path.read_text()) == overlay_dict(p, "base.yaml")


def test_newline_in_extends_is_quoted_not_injected(tmp_path):
    path = write_overlay(tmp_path / "o.yaml", _profile(CASE_A), extends="a.yaml\nrng: {composition_seed: 1}")
    loaded = load_yaml_strict(path.read_text())
    assert "rng" not in loaded and loaded["extends"] == "a.yaml\nrng: {composition_seed: 1}"


def test_existing_file_not_overwritten_and_left_untouched(tmp_path):
    target = tmp_path / "o.yaml"
    target.write_text("keep me\n")
    with pytest.raises(FileExistsError):
        write_overlay(target, _profile(CASE_A), extends="b")
    assert target.read_text() == "keep me\n"
    write_overlay(target, _profile(CASE_A), extends="b", overwrite=True)
    assert target.read_text() != "keep me\n"


def test_existing_directory_at_target_is_refused(tmp_path):
    (tmp_path / "o.yaml").mkdir()
    with pytest.raises((FileExistsError, IsADirectoryError)):
        write_overlay(tmp_path / "o.yaml", _profile(CASE_A), extends="b")


def test_symlink_to_an_existing_file_is_not_followed_and_overwritten(tmp_path):
    victim = tmp_path / "victim.yaml"
    victim.write_text("original\n")
    link = tmp_path / "o.yaml"
    link.symlink_to(victim)
    with pytest.raises(FileExistsError):
        write_overlay(link, _profile(CASE_A), extends="b")
    assert victim.read_text() == "original\n"


def test_failure_in_derivation_leaves_no_file(tmp_path):
    with pytest.raises(ValueError):
        write_overlay(tmp_path / "o.yaml", _profile({"mobile_home": 5}), extends="b")
    assert not (tmp_path / "o.yaml").exists()


def test_output_path_is_used_exactly_as_given(tmp_path):
    """No 'intended folder' exists for overlays: the caller's path, including '..', is used as given and
    resolved by the OS. Recorded so a later change (e.g. confining output) is a deliberate decision."""
    (tmp_path / "sub").mkdir()
    out = write_overlay(tmp_path / "sub" / ".." / "up.yaml", _profile(CASE_A), extends="b")
    assert (tmp_path / "up.yaml").exists() and out == tmp_path / "sub" / ".." / "up.yaml"


def test_overlay_keys_are_exactly_the_documented_ones(tmp_path):
    o = overlay_dict(_profile(CASE_A), "base.yaml", total_buildings=10)
    assert set(o) == {"extends", "composition", "multifamily"}
    assert set(o["composition"]) == {"categories", "total_buildings"}
    assert set(o["multifamily"]) == {"unit_mix"}
    for c in o["composition"]["categories"].values():
        assert set(c) == {"min_fraction", "max_fraction", "source"}
    assert "total_buildings" not in overlay_dict(_profile(CASE_A), "base.yaml")["composition"]
