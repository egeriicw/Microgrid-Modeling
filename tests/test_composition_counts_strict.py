"""ENG-COUNTS fix pass: whole-number counts, the same validation for a ScenarioConfig built in code, and no run with
an empty category list (FR-ENG-2, FR-ENG-3). The rule itself is described in ``test_composition_counts.py``."""

from __future__ import annotations

from typing import Any

import pytest

from microgrid.community_load.synthetic import ensemble, run
from microgrid.community_load.synthetic.config import (
    CategoryBounds,
    ScenarioConfig,
    config_from_dict,
    config_to_dict,
    validate_config,
)
from tests.test_composition_counts import _cfg, _fixed, _ranged

# --- counts must be whole numbers ------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad", [True, False, 2.5, "3", float("nan"), [3]], ids=["true", "false", "2.5", "text", "nan", "list"]
)
def test_non_whole_fixed_count_refused_naming_category_and_value(bad):
    raw = _cfg(4, {"a": {"fixed_count": bad, "source": "resstock"}, "b": _ranged(0.0, 1.0)})
    with pytest.raises(ValueError) as exc:
        config_from_dict(raw, source="<test>")
    assert f"composition.categories.a.fixed_count must be a whole number, got {bad!r}" in str(exc.value)


@pytest.mark.parametrize("bad", [True, 2.5, "4", float("inf")], ids=["true", "2.5", "text", "inf"])
def test_non_whole_total_buildings_refused(bad):
    raw = _cfg(4, {"a": _ranged(0.0, 1.0)})
    raw["composition"]["total_buildings"] = bad
    with pytest.raises(ValueError) as exc:
        config_from_dict(raw, source="<test>")
    assert f"composition.total_buildings must be a whole number, got {bad!r}" in str(exc.value)


def test_whole_float_counts_are_read_as_integers():
    raw = _cfg(4, {"a": {"fixed_count": 3.0, "source": "resstock"}, "b": _fixed(1)})
    raw["composition"]["total_buildings"] = 4.0
    cfg = config_from_dict(raw, source="<test>")
    assert type(cfg.composition.total_buildings) is int and cfg.composition.total_buildings == 4
    a = cfg.composition.categories["a"].fixed_count
    assert type(a) is int and a == 3


def test_message_lists_every_fixed_category_and_its_count():
    raw = _cfg(4, {"mf_small": _fixed(4), "office": _fixed(2, "comstock"), "mf_mid": _ranged(0.0, 1.0)})
    with pytest.raises(
        ValueError, match=r"\(mf_small=4, office=2\) add up to 6, more than composition\.total_buildings"
    ):
        config_from_dict(raw, source="<test>")


# --- a ScenarioConfig built in code gets the same validation ---------------------------------------------------------


def _valid_cfg() -> ScenarioConfig:
    return config_from_dict(_cfg(4, {"a": _fixed(1), "b": _ranged(0.0, 1.0)}), source="<test>")


def _make_invalid(cfg: ScenarioConfig) -> ScenarioConfig:
    cfg.composition.categories = {
        "a": CategoryBounds(fixed_count=6, source="resstock"),
        "b": CategoryBounds(min_fraction=0.0, max_fraction=1.0, source="resstock"),
    }
    return cfg


def _dict_path_message(raw: dict[str, Any]) -> str:
    with pytest.raises(ValueError) as exc:
        config_from_dict(raw, source="<dict>")
    return str(exc.value)


def _body(message: str) -> str:
    """The message without its ``<source>: `` prefix (``<dict>`` or a file path, ``<ScenarioConfig>`` when built in
    code); everything after it must be identical on both paths."""
    source, _, body = message.partition(": ")
    assert source.startswith("<") or source.endswith(".yaml"), message
    return body


INVALID_RAW = _cfg(4, {"a": _fixed(6), "b": _ranged(0.0, 1.0)})


def test_prebuilt_config_refused_by_run_scenario_with_the_dict_path_message():
    with pytest.raises(ValueError) as exc:  # no pool and no data: validation comes before any file access
        run.run_scenario(_make_invalid(_valid_cfg()))
    assert str(exc.value).startswith("<ScenarioConfig>: ScenarioConfig validation failed:")
    assert _body(str(exc.value)) == _body(_dict_path_message(INVALID_RAW))


def test_prebuilt_config_refused_by_run_ensemble_with_the_same_message():
    with pytest.raises(ValueError) as exc:
        ensemble.run_ensemble(None, _make_invalid(_valid_cfg()), {})  # type: ignore[arg-type]
    assert str(exc.value).startswith("<ScenarioConfig>: ")
    assert _body(str(exc.value)) == _body(_dict_path_message(INVALID_RAW))


def test_dict_config_error_unchanged_through_run_scenario():
    """The dict path names its source; run_scenario adds nothing and validates once."""
    with pytest.raises(ValueError) as exc:
        run.run_scenario(INVALID_RAW)
    assert str(exc.value) == _dict_path_message(INVALID_RAW)


def test_prebuilt_non_whole_count_refused_by_run_scenario():
    cfg = _valid_cfg()
    cfg.composition.categories["a"].fixed_count = "1"  # type: ignore[assignment]
    with pytest.raises(ValueError, match=r"composition\.categories\.a\.fixed_count must be a whole number, got '1'"):
        run.run_scenario(cfg)


def test_validation_is_idempotent_and_does_not_mutate():
    cfg = _valid_cfg()
    before = config_to_dict(cfg)
    for _ in range(3):
        validate_config(cfg)
    assert config_to_dict(cfg) == before


# --- empty category list: parsed, but never run ----------------------------------------------------------------------


def test_empty_category_list_still_parses():
    assert config_from_dict(_cfg(4, {}), source="<test>").composition.categories == {}


def test_run_scenario_refuses_to_run_with_no_categories(tmp_path):
    raw = _cfg(4, {})
    raw["data"] = {"background_dir": str(tmp_path)}  # nothing there: the refusal must come before any file access
    with pytest.raises(ValueError, match=r"composition\.categories is empty"):
        run.run_scenario(raw)


def test_run_ensemble_refuses_to_run_with_no_categories():
    with pytest.raises(ValueError, match=r"composition\.categories is empty"):
        ensemble.run_ensemble(None, config_from_dict(_cfg(4, {}), source="<test>"), {})  # type: ignore[arg-type]
