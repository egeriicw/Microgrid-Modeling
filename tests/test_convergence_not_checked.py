"""ENG-CONV (engine half, owner decision 2026-11-19): a fixed-count run reports convergence as "not checked".

Fixed mode never runs a convergence check, so ``converged`` is ``None`` (JSON ``null``), not ``True``. Adaptive runs
keep ``True`` (stopped on the rule) or ``False`` (ran out of ``max_runs``). The results document carries the three
states and its ``schema_version`` is bumped to 1.2. The load numbers of a fixed run are not affected (golden test).
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from microgrid.community_load.synthetic import config as cfg_mod
from microgrid.community_load.synthetic import ensemble, outputs, run
from microgrid.community_load.synthetic._types import ArchetypePool
from microgrid.community_load.synthetic.results import SCHEMA_VERSION
from tests.test_run_facade_core import _fake_single, _raw


@pytest.fixture
def stub_pool() -> ArchetypePool:
    return ArchetypePool(residential={}, commercial={}, resstock_chars=pd.DataFrame(), comstock_chars=pd.DataFrame())


@pytest.fixture(autouse=True)
def _patch(monkeypatch):
    monkeypatch.setattr(ensemble, "_run_single", _fake_single())


def test_schema_version_is_1_4():  # 1.4: multifamily mode and interval-stamp detection (additions)
    assert SCHEMA_VERSION == "1.4"


def test_fixed_run_ensemble_reports_not_checked(stub_pool):
    cfg = cfg_mod.config_from_dict(_raw(4), source="<test>")
    ens = ensemble.run_ensemble(stub_pool, cfg, {})
    assert ens.converged is None
    assert ens.convergence_checks == []


def test_fixed_run_result_and_document_say_null(stub_pool):
    res = run.run_scenario(_raw(4), pool=stub_pool, data_dirs={})
    assert res.converged is None and res.ensemble.converged is None
    doc = json.loads(json.dumps(res.to_dict()))
    assert doc["schema_version"] == "1.4"
    assert doc["converged"] is None
    assert doc["convergence"]["converged"] is None
    assert doc["convergence"]["checks"] == []
    assert '"converged": null' in json.dumps(res.to_dict(include_results=False))


def test_fixed_run_finished_event_says_not_checked(stub_pool):
    events: list[run.ProgressEvent] = []
    run.run_scenario(_raw(4), pool=stub_pool, data_dirs={}, progress=events.append)
    assert events[-1].stage == "finished"
    assert all(e.converged is None for e in events)
    assert not [e for e in events if e.stage == "checking_convergence"]


def test_adaptive_run_that_converges_is_true(stub_pool):
    res = run.run_scenario(_raw(10, "adaptive"), pool=stub_pool, data_dirs={})
    doc = res.to_dict()
    assert res.converged is True and doc["converged"] is True and doc["convergence"]["converged"] is True


def test_adaptive_run_that_runs_out_is_false(stub_pool):
    raw = _raw(6, "adaptive")
    raw["convergence"]["epsilon"] = 1e-12  # unreachable
    res = run.run_scenario(raw, pool=stub_pool, data_dirs={})
    doc = res.to_dict()
    assert res.ensemble.n_attempted == 6
    assert res.converged is False and doc["converged"] is False and doc["convergence"]["converged"] is False


def test_results_block_carries_the_same_schema_version(stub_pool):
    res = run.run_scenario(_raw(3), pool=stub_pool, data_dirs={})
    doc = res.to_dict()
    assert doc["results"]["schema_version"] == doc["schema_version"] == "1.4"


@pytest.mark.parametrize(
    ("mode", "max_runs", "expected"),
    [("fixed", 4, "Converged: not checked (fixed number of runs)"), ("adaptive", 10, "Converged: True")],
)
def test_overview_text(stub_pool, tmp_path: Path, mode, max_runs, expected):
    cfg = cfg_mod.config_from_dict(_raw(max_runs, mode), source="<test>")
    ens = ensemble.run_ensemble(stub_pool, cfg, {})
    outputs.write_overview_txt(cfg, ens, tmp_path, "ts")
    text = next(tmp_path.glob("*.txt")).read_text()
    assert expected in text.splitlines()
