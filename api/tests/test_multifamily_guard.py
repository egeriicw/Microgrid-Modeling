"""Engine features a caller may not reach through the API: sampled multifamily mode and layered (`extends`) configs.

Sampled mode names raw metadata columns (`match_on`) and reads an uncapped number of donor files per building, so it
is refused at every place a config enters (POST /runs `config`, pool preview, the stored demo compositions, the
service that stores a run) and again by the worker, which may find rows written before this guard existed.
"""

from __future__ import annotations

import copy
import uuid
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient
from microgrid.community_load.synthetic.config import MultifamilyConfig

from microgrid_api import worker
from microgrid_api.config import ConfigurationError
from microgrid_api.db.models import Run
from microgrid_api.main import create_app
from microgrid_api.services import runs as svc

from .http_support import bearer, client_config, make_settings

MF_MESSAGE = "sampled multifamily mode is not available through the API yet"
COLUMN = "in.vintage"

REFUSED_MF: dict[str, Any] = {
    "sampled": {"mode": "sampled"},
    "sampled-full": {"mode": "sampled", "match_on": [COLUMN], "min_pool": 1, "unit_mix": {"2": 1.0}},
    "odd-case-mode": {"mode": "Sampled"},
    "building-weighting": {"anchor_weighting": "building"},
    "columns-in-copy-mode": {"mode": "copy", "match_on": [COLUMN]},
    "unknown-key": {"mode": "copy", "Match_On": [COLUMN]},
    "null-mode": {"mode": None},
    "null": None,
    "list": [{"mode": "sampled"}],
    "text": "sampled",
}
ALLOWED_MF: dict[str, Any] = {
    "empty": {},
    "mode": {"mode": "copy"},
    "weighting": {"anchor_weighting": "dwelling"},
    "both": {"mode": "copy", "anchor_weighting": "dwelling"},
}
# (path of the mapping that receives the key, key, value). The last four sit in free-form maps that the engine's own
# strict key check does not inspect.
EXTENDS: dict[str, tuple[tuple[str, ...], str, Any]] = {
    "top": ((), "extends", "other.yaml"),
    "top-list": ((), "extends", ["../../etc/passwd"]),
    "top-empty": ((), "extends", None),
    "top-case": ((), "Extends", "other.yaml"),
    "top-space": ((), " EXTENDS ", "other.yaml"),
    "in-section": (("ensemble",), "extends", "other.yaml"),
    "in-multifamily": (("multifamily",), "extends", "other.yaml"),
    "in-weights": (("feasibility", "soft", "weights"), "extends", "other.yaml"),
    "in-weights-case": (("feasibility", "soft", "weights"), "ExTends", "other.yaml"),
    "in-benchmarks": (("validation", "benchmarks"), "extends", {"a": "other.yaml"}),
    "in-benchmarks-list": (("validation", "benchmarks"), "x", [{"extends": "other.yaml"}]),
}

mf_refused = pytest.mark.parametrize("section", REFUSED_MF.values(), ids=REFUSED_MF.keys())
extends_refused = pytest.mark.parametrize("where", EXTENDS.values(), ids=EXTENDS.keys())


@pytest.fixture
def http_settings(tmp_path, synthetic_dataset, tiny_config, monkeypatch):
    s = make_settings(tmp_path, synthetic_dataset, tiny_config)
    monkeypatch.setattr(worker, "_settings_override", s)
    return s


@pytest.fixture
def api(http_settings):
    app = create_app(http_settings)
    app.state.enqueued = []
    app.state.enqueue = lambda run_id: app.state.enqueued.append(str(run_id))
    with TestClient(app) as c:
        yield c


@pytest.fixture
def engine_calls(monkeypatch):
    calls: list[Any] = []

    def fake(config, **_: Any):
        calls.append(config)
        raise RuntimeError("stub engine")

    monkeypatch.setattr(worker, "run_scenario", fake)
    return calls


def _with_mf(tiny_config: dict[str, Any], section: Any) -> dict[str, Any]:
    return {**client_config(tiny_config), "multifamily": copy.deepcopy(section)}


def _with_extends(tiny_config: dict[str, Any], where: tuple[tuple[str, ...], str, Any]) -> dict[str, Any]:
    path, key, value = where
    cfg = client_config(tiny_config)
    node = cfg
    for part in path:
        node = node.setdefault(part, {})
    node[key] = copy.deepcopy(value)
    return cfg


def _assert_no_run(api: TestClient) -> None:
    with api.app.state.session_factory() as s:
        assert s.query(Run).count() == 0
    assert api.app.state.enqueued == []


# --- POST /runs and POST /exposed-attributes/preview (every role that may send a config) ----------------------------


@pytest.mark.parametrize("path", ["/api/v1/runs", "/api/v1/exposed-attributes/preview"])
@mf_refused
def test_http_refuses_multifamily(api, tiny_config, path, section):
    r = api.post(path, headers=bearer("admin"), json={"config": _with_mf(tiny_config, section)})
    assert r.status_code == 422, r.text
    assert MF_MESSAGE in r.json()["detail"] and COLUMN not in r.text
    _assert_no_run(api)


def test_client_role_is_refused_too(api, tiny_config):
    r = api.post(
        "/api/v1/runs", headers=bearer("alice"), json={"config": _with_mf(tiny_config, REFUSED_MF["sampled-full"])}
    )
    assert r.status_code == 422 and MF_MESSAGE in r.json()["detail"]


@pytest.mark.parametrize("path", ["/api/v1/runs", "/api/v1/exposed-attributes/preview"])
def test_http_refuses_an_oddly_cased_section_name(api, tiny_config, path):
    cfg = {**client_config(tiny_config), "MultiFamily": {"mode": "sampled"}}
    r = api.post(path, headers=bearer("admin"), json={"config": cfg})
    assert r.status_code == 422 and "MultiFamily" in r.json()["detail"]
    _assert_no_run(api)


@pytest.mark.parametrize("path", ["/api/v1/runs", "/api/v1/exposed-attributes/preview"])
@pytest.mark.parametrize("section", ALLOWED_MF.values(), ids=ALLOWED_MF.keys())
def test_http_accepts_the_default_multifamily_section(api, tiny_config, path, section):
    r = api.post(path, headers=bearer("admin"), json={"config": _with_mf(tiny_config, section)})
    assert r.status_code == (202 if path.endswith("runs") else 200), r.text


@pytest.mark.parametrize("path", ["/api/v1/runs", "/api/v1/exposed-attributes/preview"])
@extends_refused
def test_http_refuses_extends(api, tiny_config, path, where):
    r = api.post(path, headers=bearer("admin"), json={"config": _with_extends(tiny_config, where)})
    assert r.status_code == 422, r.text
    assert "'extends' is not accepted" in r.json()["detail"]
    _assert_no_run(api)


@pytest.mark.parametrize("extra", [{"multifamily": {"mode": "sampled"}}, {"extends": "other.yaml"}])
def test_composition_input_has_no_such_fields(api, extra):
    comp = {"name": "x", "total_buildings": 4, "max_runs": 2,
            "building_types": [{"building_type": "mf_small", "fixed_count": 4}]}  # fmt: skip
    assert api.post("/api/v1/runs", headers=bearer("alice"), json={"composition": comp}).status_code == 202
    r = api.post("/api/v1/runs", headers=bearer("alice"), json={"composition": {**comp, **extra}})
    assert r.status_code == 422


def test_engine_default_is_still_the_cheap_mode():
    """The guard lets an absent section through, so the engine default must stay the mode the guard allows."""
    assert (MultifamilyConfig().mode, MultifamilyConfig().anchor_weighting) == ("copy", "dwelling")


# --- stored demo compositions (`composition_id`) ----------------------------------------------------------------------


def _start_with_demo(tmp_path, synthetic_dataset, tiny_config, cfg: dict[str, Any]) -> None:
    demo = tmp_path / "demo-bad.yaml"
    demo.write_text(yaml.safe_dump({"compositions": {"bad": cfg}}))
    s = make_settings(tmp_path, synthetic_dataset, tiny_config, demo_compositions_file=demo)
    with TestClient(create_app(s)):
        pass


@mf_refused
def test_demo_composition_with_multifamily_stops_startup(tmp_path, synthetic_dataset, tiny_config, section):
    with pytest.raises(ConfigurationError, match=MF_MESSAGE):
        _start_with_demo(tmp_path, synthetic_dataset, tiny_config, _with_mf(tiny_config, section))


@extends_refused
def test_demo_composition_with_extends_stops_startup(tmp_path, synthetic_dataset, tiny_config, where):
    with pytest.raises(ConfigurationError, match="'extends' is not accepted"):
        _start_with_demo(tmp_path, synthetic_dataset, tiny_config, _with_extends(tiny_config, where))


# --- the service that stores a run, and the worker --------------------------------------------------------------------


def test_create_run_service_refuses_both(session, tiny_config):
    with pytest.raises(ValueError, match=MF_MESSAGE):
        svc.create_run(session, _with_mf(tiny_config, {"mode": "sampled"}))
    with pytest.raises(ValueError, match="'extends' is not accepted"):
        svc.create_run(session, _with_extends(tiny_config, EXTENDS["in-weights"]))
    assert session.query(Run).count() == 0


def _run_old_row(api: TestClient, cfg: dict[str, Any]) -> dict[str, Any]:
    """A row stored before the guard existed (`validate=False` skips it), executed by the worker."""
    cfg["data"] = svc.server_side_data_section(api.app.state.settings)
    with api.app.state.session_factory() as s:
        rid: uuid.UUID = svc.create_run(s, cfg, validate=False, trusted_data_paths=True, owner="alice").id
    worker.execute_run(rid, api.app.state.session_factory)
    return api.get(f"/api/v1/runs/{rid}", headers=bearer("alice")).json()


@mf_refused
def test_worker_refuses_a_stored_multifamily_section(api, tiny_config, engine_calls, section):
    d = _run_old_row(api, _with_mf(tiny_config, section))
    assert d["status"] == "failed" and MF_MESSAGE in d["error_message"]
    assert engine_calls == []


@extends_refused
def test_worker_refuses_a_stored_extends(api, tiny_config, engine_calls, where):
    d = _run_old_row(api, _with_extends(tiny_config, where))
    assert d["status"] == "failed" and "'extends' is not accepted" in d["error_message"]
    assert engine_calls == []


@pytest.mark.parametrize("section", ALLOWED_MF.values(), ids=ALLOWED_MF.keys())
def test_worker_still_runs_the_default_section(api, tiny_config, engine_calls, section):
    _run_old_row(api, _with_mf(tiny_config, section))
    assert len(engine_calls) == 1
