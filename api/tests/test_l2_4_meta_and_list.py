"""L2-4 S2 (a short neighbourhood description on every runs-list item, built by the server) and S3 (`GET /meta`)."""

from __future__ import annotations

import uuid

import pytest
from fastapi.testclient import TestClient
from microgrid import __version__ as ENGINE_VERSION  # noqa: N812
from microgrid.community_load.registry import default_registry
from sqlalchemy import update

from microgrid_api import __version__
from microgrid_api.db.models import Run
from microgrid_api.main import create_app
from microgrid_api.services.csv_export import ACCURACY_CAVEAT
from microgrid_api.services.neighbourhood import MAX_NAME, describe

from .http_support import bearer, client_config, make_settings


@pytest.fixture
def api(tmp_path, synthetic_dataset, tiny_config):
    app = create_app(make_settings(tmp_path, synthetic_dataset, tiny_config))
    app.state.enqueue = lambda run_id: None
    with TestClient(app) as c:
        yield c


# --- S3: /meta ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("who", ["admin", "alice", "demo"])
def test_meta_for_every_signed_in_role(api, who):
    r = api.get("/api/v1/meta", headers=bearer(who))
    assert r.status_code == 200
    assert r.json() == {
        "accuracy_caveat": ACCURACY_CAVEAT,
        "api_version": __version__,
        "engine_version": ENGINE_VERSION,
    }


def test_meta_needs_sign_in(api):
    assert api.get("/api/v1/meta").status_code == 401


# --- S2: neighbourhood on the runs list --------------------------------------------------------------------------

REG = default_registry()


def _label(key):
    return REG.get(key).label


def _composition_body():
    return {
        "composition": {
            "name": "  Corner‮block\n east  ",  # the API refuses control/bidi characters in names
            "total_buildings": 6,
            "building_types": [
                {"building_type": "mf_small", "fixed_count": 2},
                {"building_type": "mf_mid", "min_fraction": 0.25, "max_fraction": 0.75},
                {"building_type": "commercial_private", "min_fraction": 0.25, "max_fraction": 0.75},
            ],
            "max_runs": 3,
        }
    }


def test_list_items_carry_a_server_built_neighbourhood(api):
    body = _composition_body()
    body["composition"]["name"] = "Corner block east"
    r = api.post("/api/v1/runs", headers=bearer("alice"), json=body)
    assert r.status_code == 202, r.text
    items = api.get("/api/v1/runs", headers=bearer("alice")).json()["items"]
    n = items[0]["neighbourhood"]
    assert n["name"] == "Corner block east" and n["total_buildings"] == 6
    types = {t["building_type"]: t for t in n["building_types"]}
    assert types["mf_small"] == {
        "building_type": "mf_small", "label": _label("mf_small"), "fixed_count": 2,
        "min_fraction": None, "max_fraction": None,
    }  # fmt: skip
    assert types["mf_mid"]["fixed_count"] is None
    assert (types["mf_mid"]["min_fraction"], types["mf_mid"]["max_fraction"]) == (0.25, 0.75)
    summary = n["summary"]
    assert summary.startswith("Corner block east: 6 buildings")
    assert f"{_label('mf_small')} 2" in summary and f"{_label('mf_mid')} 25–75%" in summary
    assert _label("commercial_private") in summary


def test_raw_config_categories_never_show_client_free_text(api, tiny_config):
    cfg = client_config(tiny_config)
    cfg["scenario"]["name"] = "x" * 500 + "‮\x00evil"
    cats = cfg["composition"]["categories"]
    cats["<script>alert(1)</script>"] = cats.pop("mf_mid")
    cfg["archetype_filters"]["resstock"]["<script>alert(1)</script>"] = cfg["archetype_filters"]["resstock"].pop(
        "mf_mid"
    )
    r = api.post("/api/v1/runs", headers=bearer("alice"), json={"config": cfg})
    assert r.status_code == 202, r.text
    n = api.get("/api/v1/runs", headers=bearer("alice")).json()["items"][0]["neighbourhood"]
    text = repr(n)
    assert "<script>" not in text and "‮" not in text and "\x00" not in text
    assert len(n["name"]) <= MAX_NAME
    labels = {t["label"] for t in n["building_types"]}
    assert _label("mf_small") in labels and "Other ResStock building type" in labels
    other = next(t for t in n["building_types"] if t["label"] == "Other ResStock building type")
    assert other["building_type"] is None


def test_a_registry_key_with_the_wrong_source_is_not_given_that_label():
    snap = {
        "scenario": {"name": "s"},
        "composition": {
            "total_buildings": 3,
            "categories": {"mf_small": {"source": "comstock", "fixed_count": 3}},
        },
    }
    n = describe(snap, REG)
    assert n is not None
    assert n.building_types[0].building_type is None and n.building_types[0].label == "Other ComStock building type"


@pytest.mark.parametrize(
    "snap",
    [{}, {"composition": "nope"}, {"composition": {"categories": []}}, {"composition": {"total_buildings": "x"}}],
)
def test_odd_or_old_snapshots_never_break_the_list(snap):
    n = describe(snap, REG)
    assert n is None or isinstance(n.summary, str)


def test_old_row_with_an_odd_snapshot_still_lists(api, tiny_config):
    rid = api.post("/api/v1/runs", headers=bearer("alice"), json={"config": client_config(tiny_config)}).json()["id"]
    with api.app.state.session_factory() as s:
        s.execute(update(Run).where(Run.id == uuid.UUID(rid)).values(composition_snapshot={"composition": 7}))
        s.commit()
    r = api.get("/api/v1/runs", headers=bearer("alice"))
    assert r.status_code == 200 and r.json()["items"][0]["neighbourhood"] is None


def test_summary_is_short_with_many_types():
    cats = {t.key: {"source": t.source, "min_fraction": 0.0, "max_fraction": 1.0} for t in REG.types}
    n = describe({"scenario": {"name": "big"}, "composition": {"total_buildings": 100, "categories": cats}}, REG)
    assert n is not None and len(n.summary) <= 240
    if len(cats) > 4:
        assert "more" in n.summary


def test_create_and_cancel_responses_are_unchanged(api, tiny_config):
    """Only the list items gain the field; the smoke script's sed parsing of POST /runs keeps working."""
    r = api.post("/api/v1/runs", headers=bearer("alice"), json={"config": client_config(tiny_config)})
    assert "neighbourhood" not in r.json()
