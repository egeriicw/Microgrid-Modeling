"""Story L1-5 (FR-WEB-4): CSV download of hourly and 15-minute profiles with a metadata header.

Categories: contract and headers; exact values (repr round trip); 15-minute file without per-type columns; access
rules (owner, admin, demo, others); unavailable runs and safe failures (no server paths); hostile text in the header;
streaming; gzip on JSON but never on the server-sent events stream.
"""

from __future__ import annotations

import asyncio
import csv
import gzip
import io
import json
import uuid
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from microgrid_api import __version__
from microgrid_api.db.models import Run, RunEvent, RunStatus
from microgrid_api.main import create_app
from microgrid_api.services import csv_export

from .http_support import bearer, client_config, make_settings

AWKWARD = [
    0.1 + 0.2,
    1e-17,
    123456.78901234568,
    2.0,
    5e-324,
    1.7976931348623157e300,
    0.30000000000000004,
]  # products stay finite


def _vals(n: int, k: int) -> list[float]:
    return [AWKWARD[(i + k) % len(AWKWARD)] * (1 + k) + i / 3 for i in range(n)]


def _env(n: int, k: int) -> dict[str, list[float]]:
    return {f"{s}_kw": _vals(n, k + j) for j, s in enumerate(("mean", "p10", "p50", "p90"))}


def make_doc(n_h: int = 3, n_q: int | None = 12, types: tuple[str, ...] = ("mf_small", "office")) -> dict[str, Any]:
    env: dict[str, Any] = {"hourly": {g: _env(n_h, i) for i, g in enumerate(("total", "residential", "commercial"))}}
    env["15min"] = (
        None if n_q is None else {g: _env(n_q, 10 + i) for i, g in enumerate(("total", "residential", "commercial"))}
    )
    return {
        "schema_version": "1.1",
        "engine_version": "7.7.7",
        "seeds": {"composition_seed": 11, "archetype_seed": 22, "perturbation_seed": 33},
        "config_snapshot": {"data": {"resstock_chars_file": "/secret/server/path/chars.parquet"}},
        "datasets": {
            "resstock": {"dataset_id": "resstock:2025r1:amy2018:baseline:DC", "load_basis": "site"},
            "comstock": {"dataset_id": "comstock:2025r3:amy2018:baseline:DC", "load_basis": "site"},
        },
        "metrics": [],
        "converged": True,
        "n_attempted": 7,
        "n_rejected": 1,
        "convergence": {"rule": "legacy_window", "converged": True, "checks": []},
        "results": {
            "schema_version": "1.1",
            "units": {"power": "kW", "energy": "kWh", "temperature": "degC"},
            "n_runs": 6,
            "percentiles": [10, 50, 90],
            "time": {
                "hourly": {"start": "2018-01-01T00:00:00", "step_minutes": 60, "count": n_h},
                "15min": None if n_q is None else {"start": "2018-01-01T00:00:00", "step_minutes": 15, "count": n_q},
            },
            "envelopes": env,
            "by_building_type": {
                t: {"source": "resstock", "mean_annual_energy_kwh": 1.0, "hourly": _env(n_h, 20 + i)}
                for i, t in enumerate(types)
            },
            "temperature": {
                "available": True,
                "units": "degC",
                "hourly": [-3.25 + i * 0.1 for i in range(n_h)],
                "15min": None if n_q is None else [-3.25 + i * 0.01 for i in range(n_q)],
            },
        },
    }


@pytest.fixture
def http_settings(tmp_path, synthetic_dataset, tiny_config):
    return make_settings(tmp_path, synthetic_dataset, tiny_config)


@pytest.fixture
def api(http_settings):
    app = create_app(http_settings)
    app.state.enqueue = lambda run_id: None
    with TestClient(app, raise_server_exceptions=False) as c:
        yield c


def _post(api, cfg, who="alice"):
    r = api.post("/api/v1/runs", headers=bearer(who), json={"config": cfg})
    assert r.status_code == 202, r.text
    return r.json()["id"]


def _finish(api, rid, doc: Any = None, *, raw: str | None = None, status: str = RunStatus.succeeded.value) -> Path:
    with api.app.state.session_factory() as s:
        row = s.get(Run, uuid.UUID(rid))
        base = Path(row.composition_snapshot["output"]["base_dir"])
        row.status = status
        s.commit()
    base.mkdir(parents=True, exist_ok=True)
    if raw is not None:
        (base / "results.json").write_text(raw)
    elif doc is not None:
        (base / "results.json").write_text(json.dumps(doc))
    return base


def _dl(api, rid, resolution="hourly", who="alice", **kw):
    params = {} if resolution is None else {"resolution": resolution}
    return api.get(f"/api/v1/runs/{rid}/download", params=params, headers=bearer(who) if who else {}, **kw)


def _parse(text: str) -> tuple[dict[str, str], list[str], list[list[str]]]:
    lines = text.split("\r\n")
    assert lines[-1] == ""  # ends with a line break
    meta: dict[str, str] = {}
    i = 0
    while lines[i].startswith("#"):
        key, _, value = lines[i][2:].partition(": ")
        meta[key] = value
        i += 1
    rows = list(csv.reader(io.StringIO("\r\n".join(lines[i:]))))
    return meta, rows[0], rows[1:]


# ---- contract ---------------------------------------------------------------------------------------------------


def test_hourly_contract_headers_and_metadata(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc())
    r = _dl(api, rid)
    assert r.status_code == 200, r.text
    assert r.headers["content-type"] == "text/csv; charset=utf-8"
    assert r.headers["content-disposition"] == f'attachment; filename="run-{rid}-hourly.csv"'
    assert r.headers["cache-control"] == "no-store"
    meta, header, rows = _parse(r.text)
    assert meta["run_id"] == rid
    assert meta["resolution"].startswith("hourly")
    assert meta["engine_version"] == "7.7.7"
    assert meta["results_schema_version"] == "1.1"
    assert meta["api_version"] == __version__
    assert meta["seeds"] == "composition_seed=11; archetype_seed=22; perturbation_seed=33"
    assert meta["total_buildings"] == "4"
    assert "mf_small (resstock): fraction 0.5 to 1.0" in meta["composition"]
    assert meta["runs_attempted"] == "7" and meta["runs_rejected"] == "1" and meta["runs_accepted"] == "6"
    assert meta["converged"] == "true (rule: legacy_window)"
    assert meta["dataset_resstock"] == "resstock:2025r1:amy2018:baseline:DC (load basis: site)"
    assert meta["weather_year"] == "2018 actual weather year (AMY2018)"
    assert "kW" in meta["units"] and "interval-average" in meta["units"]
    assert meta["time_zone"] == "not stated (time stamps carry no offset)"
    assert "as in source data" in meta["time_stamp_convention"]
    assert meta["caveat"] == csv_export.ACCURACY_CAVEAT
    assert meta["generated_at"].endswith("+00:00")
    assert "data_file_resstock_characteristics" in meta
    assert "/" not in meta["data_file_resstock_characteristics"]
    expected = ["timestamp"]
    for group in ("total", "residential", "commercial", "mf_small", "office"):
        expected += [f"{group}_{s}_kw" for s in ("mean", "p10", "p50", "p90")]
    assert header == [*expected, "temperature_degc"]
    assert [row[0] for row in rows] == ["2018-01-01T00:00:00", "2018-01-01T01:00:00", "2018-01-01T02:00:00"]
    assert "/secret/server/path" not in r.text


def test_every_number_equals_the_document_at_full_precision(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc(n_h=5, n_q=20)
    _finish(api, rid, doc)
    res = doc["results"]
    for resolution in ("hourly", "15min"):
        _, header, rows = _parse(_dl(api, rid, resolution).text)
        assert len(rows) == res["time"][resolution]["count"]
        for col_index, name in enumerate(header[1:], start=1):
            if name == "temperature_degc":
                expected = res["temperature"][resolution]
            else:
                group, stat, _ = name.rsplit("_", 2)
                block = res["envelopes"][resolution].get(group) or res["by_building_type"][group]["hourly"]
                expected = block[f"{stat}_kw"]
            got = [row[col_index] for row in rows]
            assert [float(x) for x in got] == expected  # exact equality, no tolerance
            assert got == [repr(x) for x in expected]  # the formatting rule: repr (shortest round trip)


def test_15min_leaves_out_per_type_columns_and_says_so(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc())
    r = _dl(api, rid, "15min")
    assert r.status_code == 200
    assert r.headers["content-disposition"] == f'attachment; filename="run-{rid}-15min.csv"'
    meta, header, rows = _parse(r.text)
    assert "hourly resolution only" in meta["per_building_type"]
    assert not any(h.startswith(("mf_small", "office")) for h in header)
    assert len(header) == 1 + 12 + 1 and len(rows) == 12
    assert rows[1][0] == "2018-01-01T00:15:00"


def test_no_temperature_column_when_not_available(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc()
    doc["results"]["temperature"] = {"available": False, "reason": "no source declared", "hourly": None}
    _finish(api, rid, doc)
    meta, header, rows = _parse(_dl(api, rid).text)
    assert "temperature_degc" not in header and all(len(row) == len(header) for row in rows)
    assert "no source declared" in meta["temperature"]


def test_weather_year_not_invented_without_dataset_ids(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc()
    doc["datasets"] = {}
    _finish(api, rid, doc)
    meta, _, _ = _parse(_dl(api, rid).text)
    assert "AMY2018" not in meta["weather_year"] and "not recorded" in meta["weather_year"]


def test_default_resolution_is_hourly_and_unknown_is_422(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc())
    assert _parse(_dl(api, rid, None).text)[0]["resolution"].startswith("hourly")
    for bad in ("daily", "HOURLY", "15", ""):
        r = _dl(api, rid, bad)
        assert r.status_code == 422, bad
        assert "'hourly' or '15min'" in r.text


def test_15min_missing_in_document_is_404(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc(n_q=None))
    r = _dl(api, rid, "15min")
    assert r.status_code == 404 and "15-minute" in r.json()["detail"]
    assert _dl(api, rid).status_code == 200


# ---- access -----------------------------------------------------------------------------------------------------


def test_access_owner_admin_others_and_unauthenticated(api, tiny_config):
    rid = _post(api, client_config(tiny_config), who="bob")
    _finish(api, rid, make_doc())
    assert _dl(api, rid, who="bob").status_code == 200
    assert _dl(api, rid, who="admin").status_code == 200
    other = _dl(api, rid, who="alice")
    assert other.status_code == 404 and other.json()["detail"] == "run not found"
    assert _dl(api, rid, who=None).status_code == 401
    assert _dl(api, str(uuid.uuid4())).status_code == 404


def test_demo_downloads_its_own_run_only(api, tiny_config):
    r = api.post("/api/v1/runs", headers=bearer("demo"), json={"composition_id": "small-mixed"})
    assert r.status_code == 202, r.text
    rid = r.json()["id"]
    _finish(api, rid, make_doc())
    assert _dl(api, rid, who="demo").status_code == 200
    other = _post(api, client_config(tiny_config))
    _finish(api, other, make_doc())
    assert _dl(api, other, who="demo").status_code == 404


# ---- unavailable runs and safe failures -------------------------------------------------------------------------


@pytest.mark.parametrize("status", ["queued", "running", "failed", "cancelled"])
def test_unfinished_failed_cancelled_are_404_like_results(api, tiny_config, status):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc(), status=status)
    r = _dl(api, rid)
    assert r.status_code == 404 and r.json()["detail"] == "results not available"
    assert api.get(f"/api/v1/runs/{rid}/results", headers=bearer("alice")).status_code == 404


@pytest.mark.parametrize(
    "raw",
    [
        "{not json",
        "[1, 2]",
        json.dumps({"results": None}),
        json.dumps({"results": {"time": {"hourly": {"start": "x", "step_minutes": 60, "count": 1}}}}),
    ],
)
def test_malformed_file_is_the_same_safe_404(api, tiny_config, http_settings, raw):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, raw=raw)
    r = _dl(api, rid)
    assert r.status_code == 404 and r.json()["detail"] == "results not available"
    assert str(http_settings.output_dir) not in r.text


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d["results"]["envelopes"]["hourly"]["total"]["mean_kw"].pop(),  # length mismatch
        lambda d: d["results"]["envelopes"]["hourly"]["total"].pop("p90_kw"),
        lambda d: d["results"]["envelopes"]["hourly"]["total"]["p10_kw"].__setitem__(0, "1.0"),  # string
        lambda d: d["results"]["envelopes"]["hourly"]["total"]["p10_kw"].__setitem__(0, True),  # bool
        lambda d: d["results"]["by_building_type"]["office"]["hourly"]["mean_kw"].append(1.0),
        lambda d: d["results"]["temperature"]["hourly"].pop(),
        lambda d: d["results"]["time"]["hourly"].__setitem__("step_minutes", 0),
        lambda d: d["results"]["time"]["hourly"].__setitem__("start", "not a time"),
    ],
)
def test_malformed_shape_is_404_before_any_byte_is_sent(api, tiny_config, mutate):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc()
    mutate(doc)
    _finish(api, rid, doc)
    r = _dl(api, rid)
    assert r.status_code == 404 and r.json()["detail"] == "results not available"


def test_no_feasible_runs_is_404_with_reason(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc()
    doc["results"].update({"n_runs": 0, "time": None, "envelopes": None, "by_building_type": {}})
    _finish(api, rid, doc)
    r = _dl(api, rid)
    assert r.status_code == 404 and "no feasible" in r.json()["detail"]


def test_missing_file_and_path_outside_output_root(api, tiny_config, tmp_path):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, None)
    assert _dl(api, rid).json()["detail"] == "results not available"
    evil = tmp_path / "evil"
    evil.mkdir()
    (evil / "results.json").write_text(json.dumps(make_doc()))
    with api.app.state.session_factory() as s:
        row = s.get(Run, uuid.UUID(rid))
        row.composition_snapshot = {**row.composition_snapshot, "output": {"base_dir": str(evil)}}
        s.commit()
    r = _dl(api, rid)
    assert r.status_code == 404 and str(tmp_path) not in r.text


def test_symlinked_results_file_escaping_the_root_is_refused(api, tiny_config, tmp_path):
    rid = _post(api, client_config(tiny_config))
    base = _finish(api, rid, None)
    outside = tmp_path / "outside.json"
    outside.write_text(json.dumps(make_doc()))
    (base / "results.json").symlink_to(outside)
    assert _dl(api, rid).status_code == 404


# ---- hostile text -----------------------------------------------------------------------------------------------

HOSTILE = 'evil\r\n=HYPERLINK("http://x","y"),+1;-2\t@SUM(A1) \x00\x85'


def test_hostile_names_cannot_break_lines_or_become_formulas(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc(types=(HOSTILE, "=cmd|' /C calc'!A0"))
    _finish(api, rid, doc)
    with api.app.state.session_factory() as s:
        row = s.get(Run, uuid.UUID(rid))
        snap = dict(row.composition_snapshot)
        snap["scenario"] = {"name": HOSTILE}
        comp = dict(snap["composition"])
        comp["categories"] = {HOSTILE: {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"}}
        snap["composition"] = comp
        row.composition_snapshot = snap
        s.commit()
    r = _dl(api, rid)
    assert r.status_code == 200, r.text
    text = r.text
    for bad in ("\n=", "\r=", " ", "\x00", "\x85", "\t"):
        assert bad not in text
    lines = text.split("\r\n")[:-1]
    assert all("\r" not in line and "\n" not in line for line in lines)
    n_meta = sum(1 for line in lines if line.startswith("#"))
    meta, header, rows = _parse(text)
    assert n_meta == len(meta)  # no comment line was split
    assert len(rows) == 3 and all(len(row) == len(header) for row in rows)
    # As a spreadsheet would split them (comma or semicolon locale), no cell starts with a formula character.
    for line in lines[: n_meta + 1]:
        for sep in (",", ";"):
            for cell in line.split(sep):
                assert cell.strip().strip('"').lstrip()[:1] not in ("=", "+", "-", "@"), (line, cell)
    for cell in header:  # as a CSV reader unquotes them
        assert cell.lstrip()[:1] not in ("=", "+", "-", "@"), cell


def test_neutralise_rules():
    assert csv_export.neutralise("=1+1") == "'=1+1"
    assert csv_export.neutralise("a, -2; @x") == "a, '-2; '@x"
    assert csv_export.neutralise("mf-small") == "mf-small"
    assert csv_export.clean_text('a\r\nb c\x7f"d') == "a  b c 'd"


# ---- streaming and compression ----------------------------------------------------------------------------------


def _asgi_get(app, path: str, headers: list[tuple[bytes, bytes]]) -> list[dict[str, Any]]:
    sent: list[dict[str, Any]] = []
    done = False

    async def receive():
        nonlocal done
        if not done:
            done = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.sleep(3600)
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message)

    path_only, _, query = path.partition("?")
    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET", "scheme": "http",
        "path": path_only, "raw_path": path_only.encode(), "query_string": query.encode(), "headers": headers,
        "client": ("test", 1), "server": ("test", 80), "root_path": "",
    }  # fmt: skip
    asyncio.run(app(scope, receive, send))
    return sent


def test_csv_is_streamed_in_several_chunks(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc(n_h=2000, n_q=None))
    auth = (b"authorization", bearer("alice")["Authorization"].encode())
    sent = _asgi_get(api.app, f"/api/v1/runs/{rid}/download?resolution=hourly", [auth])
    bodies = [m for m in sent if m["type"] == "http.response.body" and m.get("body")]
    assert len(bodies) > 2
    text = b"".join(m["body"] for m in bodies).decode()
    assert len(_parse(text)[2]) == 2000


def test_results_json_and_csv_are_gzipped_on_request(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc(n_h=400))
    for path in (f"/api/v1/runs/{rid}/results", f"/api/v1/runs/{rid}/download"):
        r = api.get(path, headers={**bearer("alice"), "Accept-Encoding": "gzip"})
        assert r.status_code == 200 and r.headers.get("content-encoding") == "gzip", path
        assert r.headers["cache-control"] == "no-store"
    # The raw bytes on the wire are gzip and decode to the same document.
    auth = (b"authorization", bearer("alice")["Authorization"].encode())
    sent = _asgi_get(api.app, f"/api/v1/runs/{rid}/results", [auth, (b"accept-encoding", b"gzip")])
    wire = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    assert json.loads(gzip.decompress(wire))["results"]["n_runs"] == 6
    plain = api.get(f"/api/v1/runs/{rid}/results", headers={**bearer("alice"), "Accept-Encoding": "identity"})
    assert "content-encoding" not in plain.headers


def test_events_stream_is_not_gzipped_and_not_buffered(api, tiny_config):
    """The first progress event reaches the client while the run is still going (no compression buffer)."""
    rid = _post(api, client_config(tiny_config))
    factory = api.app.state.session_factory
    with factory() as s:
        s.add(RunEvent(run_id=uuid.UUID(rid), stage="started", message="hello", payload={}))
        s.commit()
    auth = (b"authorization", bearer("alice")["Authorization"].encode())
    sent: list[dict[str, Any]] = []
    first_event = asyncio.Event()

    async def scenario() -> None:
        async def receive():
            if not hasattr(receive, "done"):
                receive.done = True  # type: ignore[attr-defined]
                return {"type": "http.request", "body": b"", "more_body": False}
            await asyncio.sleep(3600)
            return {"type": "http.disconnect"}

        async def send(message):
            sent.append(message)
            if message["type"] == "http.response.body" and b"event: progress" in message.get("body", b""):
                first_event.set()

        scope = {
            "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET", "scheme": "http",
            "path": f"/api/v1/runs/{rid}/events", "raw_path": b"", "query_string": b"",
            "headers": [auth, (b"accept-encoding", b"gzip")], "client": ("t", 1), "server": ("t", 80),
            "root_path": "",
        }  # fmt: skip
        task = asyncio.create_task(api.app(scope, receive, send))
        await asyncio.wait_for(first_event.wait(), timeout=10)
        with factory() as s:  # the run is still queued when the event arrived; now end it
            assert s.get(Run, uuid.UUID(rid)).status == "queued"
            s.get(Run, uuid.UUID(rid)).status = RunStatus.cancelled.value
            s.commit()
        await asyncio.wait_for(task, timeout=10)

    asyncio.run(scenario())
    start = next(m for m in sent if m["type"] == "http.response.start")
    headers = {k.decode().lower(): v.decode() for k, v in start["headers"]}
    assert "content-encoding" not in headers
    assert headers["content-type"].startswith("text/event-stream")
    body = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    assert b"event: progress" in body and b"cancelled" in body


def test_openapi_documents_the_download(api):
    spec = api.get("/api/v1/openapi.json").json()
    op = spec["paths"]["/api/v1/runs/{run_id}/download"]["get"]
    assert "text/csv" in op["responses"]["200"]["content"]
    param = next(p for p in op["parameters"] if p["name"] == "resolution")
    assert param["schema"]["enum"] == ["hourly", "15min"] or param["schema"].get("default") == "hourly"


# ---- fix pass (QA items 1 to 8) ---------------------------------------------------------------------------------


def test_missing_values_say_not_recorded_never_none(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc()
    for key in ("n_attempted", "n_rejected", "engine_version"):
        doc.pop(key)
    doc["datasets"] = {"resstock": {"dataset_id": None}}
    _finish(api, rid, doc)
    with api.app.state.session_factory() as s:
        row = s.get(Run, uuid.UUID(rid))
        snap = dict(row.composition_snapshot)
        snap["data"] = {}  # no data file names recorded
        comp = dict(snap["composition"])
        comp["categories"] = {"mf_small": {"source": "resstock"}}  # no fractions
        snap["composition"] = comp
        row.composition_snapshot = snap
        s.commit()
    r = _dl(api, rid)
    assert r.status_code == 200
    meta, _, _ = _parse(r.text)
    assert "None" not in "\n".join(meta.values())
    assert meta["runs_attempted"] == "not recorded" and meta["engine_version"] == "not recorded"
    assert meta["data_file_resstock_characteristics"] == "not recorded"
    assert meta["dataset_resstock"] == "not recorded (load basis: not recorded)"
    assert "fraction not recorded to not recorded" in meta["composition"]


def test_metadata_keys_from_the_document_are_cleaned(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc()
    doc["datasets"] = {"x: y\r\n# fake: 1,=cmd‮": {"dataset_id": "a", "load_basis": "b"}}
    _finish(api, rid, doc)
    r = _dl(api, rid)
    meta, _, _ = _parse(r.text)
    assert "fake" not in meta and "‮" not in r.text
    keys = [k for k in meta if k.startswith("dataset_")]
    assert keys == ["dataset_x__y____fake__1__cmd"]  # only letters, digits and _ . - survive in a key


def test_type_names_that_would_collide_are_renamed_and_listed(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc(types=("total", "type_total", "a\nb", "a b")))
    meta, header, _ = _parse(_dl(api, rid).text)
    assert len(header) == len(set(header))
    per_type = [h for h in header if h.endswith("_mean_kw")][3:]
    assert per_type == ["type_total_mean_kw", "type_type_total_mean_kw", "a b_mean_kw", "type_a b_mean_kw"]
    assert "'type_total' = building type 'total'" in meta["renamed_columns"]
    assert "'type_type_total' = building type 'type_total'" in meta["renamed_columns"]


def test_no_renamed_columns_line_when_nothing_collides(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc())
    assert "renamed_columns" not in _parse(_dl(api, rid).text)[0]


def test_non_finite_and_null_are_blank_and_counted(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc()
    doc["results"]["envelopes"]["hourly"]["total"]["mean_kw"] = [None, float("nan"), float("-inf")]
    doc["results"]["temperature"]["hourly"][0] = float("inf")
    _finish(api, rid, doc)
    meta, header, rows = _parse(_dl(api, rid).text)
    col = header.index("total_mean_kw")
    assert [row[col] for row in rows] == ["", "", ""]
    assert rows[0][header.index("temperature_degc")] == ""
    assert meta["blank_cells"] == (
        "1 null and 3 non-finite (NaN or infinity) values in the document are written as empty cells"
    )
    assert "inf" not in "".join(",".join(row) for row in rows)


def test_no_blank_cells_line_when_every_value_is_a_number(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, make_doc())
    assert "blank_cells" not in _parse(_dl(api, rid).text)[0]


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('"start": "2018-01-01T00:00:00", "step_minutes": 60', '"start": "9999-12-31T23:00:00", "step_minutes": 60'),
        ('"step_minutes": 60', '"step_minutes": 10000000000000'),
        ('"step_minutes": 60', '"step_minutes": 1' + "0" * 30),
        ("777.25", "1" + "0" * 5000),  # an integer too long for repr (Python's digit limit)
        ("777.25", "1" + "0" * 400),  # an integer beyond the float range
    ],
)
def test_anything_that_could_fail_mid_stream_is_refused_first(api, tiny_config, old, new):
    rid = _post(api, client_config(tiny_config))
    doc = make_doc()
    doc["results"]["envelopes"]["hourly"]["total"]["mean_kw"][0] = 777.25
    base = _finish(api, rid, None)
    text = json.dumps(doc)
    assert old in text
    (base / "results.json").write_text(text.replace(old, new, 1))
    r = _dl(api, rid)
    assert r.status_code == 404 and r.json()["detail"] == "results not available"


def test_lone_surrogate_in_a_name_cannot_break_encoding(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    base = _finish(api, rid, None)
    text = json.dumps(make_doc(types=("x",))).replace('"x"', '"x\\ud800"')  # valid JSON, lone surrogate
    (base / "results.json").write_text(text)
    r = _dl(api, rid)
    assert r.status_code == 200 and "x�_mean_kw" in r.text


def test_deeply_nested_file_is_the_safe_404(api, tiny_config):
    rid = _post(api, client_config(tiny_config))
    _finish(api, rid, raw='{"results": ' + "[" * 100_000 + "]" * 100_000 + "}")
    for path in ("download", "results"):
        r = api.get(f"/api/v1/runs/{rid}/{path}", headers=bearer("alice"))
        assert r.status_code == 404 and r.json()["detail"] == "results not available", path


def test_clean_text_strips_format_controls_and_surrogates():
    assert csv_export.clean_text("a‮b​c﻿d⁦e") == "abcde"
    assert csv_export.clean_text("x\ud800") == "x�"
