"""Independent QA for story L1-5 (FR-WEB-4): CSV download. Own fixtures; hostile inputs; full-size measurement.

Some tests here are expected to FAIL against the first builder pass; each one names the defect it demonstrates.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import math
import time
import tracemalloc
import uuid
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from microgrid_api import worker
from microgrid_api.db.models import Run, RunStatus
from microgrid_api.main import create_app

from .http_support import bearer, client_config, make_settings

STATS = ("mean", "p10", "p50", "p90")
GROUPS = ("total", "residential", "commercial")
FORMULA = ("=", "+", "-", "@")


def _series(n: int, seed: float) -> dict[str, list[float]]:
    return {f"{s}_kw": [seed + j * 0.001 + i * 1.0000001 for i in range(n)] for j, s in enumerate(STATS)}


def qa_doc(n_h: int = 4, n_q: int | None = 16, types: tuple[str, ...] = ("sfd",), temp: bool = True) -> dict[str, Any]:
    env: dict[str, Any] = {"hourly": {g: _series(n_h, k) for k, g in enumerate(GROUPS)}, "15min": None}
    time_axis: dict[str, Any] = {"hourly": {"start": "2018-01-01T00:00:00", "step_minutes": 60, "count": n_h}}
    time_axis["15min"] = None
    if n_q is not None:
        env["15min"] = {g: _series(n_q, 100 + k) for k, g in enumerate(GROUPS)}
        time_axis["15min"] = {"start": "2018-01-01T00:00:00", "step_minutes": 15, "count": n_q}
    return {
        "schema_version": "1.1",
        "engine_version": "0.qa",
        "seeds": {"composition_seed": 1, "archetype_seed": 2, "perturbation_seed": 3},
        "datasets": {"resstock": {"dataset_id": "resstock:2025r1:amy2018:baseline:DC", "load_basis": "site"}},
        "converged": False,
        "n_attempted": 3,
        "n_rejected": 0,
        "convergence": {"rule": "r"},
        "results": {
            "schema_version": "1.1",
            "units": {"power": "kW"},
            "n_runs": 3,
            "time": time_axis,
            "envelopes": env,
            "by_building_type": {
                t: {"source": "resstock", "hourly": _series(n_h, 50 + i)} for i, t in enumerate(types)
            },
            "temperature": {
                "available": temp,
                "units": "degC",
                "hourly": [1.5] * n_h if temp else None,
                "15min": ([1.5] * n_q if n_q is not None else None) if temp else None,
            },
        },
    }


@pytest.fixture
def qa_settings(tmp_path, synthetic_dataset, tiny_config):
    return make_settings(tmp_path, synthetic_dataset, tiny_config)


@pytest.fixture
def qa_api(qa_settings):
    app = create_app(qa_settings)
    app.state.enqueue = lambda run_id: None
    with TestClient(app, raise_server_exceptions=False) as c:
        yield c


def _new_run(api, tiny_config, who: str = "alice") -> str:
    if who == "demo":
        r = api.post("/api/v1/runs", headers=bearer("demo"), json={"composition_id": "small-mixed"})
    else:
        r = api.post("/api/v1/runs", headers=bearer(who), json={"config": client_config(tiny_config)})
    assert r.status_code == 202, r.text
    return r.json()["id"]


def _set(api, rid: str, doc: Any = None, status: str = "succeeded", raw: bytes | None = None, **snap: Any) -> Path:
    with api.app.state.session_factory() as s:
        row = s.get(Run, uuid.UUID(rid))
        row.status = status
        if snap:
            row.composition_snapshot = {**row.composition_snapshot, **snap}
        base = Path(row.composition_snapshot["output"]["base_dir"])
        s.commit()
    base.mkdir(parents=True, exist_ok=True)
    if raw is not None:
        (base / "results.json").write_bytes(raw)
    elif doc is not None:
        (base / "results.json").write_text(json.dumps(doc))
    return base


def _get(api, rid: str, resolution: str | None = "hourly", who: str | None = "alice", **headers: str):
    params = {} if resolution is None else {"resolution": resolution}
    h = {**(bearer(who) if who else {}), **headers}
    return api.get(f"/api/v1/runs/{rid}/download", params=params, headers=h)


def _split(text: str) -> tuple[list[str], list[str], list[list[str]]]:
    """Comment lines, header row, data rows (comment lines stripped, the rest parsed with the csv module)."""
    lines = text.split("\r\n")
    comments = [ln for ln in lines if ln.startswith("#")]
    body = "\r\n".join(ln for ln in lines if not ln.startswith("#"))
    rows = list(csv.reader(io.StringIO(body)))
    return comments, rows[0], rows[1:]


# ---- role matrix --------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("owner", "caller", "expected"),
    [
        ("alice", "alice", 200),
        ("alice", "admin", 200),
        ("alice", "bob", 404),
        ("alice", "demo", 404),
        ("demo", "demo", 200),
        ("demo", "admin", 200),
        ("demo", "alice", 404),
        ("admin", "admin", 200),
        ("admin", "alice", 404),
        ("alice", None, 401),
    ],
)
def test_qa_role_matrix_matches_results_endpoint(qa_api, tiny_config, owner, caller, expected):
    rid = _new_run(qa_api, tiny_config, owner)
    _set(qa_api, rid, qa_doc())
    r = _get(qa_api, rid, who=caller)
    assert r.status_code == expected
    h = bearer(caller) if caller else {}
    assert qa_api.get(f"/api/v1/runs/{rid}/results", headers=h).status_code == expected
    if expected == 404:  # indistinguishable from an unknown id
        unknown = _get(qa_api, str(uuid.uuid4()), who=caller)
        assert r.json() == unknown.json() and r.headers["cache-control"] == "no-store"


@pytest.mark.parametrize("status", [s.value for s in RunStatus if s.value != "succeeded"])
@pytest.mark.parametrize("resolution", ["hourly", "15min"])
def test_qa_not_succeeded_is_404_even_with_a_file(qa_api, tiny_config, status, resolution):
    rid = _new_run(qa_api, tiny_config)
    _set(qa_api, rid, qa_doc(), status=status)
    r = _get(qa_api, rid, resolution)
    assert r.status_code == 404 and r.json() == {"detail": "results not available"}


# ---- path containment ---------------------------------------------------------------------------------------------


def test_qa_symlinked_run_directory_escaping_root_is_refused(qa_api, qa_settings, tiny_config, tmp_path):
    rid = _new_run(qa_api, tiny_config)
    outside = tmp_path / "outside_dir"
    outside.mkdir()
    (outside / "results.json").write_text(json.dumps(qa_doc()))
    base = _set(qa_api, rid, None)
    base.rmdir()
    base.symlink_to(outside, target_is_directory=True)
    r = _get(qa_api, rid)
    assert r.status_code == 404 and str(tmp_path) not in r.text


def test_qa_dotdot_base_dir_is_refused(qa_api, qa_settings, tiny_config, tmp_path):
    rid = _new_run(qa_api, tiny_config)
    evil = tmp_path / "evil2"
    evil.mkdir()
    (evil / "results.json").write_text(json.dumps(qa_doc()))
    sneaky = str(qa_settings.output_dir.resolve() / ".." / "evil2")
    _set(qa_api, rid, None, output={"base_dir": sneaky})
    assert _get(qa_api, rid).status_code == 404


@pytest.mark.parametrize("raw", [b"", b"\xff\xfe\x00garbage", b"null", b'"text"', b"{}", b'{"results": []}'])
def test_qa_malformed_files_fail_safely(qa_api, qa_settings, tiny_config, raw):
    rid = _new_run(qa_api, tiny_config)
    _set(qa_api, rid, raw=raw)
    r = _get(qa_api, rid)
    assert r.status_code == 404 and str(qa_settings.output_dir) not in r.text


# ---- header injection through every traced user-controlled field ---------------------------------------------------

EVIL = 'x\r\n=1+2\n# fake: line +A1 -B2\x85@C3\x0b\x0c\x1c\x1d\x1e\t=D4;=E5,@F6" ,=G7'


def _evil_everywhere(api, rid: str) -> None:
    doc = qa_doc(types=(EVIL, '=HYPERLINK("http://x")', "-2+3"))
    doc["engine_version"] = EVIL
    doc["schema_version"] = EVIL
    doc["results"]["schema_version"] = EVIL
    doc["seeds"] = {EVIL: EVIL, "s2": "=cmd"}
    doc["datasets"] = {EVIL: {"dataset_id": EVIL, "load_basis": EVIL}, "c": {"dataset_id": "a:b:" + EVIL + ":d:e"}}
    doc["n_attempted"] = EVIL
    doc["n_rejected"] = EVIL
    doc["results"]["n_runs"] = EVIL
    doc["converged"] = EVIL
    doc["convergence"] = {"rule": EVIL}
    doc["results"]["units"] = {"power": EVIL}
    doc["results"]["temperature"]["units"] = EVIL
    data = {"resstock_chars_file": "/srv/" + EVIL.replace("/", "") + ".parquet", "comstock_chars_file": "=x.parquet"}
    with api.app.state.session_factory() as s:
        snap = dict(s.get(Run, uuid.UUID(rid)).composition_snapshot)
    snap["data"] = {**snap["data"], **data}
    comp = {"total_buildings": EVIL, "categories": {EVIL: {"fixed_count": EVIL, "source": EVIL}, "-b": {}}}
    _set(api, rid, doc, scenario={"name": EVIL}, composition=comp, data=snap["data"])


def _assert_safe(text: str) -> None:
    lines = text.split("\r\n")
    assert lines[-1] == ""
    for ch in ("\n", "\x85", " ", " ", "\x0b", "\x0c", "\x1c", "\x1d", "\x1e", "\x00", "\t"):
        assert ch not in text.replace("\r\n", ""), repr(ch)
    assert "\r" not in text.replace("\r\n", "")
    comments, header, rows = _split(text)
    assert all(ln.startswith("#") for ln in lines[: len(comments)])  # comments first, header right after
    assert not any(ln.startswith("# fake") for ln in comments)
    for ln in [*comments, ",".join(header)]:
        for sep in (",", ";"):
            for cell in ln.split(sep):
                assert cell.strip().strip('"').strip()[:1] not in FORMULA, (ln, cell)
    for cell in header:
        assert cell.strip()[:1] not in FORMULA, cell
    assert all(len(r) == len(header) for r in rows)
    for r in rows:
        for cell in r[1:]:
            assert cell == "" or math.isfinite(float(cell))


@pytest.mark.parametrize("resolution", ["hourly", "15min"])
def test_qa_injection_through_every_user_controlled_field(qa_api, tiny_config, resolution):
    rid = _new_run(qa_api, tiny_config)
    _evil_everywhere(qa_api, rid)
    r = _get(qa_api, rid, resolution)
    assert r.status_code == 200, r.text
    _assert_safe(r.text)
    assert "/srv/" not in r.text  # file NAMES only


def test_qa_unicode_and_very_long_names(qa_api, tiny_config):
    rid = _new_run(qa_api, tiny_config)
    long = "é中\U0001f600" * 40_000
    doc = qa_doc(types=(long, "café"))
    _set(qa_api, rid, doc, scenario={"name": long})
    r = _get(qa_api, rid)
    assert r.status_code == 200
    assert r.content.decode("utf-8")  # valid UTF-8 end to end
    comments, header, rows = _split(r.text)
    assert f"{long}_mean_kw" in header and "café_p90_kw" in header
    assert len(rows) == 4


def test_qa_bidi_override_in_names_is_neutralised(qa_api, tiny_config):
    """U+202E (right-to-left override) lets a name display reversed in a spreadsheet; it is a format control."""
    rid = _new_run(qa_api, tiny_config)
    _set(qa_api, rid, qa_doc(types=("evil‮gnp.exe",)), scenario={"name": "a‮b"})
    text = _get(qa_api, rid).text
    assert "‮" not in text


# ---- columns ------------------------------------------------------------------------------------------------------


def test_qa_column_names_are_unique_even_if_a_type_is_called_total(qa_api, tiny_config):
    rid = _new_run(qa_api, tiny_config)
    _set(qa_api, rid, qa_doc(types=("total", "a\nb", "a b")))
    r = _get(qa_api, rid)
    if r.status_code == 200:
        _, header, _ = _split(r.text)
        assert len(header) == len(set(header)), sorted(h for h in header if header.count(h) > 1)
    else:
        assert r.status_code == 404


def test_qa_no_per_type_block_and_no_15min_block(qa_api, tiny_config):
    rid = _new_run(qa_api, tiny_config)
    doc = qa_doc(n_q=None, types=(), temp=False)
    doc["results"].pop("by_building_type")
    doc["results"].pop("temperature")
    _set(qa_api, rid, doc)
    r = _get(qa_api, rid)
    assert r.status_code == 200
    _, header, rows = _split(r.text)
    assert header == ["timestamp"] + [f"{g}_{s}_kw" for g in GROUPS for s in STATS]
    assert len(rows) == 4
    q = _get(qa_api, rid, "15min")
    assert q.status_code == 404 and "/" not in q.json()["detail"]


def test_qa_null_and_non_finite_values(qa_api, tiny_config):
    rid = _new_run(qa_api, tiny_config)
    doc = qa_doc()
    doc["results"]["envelopes"]["hourly"]["total"]["mean_kw"][:3] = [None, float("nan"), float("-inf")]
    _set(qa_api, rid, raw=json.dumps(doc).encode())  # NaN / -Infinity as Python's json writes them
    r = _get(qa_api, rid)
    assert r.status_code == 200
    _, header, rows = _split(r.text)
    col = header.index("total_mean_kw")
    assert rows[0][col] == ""
    # A data cell must never start with a formula character unless it is a plain number (-inf is not).
    for row in rows:
        for cell in row[1:]:
            if cell[:1] in FORMULA:
                float(cell)
                assert math.isfinite(float(cell)), f"cell {cell!r} starts with a formula character"


# ---- validated before the first byte ------------------------------------------------------------------------------


def test_qa_timestamp_overflow_is_refused_before_streaming(qa_api, tiny_config):
    rid = _new_run(qa_api, tiny_config)
    doc = qa_doc()
    doc["results"]["time"]["hourly"]["start"] = "9999-12-31T22:00:00"
    _set(qa_api, rid, doc)
    r = _get(qa_api, rid)
    assert r.status_code == 404, f"status {r.status_code}, body ends {r.text[-80:]!r}"


def test_qa_huge_step_is_a_safe_404_not_500(qa_api, tiny_config):
    rid = _new_run(qa_api, tiny_config)
    doc = qa_doc()
    doc["results"]["time"]["hourly"]["step_minutes"] = 10**13
    _set(qa_api, rid, doc)
    r = _get(qa_api, rid)
    assert r.status_code == 404


# ---- HTTP behaviour -------------------------------------------------------------------------------------------------


def test_qa_head_range_and_gzip(qa_api, tiny_config):
    rid = _new_run(qa_api, tiny_config)
    _set(qa_api, rid, qa_doc(n_h=500))
    head = qa_api.head(f"/api/v1/runs/{rid}/download", headers=bearer("alice"))
    assert head.status_code in (200, 405)  # never a 500
    rng = _get(qa_api, rid, Range="bytes=0-10")
    assert rng.status_code == 200 and "content-range" not in rng.headers  # Range ignored, full body
    plain = _get(qa_api, rid, **{"Accept-Encoding": "identity"})
    gz = _get(qa_api, rid, **{"Accept-Encoding": "gzip"})
    assert "content-encoding" not in plain.headers and gz.headers["content-encoding"] == "gzip"
    assert gz.headers["content-type"] == "text/csv; charset=utf-8"
    assert gz.headers["content-disposition"] == f'attachment; filename="run-{rid}-hourly.csv"'

    def strip(t: str) -> str:
        return "\r\n".join(ln for ln in t.split("\r\n") if not ln.startswith("# generated_at"))

    assert strip(gz.text) == strip(plain.text)  # httpx decoded the gzip body


def test_qa_results_endpoint_unchanged_with_nan(qa_api, tiny_config):
    rid = _new_run(qa_api, tiny_config)
    doc = qa_doc()
    doc["config_snapshot"] = {"data": {"resstock_chars_file": "/secret/x.parquet"}}
    doc["results"]["envelopes"]["hourly"]["total"]["mean_kw"][0] = float("nan")
    _set(qa_api, rid, raw=json.dumps(doc).encode())
    r = qa_api.get(f"/api/v1/runs/{rid}/results", headers=bearer("alice"))
    assert r.status_code == 200 and r.headers["content-type"] == "application/json"
    assert "NaN" in r.text and "/secret/" not in r.text


# ---- real engine output -------------------------------------------------------------------------------------------


def test_qa_real_engine_document_downloads_exactly(qa_api, qa_settings, tiny_config, monkeypatch):
    monkeypatch.setattr(worker, "_settings_override", qa_settings)
    rid = _new_run(qa_api, tiny_config)
    worker.execute_run(rid, qa_api.app.state.session_factory)
    detail = qa_api.get(f"/api/v1/runs/{rid}", headers=bearer("alice")).json()
    assert detail["status"] == "succeeded", detail.get("error_message")
    doc = qa_api.get(f"/api/v1/runs/{rid}/results", headers=bearer("alice")).json()["results"]
    for resolution in ("hourly", "15min"):
        if doc["time"].get(resolution) is None:
            assert _get(qa_api, rid, resolution).status_code == 404
            continue
        r = _get(qa_api, rid, resolution)
        assert r.status_code == 200, r.text
        _, header, rows = _split(r.text)
        assert len(rows) == doc["time"][resolution]["count"]
        for i, name in enumerate(header[1:], start=1):
            if name.startswith("temperature"):
                want = doc["temperature"][resolution]
            else:
                g, s, _ = name.rsplit("_", 2)
                block = doc["envelopes"][resolution].get(g) or doc["by_building_type"][g]["hourly"]
                want = block[f"{s}_kw"]
            assert [None if c == "" else float(c) for c in (row[i] for row in rows)] == want, name


# ---- full size ----------------------------------------------------------------------------------------------------


def test_qa_full_size_rows_time_and_memory(qa_api, tiny_config, capsys):
    rid = _new_run(qa_api, tiny_config)
    types = tuple(f"type_{i}" for i in range(8))
    _set(qa_api, rid, qa_doc(n_h=8760, n_q=35040, types=types))
    out = {}
    for resolution, n, ncols in (("hourly", 8760, 1 + 12 + 32 + 1), ("15min", 35040, 1 + 12 + 1)):
        tracemalloc.start()
        t0 = time.perf_counter()
        r = _get(qa_api, rid, resolution, **{"Accept-Encoding": "identity"})
        dt = time.perf_counter() - t0
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert r.status_code == 200
        comments, header, rows = _split(r.text)
        assert len(rows) == n and len(header) == ncols and all(len(row) == ncols for row in rows)
        gz = _get(qa_api, rid, resolution, **{"Accept-Encoding": "gzip"})
        out[resolution] = (round(dt, 2), round(peak / 2**20, 1), round(len(r.content) / 2**20, 1), len(gz.text))
        assert dt < 30
    with capsys.disabled():
        print(f"\nQA full-size (seconds, peak MiB traced, body MiB): {out}")


def test_qa_gzip_body_is_valid_gzip_on_the_wire(qa_api, tiny_config):
    rid = _new_run(qa_api, tiny_config)
    _set(qa_api, rid, qa_doc(n_h=3000, n_q=None))
    with qa_api.stream(
        "GET", f"/api/v1/runs/{rid}/download", headers={**bearer("alice"), "Accept-Encoding": "gzip"}
    ) as r:
        wire = b"".join(r.iter_raw())
    assert gzip.decompress(wire).decode().count("\r\n2018-") == 3000
