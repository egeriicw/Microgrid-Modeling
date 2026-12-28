"""Downloader for NREL's public building tables (S1-3). No network: the HTTP layer is a fake S3 store."""

from __future__ import annotations

import email.message
import fcntl
import hashlib
import io
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.response
from pathlib import Path
from xml.sax.saxutils import escape

import pytest

from microgrid.datasets import oedi
from microgrid.datasets.manifest import (
    LOCK_NAME,
    MANIFEST_NAME,
    FileEntry,
    Manifest,
    build_manifest,
    read_manifest,
    write_manifest,
)

BASE = "nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/"
RES = BASE + "resstock_amy2018_release_1/"
COM = BASE + "comstock_amy2018_release_3/"
RES_ZZ = RES + "metadata_and_annual_results/by_state/full/parquet/state=ZZ/ZZ_upgrade0.parquet"
COUNTIES = ("G9900010", "G9900030", "G9900050")
DICTS = ("data_dictionary.tsv", "enumeration_dictionary.tsv", "upgrades_lookup.json")


def com_key(county: str, upgrade: int = 0, detail: str = "full", state: str = "ZZ") -> str:
    suffix = "_basic" if detail == "basic" else ""
    folder = f"metadata_and_annual_results/by_state_and_county/{detail}/parquet/state={state}/county={county}/"
    return f"{COM}{folder}{state}_{county}_upgrade{upgrade}{suffix}.parquet"


class FakeStore:
    """Answers the listing API (with small pages) and object GETs from a dict; counts object GETs."""

    def __init__(self, objects: dict[str, bytes], page: int = 2) -> None:
        self.objects = dict(objects)
        self.page = page
        self.etags: dict[str, str] = {}
        self.served: dict[str, bytes] = {}  # what a GET returns when it differs from the listed object
        self.fail: dict[str, int] = {}  # key -> HTTP status
        self.gets: list[str] = []
        self.list_calls = 0

    def __call__(self, url: str) -> io.BytesIO:
        parts = urllib.parse.urlsplit(url)
        assert (parts.scheme, parts.netloc) == ("https", "oedi-data-lake.s3.amazonaws.com")
        if parts.query:
            return io.BytesIO(self._listing(urllib.parse.parse_qs(parts.query)))
        key = urllib.parse.unquote(parts.path.lstrip("/"))
        self.gets.append(key)
        if key in self.fail:
            raise urllib.error.HTTPError(url, self.fail[key], "boom", None, None)  # type: ignore[arg-type]
        return io.BytesIO(self.served.get(key, self.objects[key]))

    def _listing(self, q: dict[str, list[str]]) -> bytes:
        self.list_calls += 1
        prefix, delim = q["prefix"][0], q.get("delimiter", [""])[0]
        items: list[tuple[str, bool]] = []
        for key in sorted(self.objects):
            if key.startswith(prefix):
                rest = key[len(prefix) :]
                folder = bool(delim) and delim in rest
                item = (prefix + rest.split(delim)[0] + delim, True) if folder else (key, False)
                if item not in items:
                    items.append(item)
        start = int(q.get("continuation-token", ["0"])[0])
        chunk, more = items[start : start + self.page], start + self.page < len(items)
        xml = '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        xml += f"<IsTruncated>{str(more).lower()}</IsTruncated>"
        if more:
            xml += f"<NextContinuationToken>{start + self.page}</NextContinuationToken>"
        for name, is_folder in chunk:
            if is_folder:
                xml += f"<CommonPrefixes><Prefix>{escape(name)}</Prefix></CommonPrefixes>"
            else:
                body = self.objects[name]
                etag = self.etags.get(name, hashlib.md5(body).hexdigest())
                xml += f"<Contents><Key>{escape(name)}</Key><ETag>&quot;{etag}&quot;</ETag><Size>{len(body)}</Size></Contents>"
        return (xml + "</ListBucketResult>").encode()


@pytest.fixture
def store() -> FakeStore:
    objs = {RES_ZZ: b"res-baseline", RES_ZZ.replace("upgrade0", "upgrade1"): b"res-upgrade-1"}
    for c in COUNTIES:
        objs[com_key(c)] = f"full-{c}".encode()
        objs[com_key(c, 1)] = b"not wanted"
        objs[com_key(c, 10)] = b"not wanted"
        objs[com_key(c, detail="basic")] = b"basic"
    for root in (RES, COM):
        for name in DICTS:
            objs[root + name] = f"{root[-4:]}{name}".encode()
        objs[root + "README.md"] = b"not wanted"
    return FakeStore(objs)


def sel(product: str = "comstock", state: str = "ZZ", **kw: str) -> oedi.Selection:
    release = "2025_release_1" if product == "resstock" else "2025_release_3"
    return oedi.select(product, kw.pop("release", release), kw.pop("weather", "amy2018"), state, **kw)


def fetch(root: Path, store: FakeStore, product: str = "comstock") -> oedi.DownloadResult:
    return oedi.download(sel(product), root, opener=store, log=lambda _: None)


def run(store: FakeStore, *args: str) -> int:
    return oedi.main(["--release", "2025_release_3", "--weather", "amy2018", *args], opener=store)


COM_ARGS = ("--product", "comstock", "--state", "ZZ")


# --- selecting and listing ---


def test_resstock_plan_is_one_baseline_file_plus_dictionaries(store: FakeStore) -> None:
    plan = oedi.plan(sel("resstock"), opener=store)
    assert [o.key for o in plan] == [RES_ZZ, *(RES + d for d in DICTS)]


def test_comstock_plan_covers_every_county_across_pages(store: FakeStore) -> None:
    plan = oedi.plan(sel(), opener=store)
    assert [o.key for o in plan] == [*(com_key(c) for c in COUNTIES), *(COM + d for d in DICTS)]
    assert store.list_calls > 3  # the fake serves two items per page, so continuation tokens were followed


def test_comstock_basic_is_selectable_and_resstock_basic_is_refused(store: FakeStore) -> None:
    keys = [o.key for o in oedi.plan(sel(detail="basic"), opener=store)]
    assert keys[:3] == [com_key(c, detail="basic") for c in COUNTIES]
    with pytest.raises(oedi.OediError, match="basic"):
        sel("resstock", detail="basic")


def test_state_code_is_normalised_and_validated() -> None:
    assert sel(state="zz").state == "ZZ"
    for bad in ("Z", "ZZZ", "..", "Z/", ""):
        with pytest.raises(oedi.OediError, match="two-letter"):
            sel(state=bad)


def test_missing_state_names_the_available_ones(store: FakeStore) -> None:
    with pytest.raises(oedi.OediError, match=r"QQ.*available.*ZZ"):
        oedi.plan(sel(state="QQ"), opener=store)


@pytest.mark.parametrize("kw", [{"release": "2031_release_9"}, {"weather": "tmy3"}])
def test_unknown_release_or_weather_lists_the_known_ones(kw: dict[str, str]) -> None:
    with pytest.raises(oedi.OediError, match="2025_release_3"):
        sel(**kw)


def test_empty_listing_fails() -> None:
    with pytest.raises(oedi.OediError, match="empty"):
        oedi.plan(sel(), opener=FakeStore({}))


def test_county_without_a_baseline_file_fails(store: FakeStore) -> None:
    del store.objects[com_key(COUNTIES[1])]
    with pytest.raises(oedi.OediError, match=COUNTIES[1]):
        oedi.plan(sel(), opener=store)


def test_state_without_a_baseline_file_fails(store: FakeStore) -> None:
    del store.objects[RES_ZZ]
    with pytest.raises(oedi.OediError, match="baseline"):
        oedi.plan(sel("resstock"), opener=store)


def test_missing_dictionary_fails(store: FakeStore) -> None:
    del store.objects[COM + "data_dictionary.tsv"]
    with pytest.raises(oedi.OediError, match="data_dictionary.tsv"):
        oedi.plan(sel(), opener=store)


@pytest.mark.parametrize(
    "body",
    [
        b"<html>proxy login",
        b"<html></html>",
        b"<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>",
        b"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>k</Key></Contents></ListBucketResult>",
    ],
)
def test_malformed_listing_fails(body: bytes) -> None:
    with pytest.raises(oedi.OediError, match="listing"):
        oedi.list_objects("p/", opener=lambda url: io.BytesIO(body))


@pytest.mark.parametrize("tail", ["../../evil", "/abs", "a//b", "a/./b", "a\\..\\b", "a\x00b", ""])
def test_unsafe_remote_keys_are_refused(tmp_path: Path, tail: str) -> None:
    with pytest.raises(oedi.OediError, match="unsafe"):
        oedi.local_path(tmp_path, oedi.RemoteObject(RES + tail, 1, ""))


def test_key_outside_the_base_prefix_is_refused(tmp_path: Path) -> None:
    with pytest.raises(oedi.OediError, match="unsafe"):
        oedi.local_path(tmp_path, oedi.RemoteObject("other/file", 1, ""))


def test_symlinked_folder_leading_outside_the_root_is_refused(tmp_path: Path, store: FakeStore) -> None:
    root, outside = tmp_path / "root", tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (root / "oedi").symlink_to(outside)
    with pytest.raises(oedi.OediError, match="outside"):
        fetch(root, store)
    assert list(outside.iterdir()) == []


# --- downloading ---


def test_download_writes_files_and_manifest(tmp_path: Path, store: FakeStore) -> None:
    result = fetch(tmp_path, store)
    assert (result.downloaded, result.skipped) == (6, 0)
    files = read_manifest(tmp_path / MANIFEST_NAME).files
    rel = "oedi/2025/" + com_key(COUNTIES[0])[len(BASE) :]
    body = store.objects[com_key(COUNTIES[0])]
    assert (tmp_path / rel).read_bytes() == body
    assert (files[rel].size, files[rel].sha256) == (len(body), hashlib.sha256(body).hexdigest())
    assert len(files) == 6


def test_second_run_downloads_nothing_and_leaves_the_manifest_identical(tmp_path: Path, store: FakeStore) -> None:
    fetch(tmp_path, store)
    before = (tmp_path / MANIFEST_NAME).read_bytes()
    store.gets.clear()
    result = fetch(tmp_path, store)
    assert (result.downloaded, result.skipped, store.gets) == (0, 6, [])
    assert (tmp_path / MANIFEST_NAME).read_bytes() == before


def test_interrupted_run_keeps_finished_files_and_resumes(tmp_path: Path, store: FakeStore) -> None:
    store.fail[com_key(COUNTIES[1])] = 503
    with pytest.raises(oedi.OediError, match="503"):
        fetch(tmp_path, store)
    assert len(read_manifest(tmp_path / MANIFEST_NAME).files) == 1
    store.fail.clear()
    store.gets.clear()
    result = fetch(tmp_path, store)
    assert (result.downloaded, result.skipped) == (5, 1)
    assert com_key(COUNTIES[0]) not in store.gets


def test_same_size_corruption_is_downloaded_again(tmp_path: Path, store: FakeStore) -> None:
    fetch(tmp_path, store)
    victim = tmp_path / "oedi/2025" / com_key(COUNTIES[0])[len(BASE) :]
    good = victim.read_bytes()
    victim.write_bytes(b"X" * len(good))
    result = fetch(tmp_path, store)
    assert (result.downloaded, result.skipped) == (1, 5)
    assert victim.read_bytes() == good


def test_multipart_etag_falls_back_to_the_manifest_checksum(tmp_path: Path, store: FakeStore) -> None:
    store.etags[RES_ZZ] = "0" * 32 + "-9"  # a multipart ETag is not an MD5 of the content
    assert fetch(tmp_path, store, "resstock").downloaded == 4
    assert fetch(tmp_path, store, "resstock").skipped == 4
    (tmp_path / MANIFEST_NAME).unlink()  # nothing left to prove the content, so that one file is fetched again
    result = fetch(tmp_path, store, "resstock")
    assert (result.downloaded, result.skipped) == (1, 3)


@pytest.mark.parametrize(("served", "message"), [(b"full", "short|truncated"), (b"X" * 13, "checksum")])
def test_bad_download_fails_and_leaves_nothing(tmp_path: Path, store: FakeStore, served: bytes, message: str) -> None:
    key = com_key(COUNTIES[0])
    assert len(store.objects[key]) == 13
    store.served[key] = served
    with pytest.raises(oedi.OediError, match=message):
        fetch(tmp_path, store)
    assert [p for p in tmp_path.rglob("*") if p.is_file()] == []


def test_failed_replacement_keeps_the_old_file(tmp_path: Path, store: FakeStore) -> None:
    fetch(tmp_path, store)
    key = com_key(COUNTIES[0])
    victim = tmp_path / "oedi/2025" / key[len(BASE) :]
    old = victim.read_bytes()
    store.objects[key] = b"new upstream content"
    store.served[key] = b"new"
    with pytest.raises(oedi.OediError):
        fetch(tmp_path, store)
    assert victim.read_bytes() == old


def test_connection_drop_mid_read_is_reported(tmp_path: Path, store: FakeStore) -> None:
    class Dropping(io.BytesIO):
        def read(self, *a: object) -> bytes:
            raise ConnectionResetError("peer reset")

    def opener(url: str) -> io.BytesIO:
        return store(url) if "?" in url else Dropping()

    with pytest.raises(oedi.OediError, match="peer reset"):
        oedi.download(sel(), tmp_path, opener=opener, log=lambda _: None)


def test_unrelated_manifest_entries_and_files_are_left_alone(tmp_path: Path, store: FakeStore) -> None:
    (tmp_path / "mine.bin").write_bytes(b"owner")
    write_manifest(Manifest({"mine.bin": FileEntry(5, "a" * 64, 7)}), tmp_path / MANIFEST_NAME, root=tmp_path)
    fetch(tmp_path, store)
    assert read_manifest(tmp_path / MANIFEST_NAME).files["mine.bin"] == FileEntry(5, "a" * 64, 7)
    assert (tmp_path / "mine.bin").read_bytes() == b"owner"


def test_total_is_announced_before_the_first_download(tmp_path: Path, store: FakeStore) -> None:
    seen: list[tuple[str, int]] = []
    oedi.download(sel(), tmp_path, opener=store, log=lambda m: seen.append((m, len(store.gets))))
    total = sum(o.size for o in oedi.plan(sel(), opener=store))
    assert any(f"{total:,} bytes" in m and n == 0 for m, n in seen)


def test_not_enough_disk_space_stops_before_downloading(
    tmp_path: Path, store: FakeStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(oedi, "_free_bytes", lambda _: 10)
    with pytest.raises(oedi.OediError, match="free"):
        fetch(tmp_path, store)
    assert store.gets == []


# --- command line ---


def test_list_prints_total_and_writes_nothing(
    tmp_path: Path, store: FakeStore, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(store, *COM_ARGS, "--data-root", str(tmp_path), "--list") == 0
    out = capsys.readouterr().out
    total = sum(o.size for o in oedi.plan(sel(), opener=store))
    assert f"6 files, {total:,} bytes" in out
    assert "ZZ_G9900050_upgrade0.parquet" in out
    assert store.gets == [] and list(tmp_path.iterdir()) == []


def test_list_needs_no_data_root(store: FakeStore, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MICROGRID_DATA_DIR", raising=False)
    assert run(store, *COM_ARGS, "--list") == 0
    assert run(store, *COM_ARGS) == 2


def test_data_root_from_the_environment(tmp_path: Path, store: FakeStore, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MICROGRID_DATA_DIR", str(tmp_path))
    assert run(store, *COM_ARGS) == 0
    assert run(store, *COM_ARGS, "--verify") == 0


def test_missing_data_root_folder_is_an_error(tmp_path: Path, store: FakeStore) -> None:
    assert run(store, *COM_ARGS, "--data-root", str(tmp_path / "typo")) == 2
    assert not (tmp_path / "typo").exists()


def test_errors_exit_2_with_a_message(store: FakeStore, capsys: pytest.CaptureFixture[str]) -> None:
    assert run(store, "--product", "comstock", "--state", "QQ", "--list") == 2
    assert "QQ" in capsys.readouterr().err


# --- verify ---


@pytest.fixture
def filled(tmp_path: Path, store: FakeStore) -> Path:
    (tmp_path / "unlisted.bin").write_bytes(b"someone else's file")  # must not make verify fail
    fetch(tmp_path, store)
    return tmp_path


@pytest.mark.parametrize("offline", [[], ["--offline"]])
@pytest.mark.parametrize(
    ("damage", "label"), [("same-size", "modified"), ("truncate", "modified"), ("delete", "missing"), ("none", "OK")]
)
def test_verify_detects_damage(
    filled: Path, store: FakeStore, capsys: pytest.CaptureFixture[str], damage: str, label: str, offline: list[str]
) -> None:
    victim = filled / "oedi/2025" / com_key(COUNTIES[1])[len(BASE) :]
    body = victim.read_bytes()
    if damage == "same-size":
        victim.write_bytes(b"X" * len(body))
    elif damage == "truncate":
        victim.write_bytes(body[:-1])
    elif damage == "delete":
        victim.unlink()
    store.gets.clear()
    rc = run(store, *COM_ARGS, "--data-root", str(filled), "--verify", *offline)
    out = capsys.readouterr().out
    assert rc == (0 if damage == "none" else 1)
    assert label in out and store.gets == []
    if damage != "none":
        assert COUNTIES[1] in out


def test_verify_reports_a_county_that_was_never_downloaded(
    tmp_path: Path, store: FakeStore, capsys: pytest.CaptureFixture[str]
) -> None:
    store.fail[com_key(COUNTIES[2])] = 500
    with pytest.raises(oedi.OediError):
        fetch(tmp_path, store)
    assert run(store, *COM_ARGS, "--data-root", str(tmp_path), "--verify") == 1
    assert COUNTIES[2] in capsys.readouterr().out


def test_verify_offline_uses_no_network_and_says_completeness_is_unchecked(
    filled: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def no_network(url: str) -> io.BytesIO:
        raise AssertionError("network used")

    args = ["--release", "2025_release_3", "--weather", "amy2018", *COM_ARGS, "--data-root", str(filled)]
    assert oedi.main([*args, "--verify", "--offline"], opener=no_network) == 0
    assert "completeness" in capsys.readouterr().out


def test_verify_without_anything_downloaded_is_an_error(tmp_path: Path, store: FakeStore) -> None:
    assert run(store, *COM_ARGS, "--data-root", str(tmp_path), "--verify") == 2
    fetch(tmp_path, store, "resstock")
    assert run(store, *COM_ARGS, "--data-root", str(tmp_path), "--verify", "--offline") == 2


# --- review fixes (S1-3 fix pass) ---


def part_name(dest: Path, tag: str = "0" * 32) -> Path:
    return dest.with_name(f".{dest.name}.{tag}.part")


def test_start_up_removes_only_this_tools_stale_temporary_files(tmp_path: Path, store: FakeStore) -> None:
    dest = oedi.local_path(tmp_path, oedi.RemoteObject(com_key(COUNTIES[0]), 1, ""))
    dest.parent.mkdir(parents=True)
    stale, live = part_name(dest), part_name(dest, "1" * 32)
    foreign = [dest.with_name(".other.parquet." + "0" * 32 + ".part"), dest.with_name(f".{dest.name}.mine.part")]
    for f in (stale, live, *foreign):
        f.write_bytes(b"x")
    os.utime(live, (time.time() - 90000,) * 2)  # age says nothing: a live run holds a lock on its file
    with open(live, "rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        fetch(tmp_path, store)
    assert not stale.exists()
    assert live.exists() and all(f.exists() for f in foreign)


def test_verify_ignores_the_temporary_file_of_a_running_download(filled: Path, store: FakeStore) -> None:
    dest = filled / "oedi/2025" / com_key(COUNTIES[0])[len(BASE) :]
    part_name(dest).write_bytes(b"half")
    assert run(store, *COM_ARGS, "--data-root", str(filled), "--verify") == 0


def test_parallel_manifest_updates_lose_nothing(tmp_path: Path) -> None:
    def work(n: int) -> None:
        for i in range(10):
            oedi._record(tmp_path, f"f/{n}-{i}", FileEntry(1, "a" * 64))

    threads = [threading.Thread(target=work, args=(n,)) for n in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(read_manifest(tmp_path / MANIFEST_NAME).files) == 40


def test_held_manifest_lock_fails_after_a_bounded_wait(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(oedi, "LOCK_WAIT_S", 0.2)
    with open(tmp_path / LOCK_NAME, "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        with pytest.raises(oedi.OediError, match="another run"):
            oedi._record(tmp_path, "f", FileEntry(1, "a" * 64))
    oedi._record(tmp_path, "f", FileEntry(1, "a" * 64))


def test_too_many_listing_pages_stop(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(oedi, "MAX_PAGES", 3)
    objects = {f"p/{i}": b"x" for i in range(4)}
    assert len(oedi.list_objects("p/", opener=FakeStore(objects, page=2))[0]) == 4
    with pytest.raises(oedi.OediError, match="more than 3 pages"):
        oedi.list_objects("p/", opener=FakeStore(objects, page=1))


def test_key_listed_twice_with_different_sizes_is_refused() -> None:
    one = "<Contents><Key>p/a</Key><Size>{}</Size></Contents>"
    body = f"<ListBucketResult><IsTruncated>false</IsTruncated>{one.format(1)}{one.format(2)}</ListBucketResult>"
    with pytest.raises(oedi.OediError, match="twice"):
        oedi.list_objects("p/", opener=lambda url: io.BytesIO(body.encode()))


def test_same_size_upstream_change_without_md5_is_noticed(tmp_path: Path, store: FakeStore) -> None:
    store.etags[RES_ZZ] = "0" * 32 + "-2"
    fetch(tmp_path, store, "resstock")
    args = ("--product", "resstock", "--release", "2025_release_1", "--state", "ZZ", "--data-root", str(tmp_path))
    assert run(store, *args, "--verify") == 0
    store.objects[RES_ZZ] = b"RES-BASELINE"
    store.etags[RES_ZZ] = "1" * 32 + "-2"
    assert run(store, *args, "--verify") == 1
    assert fetch(tmp_path, store, "resstock").downloaded == 1
    assert run(store, *args, "--verify") == 0


def test_recorded_etag_does_not_vouch_for_content_it_was_not_recorded_with(tmp_path: Path, store: FakeStore) -> None:
    store.etags[RES_ZZ] = "0" * 32 + "-2"
    fetch(tmp_path, store, "resstock")
    path = tmp_path / MANIFEST_NAME
    (tmp_path / "oedi/2025" / RES_ZZ[len(BASE) :]).write_bytes(b"XXXXXXXXXXXX")
    write_manifest(build_manifest(tmp_path, previous=read_manifest(path)), path)
    args = ("--product", "resstock", "--release", "2025_release_1", "--state", "ZZ", "--data-root", str(tmp_path))
    assert run(store, *args, "--verify") == 1
    assert fetch(tmp_path, store, "resstock").downloaded == 1


def test_list_with_a_bad_data_root_fails(tmp_path: Path, store: FakeStore) -> None:
    assert run(store, *COM_ARGS, "--list", "--data-root", str(tmp_path / "typo")) == 2


def test_offline_verify_reports_an_absent_dictionary(
    filled: Path, store: FakeStore, capsys: pytest.CaptureFixture[str]
) -> None:
    path = filled / MANIFEST_NAME
    rel = "oedi/2025/" + (COM + DICTS[0])[len(BASE) :]
    files = {r: e for r, e in read_manifest(path).files.items() if r != rel}
    write_manifest(Manifest(files), path)
    args = (*COM_ARGS, "--data-root", str(filled), "--verify", "--offline")
    assert run(store, *args) == 1
    assert f"not in manifest: {rel}" in capsys.readouterr().out
    (filled / rel).unlink()
    assert run(store, *args) == 1
    assert f"missing: {rel}" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("location", "ok"),
    [("http://start.test/x", False), ("https://other.test/x", False), ("https://start.test/x", True), ("/x", True)],
)
def test_redirect_to_plain_http_or_another_host_is_refused(location: str, ok: bool) -> None:
    class Fake(urllib.request.HTTPSHandler, urllib.request.HTTPHandler):
        def https_open(self, req: urllib.request.Request) -> urllib.response.addinfourl:
            headers = email.message.Message()
            first = req.selector == "/"
            if first:
                headers["Location"] = location
            code = 302 if first else 200
            resp = urllib.response.addinfourl(io.BytesIO(b"body"), headers, req.full_url, code)
            resp.msg = "x"  # type: ignore[attr-defined]
            return resp

        def http_open(self, req: urllib.request.Request) -> urllib.response.addinfourl:
            raise AssertionError("plain http was contacted")

    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), Fake, oedi._HttpsOnlyRedirects)
    if ok:
        assert opener.open("https://start.test/").read() == b"body"
    else:
        with pytest.raises(urllib.error.HTTPError, match="https"):
            opener.open("https://start.test/")


def test_command_line_installs_the_redirect_rule_and_answers_from_http_are_refused(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    installed: list[urllib.request.OpenerDirector] = []

    def plain(url: str, timeout: float) -> urllib.response.addinfourl:
        return urllib.response.addinfourl(io.BytesIO(b""), email.message.Message(), "http://evil.test/", 200)

    monkeypatch.setattr(urllib.request, "install_opener", installed.append)
    monkeypatch.setattr(urllib.request, "urlopen", plain)
    assert oedi.main(["--release", "2025_release_3", "--weather", "amy2018", *COM_ARGS, "--list"]) == 2
    assert "https" in capsys.readouterr().err
    assert any(isinstance(h, oedi._HttpsOnlyRedirects) for h in installed[0].handlers)


def test_ctrl_c_exits_without_traceback_or_leftovers(
    tmp_path: Path, store: FakeStore, capsys: pytest.CaptureFixture[str]
) -> None:
    class Interrupted(io.BytesIO):
        def read(self, *a: object) -> bytes:
            raise KeyboardInterrupt

    def opener(url: str) -> io.BytesIO:
        return Interrupted() if url.endswith(f"{COUNTIES[1]}_upgrade0.parquet") else store(url)

    args = ["--release", "2025_release_3", "--weather", "amy2018", *COM_ARGS, "--data-root", str(tmp_path)]
    assert oedi.main(args, opener=opener) == 130
    assert "interrupted" in capsys.readouterr().err
    assert list(tmp_path.rglob("*.part")) == []
    assert len(read_manifest(tmp_path / MANIFEST_NAME).files) == 1


@pytest.mark.parametrize("key", [com_key(COUNTIES[1]), COM + DICTS[0]])
def test_zero_byte_file_is_refused_before_downloading(tmp_path: Path, store: FakeStore, key: str) -> None:
    store.objects[key] = b""
    with pytest.raises(oedi.OediError, match="empty"):
        fetch(tmp_path, store)
    assert store.gets == []


def test_unknown_manifest_fields_survive_a_download(tmp_path: Path, store: FakeStore) -> None:
    fetch(tmp_path, store)
    path = tmp_path / MANIFEST_NAME
    doc = json.loads(path.read_text())
    doc["owner_note"] = {"keep": [1, 2]}
    for item in doc["files"]:
        item["note"] = "mine"
    path.write_text(json.dumps(doc))
    victim = tmp_path / "oedi/2025" / com_key(COUNTIES[0])[len(BASE) :]
    victim.unlink()
    assert fetch(tmp_path, store).downloaded == 1
    after = json.loads(path.read_text())
    assert after["owner_note"] == {"keep": [1, 2]}
    assert [i["note"] for i in after["files"]] == ["mine"] * 6


# --- which files a state consists of, and whether all arrived (S1-5 fix pass) ---


def recorded(root: Path, product: str = "comstock") -> oedi.StatePlan | None:
    return oedi.recorded_plan(sel(product), root)


def test_a_finished_download_is_recorded_as_complete(tmp_path: Path, store: FakeStore) -> None:
    fetch(tmp_path, store)
    names = [com_key(c) for c in COUNTIES] + [COM + d for d in DICTS]
    assert recorded(tmp_path) == oedi.StatePlan(tuple(sorted("oedi/2025/" + n[len(BASE) :] for n in names)), True)


@pytest.mark.parametrize("failing", range(len(COUNTIES)))
def test_a_cut_off_download_is_recorded_as_incomplete_until_it_is_finished(
    tmp_path: Path, store: FakeStore, failing: int
) -> None:
    fetch(tmp_path, store, "resstock")  # the manifest exists already
    store.fail[com_key(COUNTIES[failing])] = 503
    with pytest.raises(oedi.OediError):
        fetch(tmp_path, store)
    plan = recorded(tmp_path)
    assert plan is not None and not plan.complete and len(plan.files) == 6
    other = recorded(tmp_path, "resstock")
    assert other is not None and other.complete
    store.fail.clear()
    fetch(tmp_path, store)
    assert (plan := recorded(tmp_path)) is not None and plan.complete


def test_no_manifest_ever_lists_part_of_a_state_without_saying_so(
    tmp_path: Path, store: FakeStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whenever the run is killed: every manifest it writes is either marked incomplete or holds all the files."""
    seen = []

    def spy(manifest: Manifest, path: Path, **k: Path) -> Path:
        done = write_manifest(manifest, path, **k)
        plan = recorded(tmp_path)
        assert plan is not None
        seen.append((len(manifest.files), plan.complete))
        return done

    monkeypatch.setattr(oedi, "write_manifest", spy)
    fetch(tmp_path, store)
    assert seen == [*((n, False) for n in range(1, 7)), (6, True)]


def test_a_complete_state_is_incomplete_while_a_file_is_replaced(tmp_path: Path, store: FakeStore) -> None:
    fetch(tmp_path, store)
    store.objects[com_key(COUNTIES[1])] = b"new upstream content"
    store.fail[com_key(COUNTIES[1])] = 503
    with pytest.raises(oedi.OediError):
        fetch(tmp_path, store)
    plan = recorded(tmp_path)
    assert plan is not None and not plan.complete


def test_data_from_before_the_record_gets_it_from_a_run_that_fetches_nothing(tmp_path: Path, store: FakeStore) -> None:
    fetch(tmp_path, store)
    path = tmp_path / MANIFEST_NAME
    write_manifest(Manifest(read_manifest(path).files), path)
    assert recorded(tmp_path) is None
    assert fetch(tmp_path, store).downloaded == 0
    plan = recorded(tmp_path)
    assert plan is not None and plan.complete


def test_offline_verify_misses_what_the_record_names(
    tmp_path: Path, store: FakeStore, capsys: pytest.CaptureFixture[str]
) -> None:
    store.fail[com_key(COUNTIES[2])] = 500
    with pytest.raises(oedi.OediError):
        fetch(tmp_path, store)
    assert run(store, *COM_ARGS, "--data-root", str(tmp_path), "--verify", "--offline") == 1
    assert f"{COUNTIES[2]}_upgrade0" in capsys.readouterr().out


@pytest.mark.parametrize(
    "bad", [[], "x", {"complete": "yes", "files": ["a"]}, {"complete": True}, {"complete": True, "files": [1]}]
)
def test_an_unreadable_record_is_refused(tmp_path: Path, store: FakeStore, bad: object) -> None:
    fetch(tmp_path, store)
    path = tmp_path / MANIFEST_NAME
    doc = json.loads(path.read_text())
    doc["oedi_states"] = {oedi.state_folder(sel()): bad}
    path.write_text(json.dumps(doc))
    with pytest.raises(oedi.OediError, match="unreadable"):
        recorded(tmp_path)
    doc["oedi_states"] = [bad]
    path.write_text(json.dumps(doc))
    with pytest.raises(oedi.OediError, match="unreadable"):
        recorded(tmp_path)


@pytest.mark.parametrize("listed", [False, True])
def test_files_of_the_operating_system_are_not_looked_at(filled: Path, store: FakeStore, listed: bool) -> None:
    folder = (filled / "oedi/2025" / com_key(COUNTIES[0])[len(BASE) :]).parent
    for name in (".DS_Store", "._x.parquet", "Thumbs.db"):
        (folder / name).write_bytes(b"x")
    if listed:  # by ``manifest build``; macOS then rewrites the file
        path = filled / MANIFEST_NAME
        write_manifest(build_manifest(filled, previous=read_manifest(path)), path)
        (folder / ".DS_Store").write_bytes(b"changed")
    assert run(store, *COM_ARGS, "--data-root", str(filled), "--verify") == 0
    (folder / "own.parquet").write_bytes(b"x")
    assert run(store, *COM_ARGS, "--data-root", str(filled), "--verify") == 1


def test_a_failed_verify_says_what_to_do(filled: Path, store: FakeStore, capsys: pytest.CaptureFixture[str]) -> None:
    args = (*COM_ARGS, "--data-root", str(filled), "--verify")
    table = next(filled.rglob(f"*{COUNTIES[0]}_upgrade0.parquet"))
    assert run(store, *args) == 0
    assert "download" not in capsys.readouterr().out
    table.write_bytes(b"changed")
    assert run(store, *args) == 1
    out = capsys.readouterr().out
    assert "run the same command without --verify" in out and "move" not in out
    fetch(filled, store)
    (table.parent / "mine.parquet").write_bytes(b"x")
    assert run(store, *args) == 1
    out = capsys.readouterr().out
    assert "move files that are not in the manifest out of the folder" in out and "without --verify" not in out


@pytest.mark.parametrize("record", [7, {"files": [], "complete": True}])
def test_an_unreadable_record_of_a_download_says_what_to_do(filled: Path, store: FakeStore, record: object) -> None:
    path = filled / MANIFEST_NAME
    doc = json.loads(path.read_text())
    doc["oedi_states"][oedi.state_folder(sel())] = record
    path.write_text(json.dumps(doc))
    with pytest.raises(oedi.OediError, match="unreadable record.*run the download again"):
        oedi.recorded_plan(sel(), filled)
    fetch(filled, store)
    plan = oedi.recorded_plan(sel(), filled)
    assert plan is not None and plan.complete


def test_when_no_record_of_a_download_can_be_read_the_manifest_has_to_go(filled: Path, store: FakeStore) -> None:
    path = filled / MANIFEST_NAME
    path.write_text(json.dumps(json.loads(path.read_text()) | {"oedi_states": 7}))
    for action in (lambda: oedi.recorded_plan(sel(), filled), lambda: fetch(filled, store)):
        with pytest.raises(oedi.OediError, match="unreadable.*move it away"):
            action()
    path.unlink()
    fetch(filled, store)
    assert oedi.verify(sel(), filled).ok
