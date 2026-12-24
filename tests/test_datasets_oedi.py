"""Downloader for NREL's public building tables (S1-3). No network: the HTTP layer is a fake S3 store."""

from __future__ import annotations

import hashlib
import io
import urllib.error
import urllib.parse
from pathlib import Path
from xml.sax.saxutils import escape

import pytest

from microgrid.datasets import oedi
from microgrid.datasets.manifest import MANIFEST_NAME, FileEntry, Manifest, read_manifest, write_manifest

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
