"""Independent QA of the NREL downloader (S1-3). No network.

Section 1 pins defects found in review (these fail until fixed). Section 2 covers guarantees the builder's tests leave
open (these pass).
"""

from __future__ import annotations

import errno
import http.client
import io
import socket
import threading
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from microgrid.datasets import oedi
from microgrid.datasets.manifest import (
    MANIFEST_NAME,
    FileEntry,
    Manifest,
    build_manifest,
    read_manifest,
    write_manifest,
)
from tests.test_datasets_oedi import COM, COUNTIES, DICTS, RES, RES_ZZ, FakeStore, com_key

RES_REL = "oedi/2025/" + RES_ZZ.split("/2025/", 1)[1]
RES_ARGS = ["--product", "resstock", "--release", "2025_release_1", "--weather", "amy2018", "--state", "ZZ"]
OVERSIZE_CAP = 64 << 20


def res_store() -> FakeStore:
    objs = {RES_ZZ: b"res-baseline"} | {RES + d: d.encode() for d in DICTS}
    return FakeStore(objs)


def res_sel() -> oedi.Selection:
    return oedi.select("resstock", "2025_release_1", "amy2018", "ZZ")


def com_sel(state: str = "ZZ") -> oedi.Selection:
    return oedi.select("comstock", "2025_release_3", "amy2018", state)


def fetch(root: Path, opener: Any) -> oedi.DownloadResult:
    return oedi.download(res_sel(), root, opener=opener, log=lambda _: None)


def cli(root: Path, opener: Any, *args: str) -> int:
    return oedi.main([*RES_ARGS, "--data-root", str(root), *args], opener=opener)


def listing(body: str, truncated: str = "false") -> bytes:
    return f"<ListBucketResult><IsTruncated>{truncated}</IsTruncated>{body}</ListBucketResult>".encode()


# ---------------------------------------------------------------------------------------------------------------------
# 1. Defects: these fail until the code is fixed
# ---------------------------------------------------------------------------------------------------------------------


def test_defect_repeating_continuation_token_must_not_loop_forever() -> None:
    calls = 0

    def opener(url: str) -> io.BytesIO:
        nonlocal calls
        calls += 1
        if calls > 25:
            raise AssertionError("the same continuation token was followed 25 times")
        return io.BytesIO(listing("<NextContinuationToken>same</NextContinuationToken>", "true"))

    with pytest.raises(oedi.OediError):
        oedi.list_objects("p/", opener=opener)


@pytest.mark.parametrize(
    "body",
    [
        listing("<Contents><Key>p/a</Key><Size>\u00b2</Size></Contents>"),
        listing(f"<Contents><Key>p/a</Key><Size>{'9' * 5000}</Size></Contents>"),
        b'<?xml version="1.0" encoding="no-such-encoding"?><a/>',
        b'<?xml version="1.0" encoding="shift_jis"?><a/>',
    ],
    ids=["superscript-size", "5000-digit-size", "unknown-encoding", "multibyte-encoding"],
)
def test_defect_malformed_listing_must_not_escape_as_a_traceback(tmp_path: Path, body: bytes) -> None:
    assert cli(tmp_path, lambda url: io.BytesIO(body), "--list") == 2


def test_defect_response_longer_than_listed_must_be_cut_off(tmp_path: Path) -> None:
    """The size is known in advance, so an endless body must not be streamed to disk until it is full."""
    store = res_store()
    served = 0

    class Endless(io.BytesIO):
        def read(self, *a: object) -> bytes:
            nonlocal served
            served += 1 << 20
            return b"x" * (1 << 20) if served <= OVERSIZE_CAP else b""

    def opener(url: str) -> io.BytesIO:
        return store(url) if "?" in url else Endless()

    with pytest.raises(oedi.OediError):
        fetch(tmp_path, opener)
    assert served <= 4 << 20, f"read {served:,} bytes for a file listed as 12 bytes"


def test_defect_duplicate_listing_entry_must_not_be_downloaded_twice(tmp_path: Path) -> None:
    store = res_store()

    def opener(url: str) -> io.BytesIO:
        resp = store(url)
        if "?" not in url:
            return resp
        text = resp.read().decode()
        if RES_ZZ in text:
            start = text.index("<Contents>")
            end = text.index("</Contents>") + len("</Contents>")
            text = text[:end] + text[start:end] + text[end:]
        return io.BytesIO(text.encode())

    try:
        fetch(tmp_path, opener)
    except oedi.OediError:
        return  # refusing loudly is fine too
    assert store.gets.count(RES_ZZ) == 1


def test_defect_manifest_that_is_not_text_must_not_escape_as_a_traceback(tmp_path: Path) -> None:
    junk = b"\xff\xfe\x00binary"
    (tmp_path / MANIFEST_NAME).write_bytes(junk)
    assert cli(tmp_path, res_store()) == 2
    assert (tmp_path / MANIFEST_NAME).read_bytes() == junk


def test_defect_two_runs_at_once_must_not_put_a_partial_file_in_place(tmp_path: Path) -> None:
    """Two states of one release share the dictionaries, and both runs use one fixed temporary name.

    Run A has read its whole response when run B starts on the same file. A then renames B's half-written temporary
    file into place and records A's good checksum for it.
    """
    store = res_store()
    key = RES + DICTS[1]
    good = store.objects[key]
    b_is_midway, b_may_finish = threading.Event(), threading.Event()
    threads: list[threading.Thread] = []

    class Slow(io.BytesIO):  # run B: half the body, then a pause
        def read(self, *a: object) -> bytes:
            if self.tell() == 0:
                return super().read(len(good) // 2)
            b_is_midway.set()
            b_may_finish.wait(10)
            return super().read()

    def run_b() -> None:
        try:
            fetch(tmp_path, lambda url: Slow(good) if url.endswith(DICTS[1]) else store(url))
        except (oedi.OediError, OSError):
            b_is_midway.set()

    class ThenB(io.BytesIO):  # run A: starts run B once its own body is complete
        def read(self, *a: object) -> bytes:
            block = super().read()
            if not block and not threads:
                threads.append(threading.Thread(target=run_b))
                threads[0].start()
                b_is_midway.wait(10)
            return block

    seen: bytes | None = None
    dest = tmp_path / oedi._relative_path(key)

    def opener_a(url: str) -> io.BytesIO:
        nonlocal seen
        if url.endswith(DICTS[2]):  # A has moved on to the next file: the previous one must be complete
            seen = dest.read_bytes()
        return ThenB(good) if url.endswith(DICTS[1]) else store(url)

    try:
        fetch(tmp_path, opener_a)
    except oedi.OediError:
        pass  # refusing a second concurrent run is fine too
    finally:
        b_may_finish.set()
        for t in threads:
            t.join(10)
    assert seen in (None, good), "a half-written file was renamed into place as complete"


def test_defect_verify_must_not_fail_on_other_peoples_broken_symlink(tmp_path: Path) -> None:
    fetch(tmp_path, res_store())
    (tmp_path / "someone_elses_link").symlink_to(tmp_path / "gone")
    assert cli(tmp_path, res_store(), "--verify") == 0


@pytest.mark.parametrize("damage", [b"res-bas", b"XXXXXXXXXXXX"], ids=["truncated", "same-size"])
def test_defect_online_verify_must_compare_with_the_store(tmp_path: Path, damage: bytes) -> None:
    """``manifest build`` over a damaged file records the damage; online verify holds the store's size and MD5."""
    store = res_store()
    fetch(tmp_path, store)
    (tmp_path / RES_REL).write_bytes(damage)
    write_manifest(build_manifest(tmp_path), tmp_path / MANIFEST_NAME, root=tmp_path)
    assert cli(tmp_path, store, "--verify") == 1


# ---------------------------------------------------------------------------------------------------------------------
# 2. Coverage: guarantees that hold today
# ---------------------------------------------------------------------------------------------------------------------


def test_real_opener_uses_default_tls_and_a_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    def fake(url: str, *args: Any, **kw: Any) -> io.BytesIO:
        seen.update(url=url, args=args, kw=kw)
        return io.BytesIO(listing(""))

    monkeypatch.setattr(urllib.request, "urlopen", fake)
    oedi.list_objects("p/")
    assert seen["url"].startswith("https://")
    assert seen["args"] == () and set(seen["kw"]) == {"timeout"}  # no ssl context of our own
    assert 0 < seen["kw"]["timeout"] <= 300


@pytest.mark.parametrize("product", ["resstock", "comstock"])
def test_only_the_requested_states_baseline_parquet_is_picked(product: str) -> None:
    objs: dict[str, bytes] = {}
    if product == "resstock":
        folder = RES + "metadata_and_annual_results/by_state/full/parquet/state="
        wanted = [f"{folder}MD/MD_upgrade0.parquet"]
        stem = f"{folder}MD/MD_upgrade"
        others = [f"{folder}{s}/{s}_upgrade0.parquet" for s in ("M", "MDX", "ME")]
        root, sel = RES, oedi.select("resstock", "2025_release_1", "amy2018", "md")
    else:
        wanted = [com_key(c, state="MD") for c in COUNTIES]
        stem = wanted[0].removesuffix("0.parquet")
        others = [com_key(COUNTIES[0], state=s) for s in ("M", "MDX", "ME")]
        others += [com_key(COUNTIES[0], state="MD", detail="basic")]
        root, sel = COM, com_sel("md")
    tails = ("00.parquet", "01.parquet", "1.parquet", "10.parquet", "0.csv", "0.parquet.crc", "0_basic.parquet")
    for key in [*wanted, *others, *(stem + t for t in tails), *(root + d for d in DICTS)]:
        objs[key] = b"x"
    keys = [o.key for o in oedi.plan(sel, opener=FakeStore(objs, page=3))]
    assert keys == [*wanted, *(root + d for d in DICTS)]


def test_listed_table_outside_the_requested_prefix_is_never_fetched(tmp_path: Path) -> None:
    store = res_store()
    stray = b"<Contents><Key>ZZ_upgrade0.parquet</Key><Size>1</Size></Contents></ListBucketResult>"

    def opener(url: str) -> io.BytesIO:
        resp = store(url)
        return io.BytesIO(resp.read().replace(b"</ListBucketResult>", stray)) if "?" in url else resp

    with pytest.raises(oedi.OediError):
        fetch(tmp_path, opener)
    assert store.gets == [] and list(tmp_path.iterdir()) == []


def test_every_key_is_checked_before_the_first_download(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = res_store()
    bad = oedi.RemoteObject(RES + "../../../evil", 1, "")
    good = oedi.plan(res_sel(), opener=store)
    monkeypatch.setattr(oedi, "plan", lambda *a, **k: [*good, bad])
    with pytest.raises(oedi.OediError, match="unsafe"):
        fetch(tmp_path, store)
    assert store.gets == [] and list(tmp_path.iterdir()) == []


def test_encoded_traversal_stays_a_literal_name_inside_the_root(tmp_path: Path) -> None:
    dest = oedi.local_path(tmp_path, oedi.RemoteObject(RES + "%2e%2e/%2e%2e/x", 1, ""))
    assert dest.is_relative_to(tmp_path) and dest.parts[-3:] == ("%2e%2e", "%2e%2e", "x")


@pytest.mark.parametrize("state", ["zzz", "z.", ".*", "Z\n", "ZZ\n", "../", "%2", "ÄÖ", "12"])
def test_hostile_state_codes_are_refused_without_network(tmp_path: Path, state: str) -> None:
    def no_network(url: str) -> io.BytesIO:
        raise AssertionError("network used")

    args = [*RES_ARGS[:-1], state, "--data-root", str(tmp_path)]
    assert oedi.main(args, opener=no_network) == 2


def _failure(kind: str, url: str) -> Exception:
    if kind == "timeout":
        return socket.timeout("timed out")
    if kind == "dns":
        return urllib.error.URLError("no such host")
    return urllib.error.HTTPError(url, int(kind), "boom", None, None)  # type: ignore[arg-type]


@pytest.mark.parametrize("where", ["listing", "object"])
@pytest.mark.parametrize("kind", ["403", "404", "500", "timeout", "dns"])
def test_http_failures_exit_2_and_leave_no_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], where: str, kind: str
) -> None:
    store = res_store()

    def opener(url: str) -> io.BytesIO:
        if ("?" in url) == (where == "listing"):
            raise _failure(kind, url)
        return store(url)

    assert cli(tmp_path, opener) == 2
    err = capsys.readouterr().err
    assert err.startswith("error: cannot list" if where == "listing" else "error: download of")
    assert [p for p in tmp_path.rglob("*") if p.is_file()] == []


def test_empty_response_is_reported_as_truncated(tmp_path: Path) -> None:
    store = res_store()
    store.served[RES_ZZ] = b""
    with pytest.raises(oedi.OediError, match="truncated"):
        fetch(tmp_path, store)


@pytest.mark.parametrize("served", [b"short", b"much longer than listed"])
def test_wrong_length_is_caught_when_the_store_publishes_no_md5(tmp_path: Path, served: bytes) -> None:
    store = res_store()
    store.etags[RES_ZZ] = "0" * 32 + "-2"
    store.served[RES_ZZ] = served
    with pytest.raises(oedi.OediError, match="truncated|too long"):
        fetch(tmp_path, store)
    assert not (tmp_path / RES_REL).exists()


def test_destination_appears_only_when_complete_and_leftovers_are_replaced(tmp_path: Path) -> None:
    store = res_store()
    dest = tmp_path / RES_REL
    dest.parent.mkdir(parents=True)
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"precious")
    (dest.parent / f".{dest.name}.part").symlink_to(outside)  # a hostile or stale leftover
    present: list[bool] = []

    class Watching(io.BytesIO):
        def read(self, *a: object) -> bytes:
            present.append(dest.exists())
            return super().read(5)

    def opener(url: str) -> io.BytesIO:
        return Watching(store.objects[RES_ZZ]) if url.endswith("ZZ_upgrade0.parquet") else store(url)

    fetch(tmp_path, opener)
    assert len(present) > 2 and not any(present)
    assert dest.read_bytes() == store.objects[RES_ZZ]
    assert outside.read_bytes() == b"precious"
    assert list(tmp_path.rglob("*.part")) == []


def test_symlink_at_the_destination_is_replaced_not_followed(tmp_path: Path) -> None:
    root, target = tmp_path / "root", tmp_path / "target.bin"
    store = res_store()
    target.write_bytes(store.objects[RES_ZZ])  # right content, wrong place
    dest = root / RES_REL
    dest.parent.mkdir(parents=True)
    dest.symlink_to(target)
    assert fetch(root, store).downloaded == 4
    assert not dest.is_symlink() and dest.read_bytes() == store.objects[RES_ZZ]
    assert target.read_bytes() == store.objects[RES_ZZ]


@pytest.mark.parametrize("old", [b"short", b"far longer than the listed object"])
def test_existing_file_of_another_size_is_replaced(tmp_path: Path, old: bytes) -> None:
    store = res_store()
    store.etags[RES_ZZ] = "0" * 32 + "-2"
    fetch(tmp_path, store)
    (tmp_path / RES_REL).write_bytes(old)
    assert fetch(tmp_path, store).downloaded == 1
    assert (tmp_path / RES_REL).read_bytes() == store.objects[RES_ZZ]


def test_same_size_corruption_is_repaired_when_the_store_publishes_no_md5(tmp_path: Path) -> None:
    store = res_store()
    store.etags[RES_ZZ] = "0" * 32 + "-2"
    fetch(tmp_path, store)
    (tmp_path / RES_REL).write_bytes(b"X" * len(store.objects[RES_ZZ]))
    assert fetch(tmp_path, store).downloaded == 1
    assert (tmp_path / RES_REL).read_bytes() == store.objects[RES_ZZ]


@pytest.mark.parametrize("multipart", [False, True])
def test_interruption_between_rename_and_manifest_write_heals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, multipart: bool
) -> None:
    store = res_store()
    if multipart:
        store.etags[RES_ZZ] = "0" * 32 + "-2"

    def killed(*a: Any, **k: Any) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as m:
        m.setattr(oedi, "write_manifest", killed)
        with pytest.raises(KeyboardInterrupt):
            fetch(tmp_path, store)
    assert (tmp_path / RES_REL).exists() and not (tmp_path / MANIFEST_NAME).exists()
    result = fetch(tmp_path, store)
    assert (result.downloaded, result.skipped) == ((4, 0) if multipart else (3, 1))
    assert len(read_manifest(tmp_path / MANIFEST_NAME).files) == 4
    assert cli(tmp_path, store, "--verify") == 0


def test_disk_full_while_writing_exits_2_and_keeps_the_old_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    store = res_store()
    fetch(tmp_path, store)
    dest = tmp_path / RES_REL
    dest.write_bytes(b"old")

    def full_disk(path: Any, mode: str = "r", *a: Any, **k: Any) -> Any:
        fh = open(path, mode, *a, **k)
        if "x" in mode:

            class Full:
                def __enter__(self) -> Any:
                    return self

                def __exit__(self, *exc: object) -> None:
                    fh.close()

                def fileno(self) -> int:
                    return fh.fileno()

                def write(self, _: bytes) -> int:
                    raise OSError(errno.ENOSPC, "No space left on device")

            return Full()
        return fh

    monkeypatch.setattr(oedi, "open", full_disk, raising=False)
    assert cli(tmp_path, store) == 2
    assert "No space left" in capsys.readouterr().err
    assert dest.read_bytes() == b"old" and list(tmp_path.rglob("*.part")) == []


def test_data_root_that_is_a_file_or_not_writable_exits_2(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    a_file = tmp_path / "file"
    a_file.write_text("x")
    assert cli(a_file, res_store()) == 2
    assert cli(a_file, res_store(), "--verify") == 2

    def read_only(*a: Any, **k: Any) -> None:
        raise PermissionError(errno.EACCES, "Permission denied")

    monkeypatch.setattr(Path, "mkdir", read_only)
    assert cli(tmp_path, res_store()) == 2


def test_data_root_may_itself_be_a_symlink(tmp_path: Path) -> None:
    real, link = tmp_path / "real", tmp_path / "link"
    real.mkdir()
    link.symlink_to(real)
    assert cli(link, res_store()) == 0
    assert (real / RES_REL).is_file() and cli(link, res_store(), "--verify") == 0


@pytest.mark.parametrize("text", ["{not json", "[]", '{"version": 99, "files": []}', '{"version": 1, "files": [{}]}'])
def test_unreadable_or_foreign_manifest_is_refused_and_kept(tmp_path: Path, text: str) -> None:
    store = res_store()
    (tmp_path / MANIFEST_NAME).write_text(text)
    assert cli(tmp_path, store) == 2
    assert (tmp_path / MANIFEST_NAME).read_text() == text and store.gets == []


def test_verify_ignores_damage_to_other_data_and_changes_nothing(tmp_path: Path) -> None:
    store = res_store()
    entry = {"other/gone.bin": FileEntry(5, "a" * 64, 7)}
    write_manifest(Manifest(entry), tmp_path / MANIFEST_NAME, root=tmp_path)
    fetch(tmp_path, store)
    before = (tmp_path / MANIFEST_NAME).read_bytes()
    assert cli(tmp_path, store, "--verify") == 0
    assert (tmp_path / MANIFEST_NAME).read_bytes() == before


def test_mode_flags_that_contradict_each_other_are_refused(tmp_path: Path) -> None:
    for flags in (["--list", "--verify"], ["--offline"], ["--list", "--offline"]):
        with pytest.raises(SystemExit) as exc:
            cli(tmp_path, res_store(), *flags)
        assert exc.value.code == 2


@pytest.mark.parametrize("where", ["listing", "object"])
def test_connection_closed_early_exits_2(tmp_path: Path, capsys: pytest.CaptureFixture[str], where: str) -> None:
    """http.client raises IncompleteRead, which is not an OSError."""
    store = res_store()

    class Cut(io.BytesIO):
        def read(self, *a: object) -> bytes:
            raise http.client.IncompleteRead(b"abc", 100)

    def opener(url: str) -> io.BytesIO:
        return Cut() if ("?" in url) == (where == "listing") else store(url)

    assert cli(tmp_path, opener) == 2
    assert "IncompleteRead" in capsys.readouterr().err


def test_answer_that_is_not_a_listing_is_refused_even_if_it_says_it_is_complete() -> None:
    body = b"<Error><Code>SlowDown</Code><IsTruncated>false</IsTruncated></Error>"
    with pytest.raises(oedi.OediError, match="Error"):
        oedi.list_objects("p/", opener=lambda url: io.BytesIO(body))


def test_remote_key_is_quoted_in_the_download_url(tmp_path: Path) -> None:
    urls: list[str] = []

    def opener(url: str) -> io.BytesIO:
        urls.append(url)
        return io.BytesIO(b"x")

    oedi._download_one(oedi.RemoteObject("a/b c?d#%2e", 1, ""), tmp_path / "x", opener)
    assert urls == [oedi.STORE_URL + "a/b%20c%3Fd%23%252e"]


def test_verify_reports_an_unlisted_file_in_the_states_folder(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = res_store()
    fetch(tmp_path, store)
    (tmp_path / RES_REL).with_name("ZZ_upgrade1.parquet").write_bytes(b"x")
    assert cli(tmp_path, store, "--verify") == 1
    assert "not in manifest" in capsys.readouterr().out
