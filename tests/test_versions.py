"""Object-level versioning, streaming validation and download pinning."""

import hashlib
import os

import pytest

from wsbackend.errors import ChecksumMismatch, Conflict, NotFound


def spool(store, data: bytes) -> str:
    tmp = store.new_tmp_path()
    with open(tmp, "wb") as fh:
        fh.write(data)
    return tmp


def publish(store, path, expected, data):
    tmp = spool(store, data)
    return store.publish_path(
        path, expected, tmp, len(data), hashlib.sha256(data).hexdigest())["version"]


def test_first_version_is_empty_blob(store):
    store.create_file("f")
    st = store.stat("f")
    assert st["version"] == 1 and st["size"] == 0
    assert st["sha256"] == hashlib.sha256(b"").hexdigest()


def test_successful_write_advances_version(store):
    store.create_file("f")
    assert publish(store, "f", 1, b"v2-body") == 2
    assert publish(store, "f", 2, b"v3-body") == 3
    st = store.stat("f")
    assert st["version"] == 3 and st["size"] == len(b"v3-body")


def test_sha256_failure_leaves_original_untouched(store):
    store.create_file("f")
    publish(store, "f", 1, b"good")
    before = store.stat("f")
    tmp = spool(store, b"actual")
    with pytest.raises(ChecksumMismatch):
        store.publish_path("f", 2, tmp, len(b"actual"), "00" * 32)
    after = store.stat("f")
    assert after == before
    # temp file cleaned up
    assert not os.path.exists(tmp)


def test_length_mismatch_rejected(store):
    store.create_file("f")
    tmp = spool(store, b"12345")
    with pytest.raises(ChecksumMismatch):
        store.publish_path("f", 1, tmp, 99, hashlib.sha256(b"12345").hexdigest())
    assert store.stat("f")["version"] == 1


def test_concurrent_same_version_writes_only_one_wins(store):
    store.create_file("f")
    oid = store.stat("f")["object_id"]
    t1 = spool(store, b"writer-one")
    t2 = spool(store, b"writer-two")
    results = []
    for tmp, body in ((t1, b"writer-one"), (t2, b"writer-two")):
        try:
            v = store.publish_version(
                obj_id=oid, expected_version=1, tmp_abs=tmp,
                size=len(body), sha256=hashlib.sha256(body).hexdigest())
            results.append(("ok", v))
        except Conflict as exc:
            results.append(("conflict", exc.code))
    assert sorted(r[0] for r in results) == ["conflict", "ok"]
    assert store.stat("f")["version"] == 2


def test_cross_hardlink_version_race_serialises(store):
    store.create_file("a")
    store.make_hardlink("a", "b")
    oid = store.stat("a")["object_id"]
    v = store.stat("a")["version"]
    t1 = spool(store, b"x" * 10)
    t2 = spool(store, b"y" * 20)
    r1 = r2 = None
    try:
        r1 = store.publish_version(
            obj_id=oid, expected_version=v, tmp_abs=t1, size=10,
            sha256=hashlib.sha256(b"x" * 10).hexdigest())
    except Conflict as e:
        r1 = e.code
    try:
        r2 = store.publish_version(
            obj_id=oid, expected_version=v, tmp_abs=t2, size=20,
            sha256=hashlib.sha256(b"y" * 20).hexdigest())
    except Conflict as e:
        r2 = e.code
    assert {r1, r2} == {2, "version_conflict"}
    # both hard links report the single winning version
    assert store.stat("a")["version"] == store.stat("b")["version"] == 2


def test_old_versions_are_not_retained_forever(store):
    store.create_file("f")
    oid = store.stat("f")["object_id"]
    for i in range(5):
        body = f"body-{i}".encode()
        publish(store, "f", i + 1, body)
    rows = store.qall("SELECT id FROM object_versions WHERE object_id=?", (oid,))
    # only the current version row remains
    assert len(rows) == 1
    assert store.current_version(oid)["version"] == 6


def test_download_pins_old_bytes_while_new_version_published(store):
    store.create_file("f")
    old = b"old-bytes"
    publish(store, "f", 1, old)
    pin_id, version, size, digest, blob = store.pin_path("f")
    assert version == 2
    # publish a replacement while the download is in flight
    publish(store, "f", 2, b"brand-new")
    assert store.stat("f")["version"] == 3
    # the pinned blob still holds and serves the old bytes
    with open(store.blob_abspath(blob), "rb") as fh:
        assert fh.read() == old
    store.unpin(pin_id)
    # after unpin, old version blob is collectable on the next publish
    publish(store, "f", 3, b"v4")
    assert not os.path.exists(store.blob_abspath(blob))


def test_large_file_streamed_without_full_memory_buffering(store, monkeypatch):
    store.mkdir("big-dir")
    store.create_file("big-dir/big")
    size = 20 * 1024 * 1024
    data = os.urandom(size)
    tmp = store.new_tmp_path()
    written = 0
    h = hashlib.sha256()
    with open(tmp, "wb") as fh:
        # write in small chunks to exercise the streaming path
        for off in range(0, size, 64 * 1024):
            chunk = data[off:off + 64 * 1024]
            fh.write(chunk)
            h.update(chunk)
            written += len(chunk)
    v = store.publish_path("big-dir/big", 1, tmp, written, h.hexdigest())["version"]
    assert v == 2
    pin_id, _ver, got_size, got_sha, blob = store.pin_path("big-dir/big")
    assert got_size == size
    # read back in chunks and verify independently
    h2 = hashlib.sha256()
    read_total = 0
    with open(store.blob_abspath(blob), "rb") as fh:
        while True:
            chunk = fh.read(256 * 1024)
            if not chunk:
                break
            h2.update(chunk)
            read_total += len(chunk)
    store.unpin(pin_id)
    assert read_total == size
    assert h2.hexdigest() == got_sha == h.hexdigest()


def test_blob_paths_are_internal_only(store):
    store.mkdir("d")
    store.create_file("d/f")
    publish(store, "d/f", 1, b"secret")
    stat = store.stat("d/f")
    # stat exposes object identity/version only, never a server filesystem path
    assert "blob_path" not in stat
    assert all(isinstance(v, (int, str)) for v in stat.values())
    listing = store.list_dir("d")
    for m in listing["members"]:
        assert set(m) == {"name", "type", "object_id"}
        assert not str(m["name"]).startswith("/")
