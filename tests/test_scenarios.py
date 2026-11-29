"""Focused scenarios named in the requirements.

* swapping whole directories (independent byte model),
* recreating a deleted path must not alias an old open handle,
* cross-hard-link competing writes,
* writing through a handle after the last name is removed,
* replacing content while a download is in flight,
* physical reclamation of the backing file.
"""

import hashlib
import os

import pytest

from wsbackend.errors import Conflict, NotFound


def spool(store, data):
    tmp = store.new_tmp_path()
    with open(tmp, "wb") as fh:
        fh.write(data)
    return tmp, hashlib.sha256(data).hexdigest()


def write_path(store, path, expected, data):
    tmp, digest = spool(store, data)
    return store.publish_path(path, expected, tmp, len(data), digest)["version"]


def test_directory_swap_independent_byte_model(store):
    # Two small directories, each with independently tracked byte contents.
    store.mkdir("left"); store.mkdir("right")
    store.create_file("left/a")
    store.create_file("left/b")
    store.create_file("right/c")
    contents = {
        "left/a": b"AAAA", "left/b": b"BBBB", "right/c": b"CCCC",
    }
    versions = {}
    for path, body in contents.items():
        versions[path] = write_path(store, path, 1, body)

    store.swap("left", "right")
    # Directory names stay, their member sets are exchanged wholesale.
    assert {m["name"] for m in store.list_dir("left")["members"]} == {"c"}
    assert {m["name"] for m in store.list_dir("right")["members"]} == {"a", "b"}
    # Every moved file keeps its exact byte content and version.
    pin_id, _v, size, digest, blob = store.pin_path("left/c")
    with open(store.blob_abspath(blob), "rb") as fh:
        assert fh.read() == b"CCCC"
    assert size == 4 and digest == hashlib.sha256(b"CCCC").hexdigest()
    store.unpin(pin_id)
    for path, body in (("right/a", b"AAAA"), ("right/b", b"BBBB")):
        pin_id, _v, size, digest, blob = store.pin_path(path)
        with open(store.blob_abspath(blob), "rb") as fh:
            assert fh.read() == body
        store.unpin(pin_id)


def test_recreated_path_never_aliases_old_handle(store):
    store.create_file("doc")
    write_path(store, "doc", 1, b"version-one")
    h = store.open_handle("doc")["handle"]
    old_oid = store.stat("doc")["object_id"]

    store.delete("doc")
    store.create_file("doc")  # brand new object at the same logical path
    write_path(store, "doc", 1, b"totally-different")
    new_oid = store.stat("doc")["object_id"]
    assert new_oid != old_oid

    # old handle still reads the old object's bytes, never the new file's
    pin_id, _v, _s, _sha, blob = store.pin_handle(h)
    with open(store.blob_abspath(blob), "rb") as fh:
        assert fh.read() == b"version-one"
    store.unpin(pin_id)


def test_cross_hardlink_competing_writes_one_winner(store):
    store.create_file("x")
    store.make_hardlink("x", "y")
    oid = store.stat("x")["object_id"]
    bodies = (b"from-x", b"from-y")
    outcomes = []
    for body in bodies:
        tmp = store.new_tmp_path()
        with open(tmp, "wb") as fh:
            fh.write(body)
        try:
            v = store.publish_version(
                obj_id=oid, expected_version=1, tmp_abs=tmp,
                size=len(body), sha256=hashlib.sha256(body).hexdigest())
            outcomes.append(("ok", v, body))
        except Conflict as exc:
            outcomes.append(("conflict", exc.code, body))
    assert sorted(o[0] for o in outcomes) == ["conflict", "ok"]
    winner = next(o for o in outcomes if o[0] == "ok")
    # both hard links expose the single winning byte sequence
    for name in ("x", "y"):
        pin_id, _v, _s, digest, blob = store.pin_path(name)
        with open(store.blob_abspath(blob), "rb") as fh:
            assert fh.read() == winner[2]
        assert digest == hashlib.sha256(winner[2]).hexdigest()
        store.unpin(pin_id)
    assert store.stat("x")["version"] == store.stat("y")["version"] == 2


def test_handle_write_after_last_name_removed_then_reclaim(store):
    store.create_file("lonely")
    oid = store.stat("lonely")["object_id"]
    h = store.open_handle("lonely")["handle"]
    store.delete("lonely")  # last name gone

    info = store.stat_handle(h)
    body = b"written-while-nameless"
    tmp, digest = spool(store, body)
    new_v = store.publish_handle(
        h, info["version"], tmp, len(body), digest)["version"]
    assert new_v == info["version"] + 1

    # blob physically present while the handle is open
    pin_id, _v, size, _sha, blob = store.pin_handle(h)
    assert os.path.exists(store.blob_abspath(blob))
    store.unpin(pin_id)
    store.close_handle(h)
    # after the last handle closes, the object and all its blobs are reclaimed
    assert store.q("SELECT 1 FROM objects WHERE id=?", (oid,)) is None
    leftover = []
    for _dp, _dn, files in os.walk(store.blobs_dir):
        leftover.extend(files)
    assert leftover == []


def test_replacement_during_in_flight_download_pins_old_bytes(store):
    store.create_file("moving")
    write_path(store, "moving", 1, b"old" * 100)
    # reader starts and pins the current version
    pin_id, version, size, digest, blob = store.pin_path("moving")
    assert version == 2
    # writer replaces the object concurrently (new version committed)
    write_path(store, "moving", 2, b"new" * 100)
    assert store.stat("moving")["version"] == 3
    # the in-flight reader still finishes the exact old bytes from its pin
    with open(store.blob_abspath(blob), "rb") as fh:
        old_bytes = fh.read()
    assert old_bytes == b"old" * 100
    assert len(old_bytes) == size
    assert hashlib.sha256(old_bytes).hexdigest() == digest
    store.unpin(pin_id)
    # once the pin is dropped, a further publish collects the unpinned old blob
    old_blob_abs = store.blob_abspath(blob)
    write_path(store, "moving", 3, b"v4")
    assert not os.path.exists(old_blob_abs)


def test_physical_blob_reclamation_on_delete_and_close(store):
    store.create_file("temp-file")
    write_path(store, "temp-file", 1, b"disposable")
    stat = store.stat("temp-file")
    # locate the backing file through an internal pin, then release it
    pin_id, _v, _s, _sha, blob = store.pin_path("temp-file")
    backing = store.blob_abspath(blob)
    store.unpin(pin_id)
    assert os.path.exists(backing)

    h = store.open_handle("temp-file")["handle"]
    store.delete("temp-file")
    # name gone but handle keeps the object (and its blob) alive
    assert os.path.exists(backing)
    store.close_handle(h)
    assert not os.path.exists(backing)
    assert stat["object_id"] is not None  # sanity: stat was captured earlier
