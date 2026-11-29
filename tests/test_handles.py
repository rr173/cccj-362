"""Persistent handle semantics and object-identity guarantees."""

import os

import pytest

from wsbackend.errors import NotFound
from wsbackend.store import Store


def _publish(store, obj_id, version, data: bytes):
    tmp = store.new_tmp_path()
    with open(tmp, "wb") as fh:
        fh.write(data)
    import hashlib
    return store.publish_version(
        obj_id=obj_id, expected_version=version, tmp_abs=tmp,
        size=len(data), sha256=hashlib.sha256(data).hexdigest())


def test_handle_pins_object_through_rename_swap_delete_recreate(store):
    store.mkdir("d")
    store.create_file("d/f")
    original = store.stat("d/f")
    handle = store.open_handle("d/f")["handle"]

    # rename away
    store.move("d/f", "d/f-renamed")
    assert store.stat_handle(handle)["object_id"] == original["object_id"]

    # swap with another file, then recreate a *new* file at the old path
    store.create_file("d/g")
    store.swap("d/f-renamed", "d/g")
    store.create_file("d/f")
    new_same_name = store.stat("d/f")
    assert new_same_name["object_id"] != original["object_id"]
    # the old handle must never point at the newly created same-named object
    assert store.stat_handle(handle)["object_id"] == original["object_id"]

    # delete every name of the original object
    store.delete("d/g")  # original object now lives under this name
    with pytest.raises(NotFound):
        store.stat("d/g")
    # handle still resolves and the object is writable with no names
    pinned = store.stat_handle(handle)
    assert pinned["object_id"] == original["object_id"]
    new_v = _publish(store, original["object_id"], pinned["version"], b"after-delete")
    assert new_v == pinned["version"] + 1
    assert store.stat_handle(handle)["version"] == new_v


def test_last_handle_close_reclaims_object_and_blob(store):
    store.mkdir("d")
    store.create_file("d/f")
    oid = store.stat("d/f")["object_id"]
    h1 = store.open_handle("d/f")["handle"]
    h2 = store.open_handle("d/f")["handle"]
    store.delete("d/f")  # last name gone, two handles keep it alive

    assert store.stat_handle(h1)["object_id"] == oid
    store.close_handle(h1)
    # still alive via h2
    assert store.stat_handle(h2)["object_id"] == oid
    store.close_handle(h2)
    with pytest.raises(NotFound):
        store.stat_handle(h2)
    # object row physically gone
    assert store.q("SELECT 1 FROM objects WHERE id=?", (oid,)) is None
    # blob files physically removed
    for dirpath, _dirs, files in os.walk(store.blobs_dir):
        assert files == [] or all(False for _ in files)
    remaining = []
    for dirpath, _d, files in os.walk(store.blobs_dir):
        remaining.extend(os.path.join(dirpath, f) for f in files)
    assert remaining == []


def test_close_is_idempotent_and_retriable(store):
    store.create_file("f")
    h = store.open_handle("f")["handle"]
    assert store.close_handle(h)["closed"] == h
    # retried close after network retry
    assert store.close_handle(h)["closed"] == h
    with pytest.raises(NotFound):
        store.stat_handle(h)


def test_handles_survive_process_restart(store, ws_root):
    store.mkdir("d")
    store.create_file("d/f")
    oid = store.stat("d/f")["object_id"]
    h = store.open_handle("d/f")["handle"]
    store.close_handle  # noop reference

    # simulate a brand-new web process opening the same workspace
    reopened_store = Store(ws_root)
    info = reopened_store.stat_handle(h)
    assert info["object_id"] == oid
    assert reopened_store.close_handle(h)["closed"] == h


def test_handle_cannot_open_directory(store):
    store.mkdir("d")
    from wsbackend.errors import Conflict
    with pytest.raises(Conflict):
        store.open_handle("d")


def test_hardlink_writes_are_same_object_and_handle_keeps_pace(store):
    store.create_file("a")
    store.make_hardlink("a", "b")
    h = store.open_handle("a")["handle"]
    oid = store.stat("a")["object_id"]
    v = store.stat("a")["version"]
    _publish(store, oid, v, b"via-link-b")
    # both names and the handle observe the same new version
    assert store.stat("a")["version"] == v + 1
    assert store.stat("b")["version"] == v + 1
    assert store.stat_handle(h)["version"] == v + 1
