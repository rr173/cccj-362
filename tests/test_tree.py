"""Structural tree semantics: links, moves, swaps, cycles, deletes."""

import pytest

from wsbackend.errors import Conflict, InvalidPath, NotFound
from wsbackend.store import DIR, FILE


def build(store):
    for p in ("a", "a/sub", "a/sub/deep", "b", "b/other"):
        store.mkdir(p)
    store.create_file("a/sub/deep/f1")
    store.create_file("b/other/f2")


def test_mkdir_and_listing_is_point_in_time(store):
    store.mkdir("d")
    store.mkdir("d/child1")
    store.mkdir("d/child2")
    store.create_file("d/file1")
    listing = store.list_dir("d")
    names = [m["name"] for m in listing["members"]]
    assert names == ["child1", "child2", "file1"]
    # every member carries a type and stable object id
    assert {m["type"] for m in listing["members"]} == {DIR, FILE}


def test_mkdir_conflict_and_missing_parent(store):
    store.mkdir("d")
    with pytest.raises(Conflict):
        store.mkdir("d")
    with pytest.raises(NotFound):
        store.mkdir("nope/child")


def test_directory_hardlink_rejected(store):
    build(store)
    with pytest.raises(Conflict) as ei:
        store.make_hardlink("a", "b/a-copy")
    assert ei.value.code == "dir_hardlink"


def test_file_hardlink_shares_object(store):
    build(store)
    f1 = store.stat("a/sub/deep/f1")
    out = store.make_hardlink("a/sub/deep/f1", "b/link-to-f1")
    assert out["object_id"] == f1["object_id"]
    assert store.stat("b/link-to-f1")["object_id"] == f1["object_id"]
    # a third name
    store.make_hardlink("b/link-to-f1", "a/third-name")
    assert store.stat("a/third-name")["object_id"] == f1["object_id"]


def test_hardlink_destination_must_not_exist(store):
    build(store)
    with pytest.raises(Conflict):
        store.make_hardlink("a/sub/deep/f1", "b/other/f2")


def test_move_file_and_directory(store):
    build(store)
    store.move("a/sub/deep/f1", "b/moved-f1")
    with pytest.raises(NotFound):
        store.stat("a/sub/deep/f1")
    assert store.stat("b/moved-f1")["type"] == FILE
    # directory moves with its internal subtree intact
    store.move("a/sub", "b/other/moved-sub")
    assert store.stat("b/other/moved-sub/deep")["type"] == DIR


def test_move_cycle_rejected(store):
    build(store)
    with pytest.raises(Conflict) as ei:
        store.move("a", "a/sub/self-inside")
    assert ei.value.code == "ancestor_cycle"
    with pytest.raises(Conflict) as ei:
        store.move("a/sub", "a/sub/deep/x")
    assert ei.value.code == "ancestor_cycle"
    # tree untouched after rejection
    assert store.stat("a/sub/deep")["type"] == DIR


def test_move_onto_existing_destination_rejected(store):
    build(store)
    with pytest.raises(Conflict):
        store.move("a/sub/deep/f1", "b/other/f2")


def test_swap_file_and_directory_atomic_names(store):
    build(store)
    f1_id = store.stat("a/sub/deep/f1")["object_id"]
    f2_id = store.stat("b/other/f2")["object_id"]
    store.swap("a/sub", "b/other/f2")
    # Names exchanged: the path "a/sub" now names the former f2 *file*, and
    # "b/other/f2" now names the former sub *directory* with its subtree.
    assert store.stat("a/sub")["type"] == FILE
    assert store.stat("a/sub")["object_id"] == f2_id
    moved_dir = store.stat("b/other/f2")
    assert moved_dir["type"] == DIR
    # the directory's internal subtree moved as a whole
    assert store.stat("b/other/f2/deep/f1")["object_id"] == f1_id


def test_swap_two_files_same_parent(store):
    build(store)
    store.create_file("d-x") if False else None
    store.mkdir("p")
    store.create_file("p/x")
    store.create_file("p/y")
    x_id = store.stat("p/x")["object_id"]
    y_id = store.stat("p/y")["object_id"]
    store.swap("p/x", "p/y")
    assert store.stat("p/x")["object_id"] == y_id
    assert store.stat("p/y")["object_id"] == x_id


def test_swap_ancestor_rejected_both_directions(store):
    build(store)
    for a, b in [("a", "a/sub"), ("a/sub", "a"),
                 ("a", "a/sub/deep"), ("a/sub/deep", "a")]:
        with pytest.raises(Conflict) as ei:
            store.swap(a, b)
        assert ei.value.code == "ancestor_relation"
        # nothing mutated
        assert store.stat("a/sub")["type"] == DIR


def test_swap_same_path_rejected(store):
    build(store)
    with pytest.raises(Conflict):
        store.swap("a", "a")


def test_delete_file_and_empty_dir(store):
    build(store)
    store.delete("b/other/f2")
    with pytest.raises(NotFound):
        store.stat("b/other/f2")
    store.delete("b/other")
    assert [m["name"] for m in store.list_dir("b")["members"]] == []


def test_delete_nonempty_directory_rejected(store):
    build(store)
    with pytest.raises(Conflict) as ei:
        store.delete("a")
    assert ei.value.code == "dir_not_empty"


def test_removing_one_hardlink_name_keeps_others(store):
    build(store)
    oid = store.stat("a/sub/deep/f1")["object_id"]
    store.make_hardlink("a/sub/deep/f1", "f1-link")
    store.delete("a/sub/deep/f1")
    assert store.stat("f1-link")["object_id"] == oid


def test_root_protected(store):
    with pytest.raises(InvalidPath):
        store.delete("")
    with pytest.raises(InvalidPath):
        store.swap("", "a")
    with pytest.raises(InvalidPath):
        store.mkdir("")


def test_path_traversal_rejected(store):
    for bad in ("../etc/passwd", "a/../../x", "a/../b"):
        with pytest.raises(InvalidPath):
            store.stat(bad)
