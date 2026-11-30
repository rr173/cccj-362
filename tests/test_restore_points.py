"""Restore-point semantics: save, restore, delete, idempotency, recovery.

Each test is an independent, re-runnable scenario against a fresh workspace.
"""

import hashlib
import multiprocessing as mp
import os
import sys
import threading
import time

import pytest

from wsbackend.errors import Conflict, InvalidPath, NotFound
from wsbackend.store import DIR, Store

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def spool(store, data: bytes) -> tuple[str, str]:
    tmp = store.new_tmp_path()
    with open(tmp, "wb") as fh:
        fh.write(data)
    return tmp, hashlib.sha256(data).hexdigest()


def write(store, path, expected, data):
    tmp, digest = spool(store, data)
    return store.publish_path(path, expected, tmp, len(data), digest)["version"]


def read(store, path) -> bytes:
    pin_id, _v, _s, _sha, blob = store.pin_path(path)
    try:
        with open(store.blob_abspath(blob), "rb") as fh:
            return fh.read()
    finally:
        store.unpin(pin_id)


def snapshot_files(store) -> list[str]:
    root = os.path.join(store.root, "snap")
    found = []
    for dp, _d, files in os.walk(root):
        for f in files:
            found.append(os.path.join(dp, f))
    return found


def members(store, path) -> set[str]:
    return {m["name"] for m in store.list_dir(path)["members"]}


def build_tree(store):
    """A tree with an internal hard link, an external link and equal bytes."""
    store.mkdir("src")
    store.mkdir("src/empty")
    store.create_file("src/a")
    write(store, "src/a", 1, b"alpha")
    store.create_file("src/b")
    write(store, "src/b", 1, b"beta")
    store.create_file("src/same")
    write(store, "src/same", 1, b"alpha")  # same bytes, distinct object
    store.make_hardlink("src/a", "src/a-link")  # internal link
    store.create_file("outside")
    write(store, "outside", 1, b"external")
    store.make_hardlink("outside", "src/from-outside")  # external link


# ---------------------------------------------------------------- save/restore


def test_save_then_restore_preserves_names_bytes_and_empty_dirs(store):
    build_tree(store)
    point = store.save_restore_point("src")
    assert point["files"] == 4 and point["directories"] == 2

    store.move("src/a", "src/a-moved")
    write(store, "src/b", store.stat("src/b")["version"], b"changed")
    store.delete("src/a-link")
    store.mkdir("src/new-dir")

    receipt = store.restore_restore_point(point["id"], "src", "req-1")
    assert receipt["target"] == "src"
    assert members(store, "src") == {
        "empty", "a", "a-link", "b", "same", "from-outside"}
    assert store.stat("src/empty")["type"] == DIR
    assert read(store, "src/a") == b"alpha"
    assert read(store, "src/b") == b"beta"


def test_restored_tree_has_new_objects_with_hardlink_groups(store):
    build_tree(store)
    point = store.save_restore_point("src")
    store.restore_restore_point(point["id"], "src", "req-link")

    a_id = store.stat("src/a")["object_id"]
    outside_id = store.stat("outside")["object_id"]
    # the saved internal link is still one object
    assert store.stat("src/a-link")["object_id"] == a_id
    # A name inside the tree that was a hard link of an outside file is
    # recorded by the point as an ordinary single-name file: only names
    # inside the saved tree form hard-link groups. The restore makes a
    # brand-new object for it, unrelated to the outside object, which keeps
    # its identity and bytes.
    from_outside_id = store.stat("src/from-outside")["object_id"]
    assert from_outside_id != a_id
    assert from_outside_id != outside_id
    assert read(store, "src/from-outside") == b"external"
    assert store.stat("outside")["object_id"] == outside_id
    # equal bytes in *different* saved objects stay unrelated
    assert store.stat("src/same")["object_id"] != a_id
    # new objects start at version 1
    for name in ("a", "b", "same", "from-outside"):
        assert store.stat(f"src/{name}")["version"] == 1
    # editing through one name is visible through its sibling link, and the
    # restored tree never reaches the outside object
    write(store, "src/a", 1, b"edited")
    write(store, "src/from-outside", 1, b"edited-outside")
    assert read(store, "src/a-link") == b"edited"
    assert read(store, "src/same") == b"alpha"
    assert read(store, "outside") == b"external"


def test_restore_survives_source_rename_write_and_delete(store):
    build_tree(store)
    point = store.save_restore_point("src")
    # a write through the external hard link mutates the old file object
    write(store, "outside", 2, b"rewritten-outside")
    # rename the saved tree, then destroy it
    store.move("src", "renamed")
    store.move("renamed/a", "renamed/a2")
    store.delete("renamed/a2")
    store.mkdir("target")
    receipt = store.restore_restore_point(point["id"], "target", "req-late")
    assert receipt["target"] == "target"
    assert members(store, "target") == {
        "empty", "a", "a-link", "b", "same", "from-outside"}
    assert read(store, "target/a") == b"alpha"
    assert store.stat("target/a")["version"] == 1


def test_restore_point_survives_process_restart(store, ws_root):
    build_tree(store)
    point = store.save_restore_point("src")
    store.move("src", "moved")
    s2 = Store(ws_root)
    points = s2.list_restore_points()["restore_points"]
    assert any(p["id"] == point["id"] for p in points)
    receipt = s2.restore_restore_point(point["id"], "moved", "req-restart")
    assert receipt["object_id"] == s2.stat("moved")["object_id"]
    assert read(s2, "moved/a") == b"alpha"


def test_restore_clears_names_absent_from_the_point(store):
    store.mkdir("dst")
    store.create_file("dst/stale")
    write(store, "dst/stale", 1, b"old")
    # the replaced directory object itself is what the receipt reports
    old_dir_id = store.stat("dst")["object_id"]
    store.mkdir("src")
    store.create_file("src/f")
    write(store, "src/f", 1, b"new")
    point = store.save_restore_point("src")
    receipt = store.restore_restore_point(point["id"], "dst", "req-replace")
    assert members(store, "dst") == {"f"}
    assert receipt["replaced_object_id"] == old_dir_id
    # the whole old subtree (including its stale file) was reclaimed
    assert store.q("SELECT 1 FROM objects WHERE id=?", (old_dir_id,)) is None
    assert store.q(
        "SELECT 1 FROM entries WHERE parent_id=?", (old_dir_id,)) is None
    assert store.stat("dst/f")["version"] == 1


def test_repeated_restores_are_independent(store):
    build_tree(store)
    point = store.save_restore_point("src")
    store.mkdir("t1")
    store.mkdir("t2")
    r1 = store.restore_restore_point(point["id"], "t1", "req-a")
    r2 = store.restore_restore_point(point["id"], "t2", "req-b")
    assert r1["object_id"] != r2["object_id"]
    assert store.stat("t1/a")["object_id"] != store.stat("t2/a")["object_id"]
    write(store, "t1/a", 1, b"one")
    assert read(store, "t2/a") == b"alpha"
    assert read(store, "t2/a-link") == b"alpha"
    # and the point itself is untouched by both restores and edits
    store.mkdir("t3")
    assert read(store, store.restore_restore_point(
        point["id"], "t3", "req-c")["target"] + "/a") == b"alpha"


def test_restore_of_empty_directory_tree(store):
    store.mkdir("src")
    store.mkdir("src/only-empty")
    point = store.save_restore_point("src")
    store.mkdir("dst")
    store.create_file("dst/stale")
    store.restore_restore_point(point["id"], "dst", "r-empty")
    assert members(store, "dst") == {"only-empty"}
    assert store.stat("dst/only-empty")["type"] == DIR


# --------------------------------------------------------------- idempotency


def test_request_id_returns_original_receipt_after_target_edit(store):
    build_tree(store)
    point = store.save_restore_point("src")
    first = store.restore_restore_point(point["id"], "src", "same-id")
    write(store, "src/a", 1, b"post-edit")
    second = store.restore_restore_point(point["id"], "src", "same-id")
    assert second == first
    assert read(store, "src/a") == b"post-edit"  # not restored again


def test_request_id_returns_receipt_after_point_deleted(store):
    build_tree(store)
    point = store.save_restore_point("src")
    first = store.restore_restore_point(point["id"], "src", "kept")
    store.delete_restore_point(point["id"])
    assert store.list_restore_points()["restore_points"] == []
    # retry of the committed request still succeeds with its receipt
    assert store.restore_restore_point(point["id"], "src", "kept") == first
    # a new restore of the deleted point is refused
    with pytest.raises(NotFound):
        store.restore_restore_point(point["id"], "src", "fresh")


def test_committed_request_id_with_different_parameters_conflicts(store):
    store.mkdir("a")
    store.mkdir("b")
    store.create_file("a/f")
    point = store.save_restore_point("a")
    store.restore_restore_point(point["id"], "b", "rid")
    with pytest.raises(Conflict) as ei:
        store.restore_restore_point(point["id"], "a", "rid")
    assert ei.value.code == "request_conflict"
    # still idempotent with the original parameters
    assert store.restore_restore_point(point["id"], "b", "rid")["target"] == "b"


# ------------------------------------------------------ delete and reclamation


def test_delete_point_unlinks_content_but_keeps_restored_files(store):
    store.mkdir("src")
    store.create_file("src/big")
    write(store, "src/big", 1, b"payload")
    point = store.save_restore_point("src")
    store.mkdir("dst")
    store.restore_restore_point(point["id"], "dst", "r1")
    restored_id = store.stat("dst/big")["object_id"]
    store.delete_restore_point(point["id"])
    assert snapshot_files(store) == []
    # the spliced workspace object is independent of the point
    assert store.stat("dst/big")["object_id"] == restored_id
    assert read(store, "dst/big") == b"payload"
    write(store, "dst/big", 1, b"still-writable")
    assert read(store, "dst/big") == b"still-writable"


def test_startup_sweeps_orphan_snapshot_content_and_staging(store, ws_root):
    build_tree(store)
    point = store.save_restore_point("src")
    sub = os.path.join(store.snap_dir, "07")
    os.makedirs(sub, exist_ok=True)
    orphan = os.path.join(sub, "12345")
    with open(orphan, "wb") as fh:
        fh.write(b"orphan")
    staging = os.path.join(store.snap_dir, "staging", "dead-save")
    os.makedirs(staging, exist_ok=True)
    with open(os.path.join(staging, "part"), "wb") as fh:
        fh.write(b"partial")
    old_ts = time.time() - 3600 - 60
    os.utime(os.path.join(staging, "part"), (old_ts, old_ts))
    os.utime(staging, (old_ts, old_ts))
    s2 = Store(ws_root)
    assert not os.path.exists(orphan)
    assert not os.path.exists(staging)
    # the real point survives the sweep and still restores
    assert read(s2, "src/b") == b"beta"
    s2.restore_restore_point(point["id"], "src", "after-sweep")


def test_failed_restore_leaves_no_prepared_content(store):
    store.mkdir("src")
    store.create_file("src/f")
    write(store, "src/f", 1, b"v")
    point = store.save_restore_point("src")
    store.create_file("dst")  # target is a file -> rejected at commit
    before = snapshot_files(store)
    with pytest.raises(Conflict):
        store.restore_restore_point(point["id"], "dst", "will-fail")
    assert snapshot_files(store) == before
    staging = os.path.join(store.snap_dir, "staging")
    assert not os.path.isdir(staging) or not os.listdir(staging)


def test_invalid_targets_and_points_are_rejected(store):
    store.mkdir("src")
    store.create_file("src/f")
    write(store, "src/f", 1, b"x")
    point = store.save_restore_point("src")
    before = read(store, "src/f")
    with pytest.raises(Conflict):
        store.restore_restore_point(point["id"], "src/f", "bad-file-target")
    with pytest.raises(NotFound):
        store.restore_restore_point(point["id"], "missing", "bad-missing")
    with pytest.raises(NotFound):
        store.restore_restore_point("no-such-point", "src", "bad-point")
    with pytest.raises(InvalidPath):
        store.restore_restore_point(point["id"], "", "bad-root")
    assert read(store, "src/f") == before


def test_save_rejects_root_file_and_missing_paths(store):
    with pytest.raises(InvalidPath):
        store.save_restore_point("")
    store.create_file("f")
    with pytest.raises(Conflict):
        store.save_restore_point("f")
    with pytest.raises(NotFound):
        store.save_restore_point("nope")


# ----------------------------------------------- interaction with live objects


def test_open_handle_and_outside_link_survive_restore(store):
    store.mkdir("src")
    store.create_file("src/f")
    write(store, "src/f", 1, b"original")
    handle = store.open_handle("src/f")["handle"]
    old_id = store.stat("src/f")["object_id"]
    store.make_hardlink("src/f", "alias-outside")
    point = store.save_restore_point("src")
    store.restore_restore_point(point["id"], "src", "r-handle")
    # handle and outside link still name the original object
    assert store.stat_handle(handle)["object_id"] == old_id
    assert store.stat("alias-outside")["object_id"] == old_id
    # writing through the old handle does not touch the restored tree
    write(store, "alias-outside", 2, b"old-object-edit")
    assert store.stat_handle(handle)["version"] == 3
    assert read(store, "src/f") == b"original"
    assert store.stat("src/f")["version"] == 1


def test_in_flight_download_keeps_old_bytes_through_restore(store):
    store.mkdir("src")
    store.create_file("src/f")
    write(store, "src/f", 1, b"old" * 1000)
    pin_id, _v, size, digest, blob = store.pin_path("src/f")
    point = store.save_restore_point("src")
    store.restore_restore_point(point["id"], "src", "r-pin")
    # the pinned blob still serves the bytes the download started with
    with open(store.blob_abspath(blob), "rb") as fh:
        data = fh.read()
    assert data == b"old" * 1000
    assert hashlib.sha256(data).hexdigest() == digest
    store.unpin(pin_id)
    assert read(store, "src/f") == b"old" * 1000


# -------------------------------------------------------------- concurrency


def test_restore_content_copy_does_not_block_other_directories(store, monkeypatch):
    """Copying restore content holds no tree lock; writes elsewhere proceed.

    The first content copy is paused until an unrelated write completes,
    proving the write was not serialised behind the restore.
    """
    store.mkdir("src")
    store.create_file("src/f")
    write(store, "src/f", 1, b"x" * 1024)
    point = store.save_restore_point("src")
    store.mkdir("dst")
    store.mkdir("elsewhere")
    store.create_file("elsewhere/unrelated")

    copied = threading.Event()
    proceed = threading.Event()
    original = store._copy_blob

    def slow_copy(src, dst):
        if not copied.is_set():
            copied.set()
            assert proceed.wait(10)
        return original(src, dst)

    monkeypatch.setattr(store, "_copy_blob", slow_copy)
    outcome = {}

    def restore():
        try:
            outcome["receipt"] = store.restore_restore_point(
                point["id"], "dst", "r-parallel")
        except Exception as exc:  # pragma: no cover - failure signal
            outcome["error"] = exc

    t = threading.Thread(target=restore)
    t.start()
    assert copied.wait(10)
    # a directory that the restore does *not* touch accepts a write while
    # the copy is paused, so the copy holds no tree lock
    write(store, "elsewhere/unrelated", 1, b"during-copy")
    proceed.set()
    t.join(20)
    assert "error" not in outcome, outcome.get("error")
    assert read(store, "dst/f") == b"x" * 1024
    assert read(store, "elsewhere/unrelated") == b"during-copy"


def _pin_worker(ws_root, path, queue, release):
    s = Store(ws_root)
    pin_id, version, size, sha, blob = s.pin_path(path)
    queue.put((pin_id, version, size, sha, blob))
    assert release.wait(60)
    # finish the "download" after the restore has committed
    with open(s.blob_abspath(blob), "rb") as fh:
        data = fh.read()
    assert hashlib.sha256(data).hexdigest() == sha
    s.unpin(pin_id)
    queue.put(("done", len(data)))


def test_in_flight_download_across_processes_survives_restore(store, ws_root):
    store.mkdir("src")
    store.create_file("src/f")
    payload = os.urandom(200_000)
    write(store, "src/f", 1, payload)
    point = store.save_restore_point("src")

    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    release = ctx.Event()
    p = ctx.Process(target=_pin_worker, args=(ws_root, "src/f", queue, release))
    p.start()
    pin_id, version, size, sha, blob = queue.get(timeout=30)
    assert sha == hashlib.sha256(payload).hexdigest()

    # replace the whole directory while the reader holds its pin
    store.restore_restore_point(point["id"], "src", "restore-during-download")
    release.set()
    status, length = queue.get(timeout=60)
    p.join(60)
    assert p.exitcode == 0
    assert status == "done" and length == len(payload)
    # the restored tree holds independent content, not the pinned object
    assert read(store, "src/f") == payload
    assert store.stat("src/f")["version"] == 1


def _worker(ws_root, kind, point_id, queue):
    import traceback
    try:
        s = Store(ws_root)
        # Every kind below acts on names disjoint from the others, so the
        # final state is the same for every complete-operation order; the
        # point of the test is that none of them overlaps a restore.
        if kind == "restore":
            s.restore_restore_point(point_id, "src", "concurrent-restore")
        elif kind == "move":
            s.move("p/x", "p/x-moved")
        elif kind == "swap":
            s.swap("q/sw1", "q/sw2")
        elif kind == "link":
            s.make_hardlink("q/lk", "q/lk-link")
        elif kind == "write":
            body = b"written-concurrently"
            tmp = s.new_tmp_path()
            with open(tmp, "wb") as fh:
                fh.write(body)
            s.publish_path("q/wr", 1, tmp, len(body),
                           hashlib.sha256(body).hexdigest())
        else:
            raise AssertionError(kind)
        queue.put((kind, None))
    except Exception:
        queue.put((kind, traceback.format_exc()))


def _prepare_for_concurrency(store):
    build_tree(store)
    point = store.save_restore_point("src")
    store.mkdir("p")
    store.mkdir("q")
    for name in ("x", "sw1", "sw2", "lk", "wr"):
        if name == "x":
            store.create_file("p/x")
        else:
            store.create_file(f"q/{name}")
    return point


def test_restore_serialises_with_moves_swaps_links_and_publishes(store, ws_root):
    point = _prepare_for_concurrency(store)
    sw1_id = store.stat("q/sw1")["object_id"]
    sw2_id = store.stat("q/sw2")["object_id"]
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    kinds = ("restore", "move", "swap", "link", "write")
    procs = [ctx.Process(target=_worker, args=(ws_root, k, point["id"], queue))
             for k in kinds]
    for p in procs:
        p.start()
    results = [queue.get(timeout=120) for _ in procs]
    for p in procs:
        p.join(120)
        assert p.exitcode == 0
    failures = [r for r in results if r[1] is not None]
    assert not failures, failures

    # The restore is one whole operation: the whole tree appears exactly.
    assert members(store, "src") == {
        "empty", "a", "a-link", "b", "same", "from-outside"}
    assert read(store, "src/a") == b"alpha"
    # The other operations each landed whole, independently of the order.
    assert members(store, "p") == {"x-moved"}
    assert members(store, "q") == {"sw1", "sw2", "lk", "lk-link", "wr"}
    # the swap exchanged the two names' objects
    assert store.stat("q/sw1")["object_id"] == sw2_id
    assert store.stat("q/sw2")["object_id"] == sw1_id
    # the link shares the object of the name it was created from
    assert store.stat("q/lk")["object_id"] == store.stat("q/lk-link")["object_id"]
    # the publish started and committed independently of the restore
    assert read(store, "q/wr") == b"written-concurrently"
    # No snapshot staging directory is left behind
    staging = os.path.join(store.snap_dir, "staging")
    assert not os.path.isdir(staging) or not os.listdir(staging)


# ------------------------------------------------------------------- HTTP


def _saver(ws_root, path, queue):
    import traceback
    try:
        s = Store(ws_root)
        queue.put(("ok", s.save_restore_point(path)["id"]))
    except Exception:
        queue.put(("error", traceback.format_exc()))


def test_concurrent_saves_from_separate_processes(store, ws_root):
    """Simultaneous saves serialise on the snapshot database and stay whole."""
    store.mkdir("src")
    store.create_file("src/f")
    write(store, "src/f", 1, b"shared-content")
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = [ctx.Process(target=_saver, args=(ws_root, "src", queue))
             for _ in range(4)]
    for p in procs:
        p.start()
    results = [queue.get(timeout=60) for _ in procs]
    for p in procs:
        p.join(60)
        assert p.exitcode == 0
    assert all(r[0] == "ok" for r in results), results
    ids = {r[1] for r in results}
    assert len(ids) == 4
    s2 = Store(ws_root)
    assert len(s2.list_restore_points()["restore_points"]) == 4
    # every point restores independently and reads the same bytes
    for pid in sorted(ids):
        target = f"t-{pid[-6:]}"
        s2.mkdir(target)
        s2.restore_restore_point(pid, target, f"r-{pid[-6:]}")
        assert read(s2, f"{target}/f") == b"shared-content"


def test_restored_content_reclaimed_when_no_longer_needed(store):
    store.mkdir("src")
    store.create_file("src/f")
    write(store, "src/f", 1, b"payload")
    point = store.save_restore_point("src")
    store.mkdir("dst")
    store.restore_restore_point(point["id"], "dst", "r-reclaim")
    restored_id = store.stat("dst/f")["object_id"]
    pin_id, _v, _s, _sha, blob = store.pin_path("dst/f")
    backing = store.blob_abspath(blob)
    store.unpin(pin_id)
    assert os.path.exists(backing)
    # remove the restored name and then the (now empty) directory: the
    # restored object and its blob go away
    store.delete("dst/f")
    assert store.q("SELECT 1 FROM objects WHERE id=?", (restored_id,)) is None
    assert not os.path.exists(backing)
    store.delete("dst")
    # the point itself is untouched and can still restore the bytes
    store.mkdir("dst2")
    store.restore_restore_point(point["id"], "dst2", "r-again")
    assert read(store, "dst2/f") == b"payload"


def _commit_then_die(ws_root, point_id, request_id):
    """Commit a restore and die before the caller can see the response."""
    s = Store(ws_root)
    s.restore_restore_point(point_id, "src", request_id)
    os._exit(0)  # no clean shutdown, no chance to flush a response


def test_retry_after_client_lost_response_returns_receipt(store, ws_root):
    build_tree(store)
    point = store.save_restore_point("src")
    ctx = mp.get_context("spawn")
    p = ctx.Process(target=_commit_then_die,
                    args=(ws_root, point["id"], "lost-response"))
    p.start()
    p.join(60)
    assert p.exitcode == 0

    # The client never saw the answer and retries the same request id. Even
    # though a new process had to rebuild its idea of the workspace, the
    # stored receipt comes back and no second restore happens.
    s2 = Store(ws_root)
    before = s2.stat("src")["object_id"]
    receipt = s2.restore_restore_point(point["id"], "src", "lost-response")
    assert receipt["object_id"] == before
    assert receipt["request_id"] == "lost-response"
    # editing the target then retrying still yields the stored receipt
    write(s2, "src/a", 1, b"edited-after")
    again = s2.restore_restore_point(point["id"], "src", "lost-response")
    assert again == receipt
    assert read(s2, "src/a") == b"edited-after"


def _fail_before_commit(ws_root, point_id, request_id):
    """Simulate a crash after staging content but before the commit.

    The tree transaction is made to fail (via a monkeypatched connection
    BEGIN), the worker exits abruptly without cleanup, so the parent sees
    exactly what a killed process would leave behind.
    """
    s = Store(ws_root)
    real_conn = s.conn

    class Fatal(BaseException):
        pass

    class CrashedConn:
        def __init__(self, inner):
            self._inner = inner

        def execute(self, sql, *args, **kwargs):
            if sql.strip().upper().startswith("BEGIN IMMEDIATE"):
                raise Fatal("simulated crash before commit")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    s._tls.conn = CrashedConn(real_conn)
    try:
        s.restore_restore_point(point_id, "src", request_id)
    except Fatal:
        os._exit(0)
    os._exit(1)


def test_retry_after_crash_before_commit_completes(store, ws_root):
    build_tree(store)
    point = store.save_restore_point("src")
    # The simulated crash must not be able to silently commit.
    ctx = mp.get_context("spawn")
    p = ctx.Process(target=_fail_before_commit,
                    args=(ws_root, point["id"], "crash-precommit"))
    p.start()
    p.join(60)
    assert p.exitcode == 0

    s2 = Store(ws_root)
    # the aborted attempt did not commit: the source tree is intact
    assert members(s2, "src") == {
        "empty", "a", "a-link", "b", "same", "from-outside"}
    assert read(s2, "src/a") == b"alpha"
    # no receipt was stored by the crashed attempt, so the retry performs
    # the restore and succeeds
    receipt = s2.restore_restore_point(point["id"], "src", "crash-precommit")
    assert receipt["request_id"] == "crash-precommit"
    assert s2.restore_restore_point(
        point["id"], "src", "crash-precommit") == receipt
    # no staging leftovers from the crashed attempt
    staging = os.path.join(s2.snap_dir, "staging")
    assert not os.path.isdir(staging) or not os.listdir(staging)


def test_http_restore_point_roundtrip(client):
    client.post("/api/dirs", json={"path": "src"})
    client.post("/api/files", json={"path": "src/f"})
    body = b"http-body"
    client.put("/api/content?path=src/f", content=body,
               headers={"X-Expected-Version": "1",
                        "X-Content-SHA256": hashlib.sha256(body).hexdigest()})
    saved = client.post("/api/restore-points", json={"path": "src"})
    assert saved.status_code == 200
    point = saved.json()
    assert point["path"] == "src" and point["files"] == 1

    client.post("/api/dirs", json={"path": "dst"})
    client.post("/api/files", json={"path": "dst/stale"})
    url = f"/api/restore-points/{point['id']}/restore"
    r = client.post(url, json={"request_id": "http-r", "target": "dst"})
    assert r.status_code == 200 and r.json()["target"] == "dst"
    # idempotent retry returns the very same receipt
    assert client.post(url, json={"request_id": "http-r",
                                  "target": "dst"}).json() == r.json()
    listing = client.get("/api/ls?path=dst").json()["members"]
    assert [(m["name"], m["type"]) for m in listing] == [("f", "file")]
    # the receipt's object_id is the restored root directory
    assert client.get("/api/stat?path=dst").json()["object_id"] \
        == r.json()["object_id"]
    assert client.get("/api/content?path=dst/f").content == body

    listed = client.get("/api/restore-points").json()["restore_points"]
    assert any(p["id"] == point["id"] for p in listed)

    assert client.delete(f"/api/restore-points/{point['id']}").status_code == 200
    # new restore of a deleted point is refused ...
    fresh = client.post(url, json={"request_id": "http-new", "target": "dst"})
    assert fresh.status_code == 404
    # ... while the already committed request still answers
    assert client.post(url, json={"request_id": "http-r",
                                  "target": "dst"}).status_code == 200


def test_http_error_mapping(client):
    client.post("/api/dirs", json={"path": "src"})
    point = client.post("/api/restore-points", json={"path": "src"}).json()
    # same request id, different parameters
    client.post(f"/api/restore-points/{point['id']}/restore",
                json={"request_id": "dup", "target": "src"})
    r = client.post(f"/api/restore-points/{point['id']}/restore",
                    json={"request_id": "dup", "target": "other"})
    assert r.status_code == 409 and r.json()["error"] == "request_conflict"
    # malformed bodies
    assert client.post("/api/restore-points", json={}).status_code == 422
    assert client.post(f"/api/restore-points/{point['id']}/restore",
                       json={"target": "src"}).status_code == 422
    assert client.delete("/api/restore-points/nope").status_code == 404
