"""Multi-process sharing: real OS processes opening the same workspace.

Run with: pytest tests/test_multiprocess.py -s
Each worker process creates its own Store against one shared SQLite/WAL
database and one shared blob directory.
"""

import hashlib
import multiprocessing as mp
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from wsbackend.errors import Conflict  # noqa: E402
from wsbackend.store import Store  # noqa: E402


def _writer(ws_root, obj_id, expected_version, payload, queue):
    try:
        s = Store(ws_root)
        tmp = s.new_tmp_path()
        with open(tmp, "wb") as fh:
            fh.write(payload)
        v = s.publish_version(
            obj_id=obj_id, expected_version=expected_version, tmp_abs=tmp,
            size=len(payload), sha256=hashlib.sha256(payload).hexdigest())
        queue.put(("ok", v))
    except Conflict as exc:
        queue.put(("conflict", exc.code))
    except Exception as exc:  # pragma: no cover - failure signal
        queue.put(("error", repr(exc)))


def test_two_processes_same_version_only_one_wins(ws_root):
    s = Store(ws_root)
    s.create_file("shared")
    oid = s.stat("shared")["object_id"]
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    p1 = ctx.Process(target=_writer,
                     args=(ws_root, oid, 1, b"process-one", queue))
    p2 = ctx.Process(target=_writer,
                     args=(ws_root, oid, 1, b"process-two", queue))
    p1.start(); p2.start()
    p1.join(30); p2.join(30)
    assert p1.exitcode == 0 and p2.exitcode == 0
    outcomes = [queue.get() for _ in range(2)]
    statuses = sorted(o[0] for o in outcomes)
    assert statuses == ["conflict", "ok"]
    # a fresh process observes exactly one committed version
    s2 = Store(ws_root)
    assert s2.stat("shared")["version"] == 2
    assert s2.q(
        "SELECT COUNT(*) AS n FROM object_versions WHERE object_id=?",
        (oid,))["n"] == 1


def _swap_worker(ws_root, a, b, queue):
    try:
        s = Store(ws_root)
        s.swap(a, b)
        queue.put(("ok", None))
    except Exception as exc:  # pragma: no cover
        queue.put(("error", repr(exc)))


def test_concurrent_swaps_never_leave_missing_names(ws_root):
    s = Store(ws_root)
    s.mkdir("p"); s.mkdir("q")
    for i in range(4):
        s.create_file(f"p/f{i}")
        s.create_file(f"q/g{i}")
    orig_f = {i: s.stat(f"p/f{i}")["object_id"] for i in range(4)}
    orig_g = {i: s.stat(f"q/g{i}")["object_id"] for i in range(4)}
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = [
        ctx.Process(target=_swap_worker,
                    args=(ws_root, "p/f0", "q/g0", queue)),
        ctx.Process(target=_swap_worker,
                    args=(ws_root, "p/f1", "q/g1", queue)),
        ctx.Process(target=_swap_worker,
                    args=(ws_root, "p/f2", "q/g2", queue)),
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(30)
        assert p.exitcode == 0
    for _ in procs:
        assert queue.get()[0] == "ok"
    # final state: every name still exists exactly once (no name is ever
    # briefly missing), no temp names leak, and the swapped name slots now
    # reference the objects that started on the other side.
    s2 = Store(ws_root)
    p_members = {m["name"]: m["object_id"] for m in s2.list_dir("p")["members"]}
    q_members = {m["name"]: m["object_id"] for m in s2.list_dir("q")["members"]}
    # names are stable; f3/g3 were never swapped
    assert set(p_members) == {"f0", "f1", "f2", "f3"}
    assert set(q_members) == {"g0", "g1", "g2", "g3"}
    # the three swapped slots now hold the opposite side's objects, and no
    # object id is duplicated or lost across the two directories
    swapped_p = {p_members[f"f{i}"] for i in range(3)}
    swapped_q = {q_members[f"g{i}"] for i in range(3)}
    assert swapped_p == {orig_g[i] for i in range(3)}
    assert swapped_q == {orig_f[i] for i in range(3)}
    assert set(p_members.values()).isdisjoint(set(q_members.values()))
    rows = s2.qall("SELECT name FROM entries WHERE name LIKE '.swap-%'")
    assert rows == []


def _open_close_worker(ws_root, path, queue):
    s = Store(ws_root)
    h = s.open_handle(path)["handle"]
    queue.put(h)
    # block until the parent tells us to close
    assert queue.get() == "close"
    s.close_handle(h)


def _recover_worker(ws_root, queue):
    import traceback
    try:
        # merely constructing a Store runs startup recovery
        Store(ws_root)
        queue.put(("ok", None))
    except BaseException:
        queue.put(("error", traceback.format_exc()))


def test_concurrent_store_construction_keeps_active_uploads(ws_root):
    s = Store(ws_root)
    # simulate uploads currently being spooled by other processes
    active = [s.new_tmp_path() for _ in range(5)]
    for p in active:
        with open(p, "wb") as fh:
            fh.write(b"partial")
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = [ctx.Process(target=_recover_worker, args=(ws_root, queue))
             for _ in range(6)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(60)
        assert p.exitcode == 0
    for _ in procs:
        assert queue.get(timeout=30)[0] == "ok"
    # every in-flight temp file survived all the recovery runs
    for p in active:
        assert os.path.exists(p), p
    for p in active:
        os.unlink(p)


def _creator(ws_root, idx, queue):
    import hashlib
    import traceback
    try:
        s = Store(ws_root)
        path = f"inbox/file-{idx}"
        s.create_file(path)
        tmp = s.new_tmp_path()
        body = f"payload-{idx}".encode()
        with open(tmp, "wb") as fh:
            fh.write(body)
        s.publish_path(path, 1, tmp, len(body), hashlib.sha256(body).hexdigest())
        queue.put(("ok", path))
    except BaseException:
        queue.put(("error", traceback.format_exc()))


def test_handle_visible_across_processes(ws_root):
    s = Store(ws_root)
    s.create_file("cross")
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    p = ctx.Process(target=_open_close_worker,
                    args=(ws_root, "cross", queue))
    p.start()
    handle = queue.get(timeout=30)
    # the parent process can see and use the handle created by the child
    s2 = Store(ws_root)
    assert s2.stat_handle(handle)["object_id"] == s.stat("cross")["object_id"]
    queue.put("close")
    p.join(30)
    assert p.exitcode == 0
    with pytest.raises(Exception):
        s2.stat_handle(handle)


def test_many_processes_create_distinct_files(ws_root):
    s = Store(ws_root)
    s.mkdir("inbox")

    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = [ctx.Process(target=_creator, args=(ws_root, i, queue))
             for i in range(8)]
    for p in procs:
        p.start()
    results = []
    for p in procs:
        p.join(60)
        assert p.exitcode == 0, f"worker {p.pid} exited {p.exitcode}"
        results.append(queue.get(timeout=30))
    failures = [r for r in results if r[0] != "ok"]
    assert not failures, failures
    s2 = Store(ws_root)
    names = {m["name"] for m in s2.list_dir("inbox")["members"]}
    assert names == {f"file-{i}" for i in range(8)}
