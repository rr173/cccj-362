"""Cross-process synchronisation guarantees.

Every durable piece of sync state lives in the shared SQLite database, and
cursors are stateless signed tokens. A second OS process (the stand-in for
another uvicorn worker, or the same worker after a restart) must therefore be
able to:

* continue paging a snapshot the first process started,
* open the delta cursor and deliver every committed change,
* observe commits made concurrently by yet another process.
"""

import hashlib
import multiprocessing as mp
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from wsbackend.store import Store  # noqa: E402


def _page_reader(ws_root, cursor, page_size, queue):
    try:
        s = Store(ws_root)
        page = s.sync.read_page(cursor, page_size, None)
        queue.put(("ok", page))
    except BaseException:  # pragma: no cover - failure signal
        import traceback
        queue.put(("error", traceback.format_exc()))


def _delta_reader(ws_root, cursor, max_commits, queue):
    try:
        s = Store(ws_root)
        page = s.sync.read_page(cursor, None, max_commits)
        queue.put(("ok", page))
    except BaseException:  # pragma: no cover
        import traceback
        queue.put(("error", traceback.format_exc()))


def _committer(ws_root, idx, queue):
    try:
        s = Store(ws_root)
        path = f"proj/w{idx}"
        s.create_file(path)
        tmp = s.new_tmp_path()
        body = f"payload-{idx}".encode()
        with open(tmp, "wb") as fh:
            fh.write(body)
        s.publish_path(path, 1, tmp, len(body),
                       hashlib.sha256(body).hexdigest())
        queue.put(("ok", path))
    except BaseException:  # pragma: no cover
        import traceback
        queue.put(("error", traceback.format_exc()))


def test_snapshot_paging_continues_in_a_fresh_process(ws_root):
    s = Store(ws_root)
    s.mkdir("proj")
    for i in range(6):
        s.mkdir(f"proj/d{i}")
        s.create_file(f"proj/d{i}/f")
    first = s.sync.start_snapshot("proj", page_size=3)
    assert first["done"] is False
    cursor = first["cursor"]
    collected = [e["path"] for e in first["entries"]]

    ctx = mp.get_context("spawn")
    # every subsequent page is served by a brand-new process
    page = first
    while not page["done"]:
        queue = ctx.Queue()
        p = ctx.Process(target=_page_reader,
                        args=(ws_root, cursor, 3, queue))
        p.start()
        status, page = queue.get(timeout=30)
        p.join(30)
        assert p.exitcode == 0
        assert status == "ok", page
        collected.extend(e["path"] for e in page["entries"])
        cursor = page["cursor"]
    # the last process hands back a delta cursor for the same frozen anchor
    assert page["done"] is True
    assert page["cursor_kind"] == "delta"
    assert page["anchor_seq"] == first["anchor_seq"]
    expected = {"proj"}
    for i in range(6):
        expected |= {f"proj/d{i}", f"proj/d{i}/f"}
    assert set(collected) == expected


def test_delta_cursor_is_served_by_a_fresh_process(ws_root):
    s = Store(ws_root)
    s.mkdir("proj")
    s.create_file("proj/a")
    snap = s.sync.start_snapshot("proj", page_size=50)
    delta_cursor = snap["cursor"]
    # commits happen, then a different process reads the backlog
    s.create_file("proj/b")
    s.create_file("proj/c")
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    p = ctx.Process(target=_delta_reader,
                    args=(ws_root, delta_cursor, 100, queue))
    p.start()
    status, page = queue.get(timeout=30)
    p.join(30)
    assert p.exitcode == 0 and status == "ok", page
    assert page["kind"] == "delta"
    paths = {
        ch["entry"]["path"]
        for commit in page["commits"] for ch in commit["changes"]
        if ch["change"] != "removed"
    }
    assert {"proj/b", "proj/c"} <= paths
    # whole commits only, in server commit order
    seqs = [c["seq"] for c in page["commits"]]
    assert seqs == sorted(seqs)


def test_concurrent_committer_processes_are_all_delivered(ws_root):
    s = Store(ws_root)
    s.mkdir("proj")
    snap = s.sync.start_snapshot("proj", page_size=50)
    cursor = snap["cursor"]

    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = [ctx.Process(target=_committer, args=(ws_root, i, queue))
             for i in range(6)]
    for p in procs:
        p.start()
    outcomes = [queue.get(timeout=60) for _ in procs]
    for p in procs:
        p.join(60)
        assert p.exitcode == 0
    assert all(o[0] == "ok" for o in outcomes), outcomes

    # a fresh process reconstructs the full index from the delta stream
    reader = Store(ws_root)
    index = {e["path"]: e for e in snap["entries"]}
    seen = set()
    while True:
        page = reader.sync.read_page(cursor, None, 2)  # tiny commit batches
        for commit in page["commits"]:
            assert commit["seq"] not in seen  # never delivered twice
            seen.add(commit["seq"])
            for ch in commit["changes"]:
                if ch["change"] == "removed":
                    index.pop(ch["path"], None)
                else:
                    index[ch["entry"]["path"]] = ch["entry"]
        cursor = page["cursor"]
        if not page["has_more"]:
            break
    for i in range(6):
        assert f"proj/w{i}" in index
        assert index[f"proj/w{i}"]["version"] == 2  # create + publish
    # and it exactly matches a freshly taken snapshot
    fresh = reader.sync.start_snapshot("proj", page_size=200)
    fresh_paths = {e["path"] for e in fresh["entries"]}
    while not fresh["done"]:
        fresh = reader.sync.read_page(fresh["cursor"], 200, None)
        fresh_paths |= {e["path"] for e in fresh["entries"]}
    assert fresh_paths == set(index)
