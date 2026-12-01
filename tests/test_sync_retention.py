"""Retention window and cursor-expiry behaviour for the sync journal.

The server keeps only the last N path-view-changing commits (configurable via
``SYNC_HISTORY_WINDOW``). Once a cursor points behind the oldest retained
commit, every paging call must fail explicitly with ``cursor_expired`` so the
client re-initialises instead of silently missing changes.
"""

import hashlib

import pytest

from wsbackend.errors import CursorExpired, InvalidCursor
from wsbackend.store import Store


def _publish(store: Store, path: str, body: bytes, expected: int) -> None:
    tmp = store.new_tmp_path()
    with open(tmp, "wb") as fh:
        fh.write(body)
    store.publish_path(path, expected, tmp, len(body),
                       hashlib.sha256(body).hexdigest())


def test_old_commits_are_reaped_and_delta_cursor_expires(tmp_path, monkeypatch):
    monkeypatch.setenv("SYNC_HISTORY_WINDOW", "3")
    store = Store(str(tmp_path / "ws"))
    store.mkdir("proj")
    store.create_file("proj/f")
    # establish a subscription, then make four more commits (window = 3)
    snap = store.sync.start_snapshot("proj", 10)
    anchor_cursor = snap["cursor"]
    for i in range(4):
        _publish(store, "proj/f", f"body-{i}".encode(), i + 1)
    seqs = [r["seq"] for r in store.qall("SELECT seq FROM sync_commits ORDER BY seq")]
    # only the last three path-view-changing commits survive
    assert len(seqs) == 3
    assert seqs == sorted(seqs)
    # the anchor cursor is now behind the retained window
    with pytest.raises(CursorExpired) as exc:
        store.sync.read_page(anchor_cursor, None, None)
    assert exc.value.status_code == 410
    assert exc.value.code == "cursor_expired"


def test_snapshot_anchored_before_window_is_reaped(tmp_path, monkeypatch):
    monkeypatch.setenv("SYNC_HISTORY_WINDOW", "2")
    store = Store(str(tmp_path / "ws"))
    store.mkdir("proj")
    store.create_file("proj/f")
    snap = store.sync.start_snapshot("proj", 1)  # page_size 1: not done yet
    for i in range(3):
        _publish(store, "proj/f", f"x{i}".encode(), i + 1)
    rows = store.qall("SELECT token FROM sync_snapshots")
    # the stale snapshot was reaped; its cursor must now report expiry
    assert rows == []
    with pytest.raises(CursorExpired):
        store.sync.read_page(snap["cursor"], 1, None)


def test_cursor_inside_window_remains_readable(tmp_path, monkeypatch):
    monkeypatch.setenv("SYNC_HISTORY_WINDOW", "10")
    store = Store(str(tmp_path / "ws"))
    store.mkdir("proj")
    store.create_file("proj/f")
    snap = store.sync.start_snapshot("proj", 10)
    cursor = snap["cursor"]
    _publish(store, "proj/f", b"next", 1)
    page = store.sync.read_page(cursor, None, 10)
    assert page["kind"] == "delta"
    assert len(page["commits"]) == 1
    # re-reading the same cursor yields the identical change again
    again = store.sync.read_page(cursor, None, 10)
    assert again == page


def test_noop_operations_do_not_consume_retention_window(store):
    # idempotent handle close and GC-only commits must not journal anything
    store.mkdir("proj")
    store.create_file("proj/f")
    h = store.open_handle("proj/f")["handle"]
    store.close_handle(h)
    store.close_handle(h)  # repeated, idempotent
    rows = store.qall("SELECT seq FROM sync_commits ORDER BY seq")
    assert len(rows) == 2  # mkdir + create_file only


def test_tampered_cursor_rejected_at_store_level(store):
    import base64

    store.mkdir("proj")
    snap = store.sync.start_snapshot("proj", 10)
    with pytest.raises(InvalidCursor):
        store.sync.read_page("garbage", None, None)
    body, mac = snap["cursor"].split(".")
    # decode the signature, flip one byte, re-encode: same length, bad HMAC
    raw_mac = bytearray(base64.urlsafe_b64decode(mac + "=" * (-len(mac) % 4)))
    raw_mac[0] ^= 0x01
    bad_mac = base64.urlsafe_b64encode(bytes(raw_mac)).rstrip(b"=").decode()
    with pytest.raises(InvalidCursor):
        store.sync.read_page(body + "." + bad_mac, None, None)
    # a cursor from a different workspace's key is also rejected
    other = Store(str(store.root) + "-other")
    other.mkdir("proj")
    foreign = other.sync.start_snapshot("proj", 10)["cursor"]
    with pytest.raises(InvalidCursor):
        store.sync.read_page(foreign, None, None)


def test_journal_commit_is_absent_after_rolled_back_write(store):
    store.mkdir("proj")
    store.create_file("proj/f")
    before = store.q("SELECT COUNT(*) AS n FROM sync_commits")["n"]
    # a version conflict rolls the transaction back; no journal row appears
    tmp = store.new_tmp_path()
    with open(tmp, "wb") as fh:
        fh.write(b"v2")
    store.publish_path("proj/f", 1, tmp, 2, hashlib.sha256(b"v2").hexdigest())
    tmp2 = store.new_tmp_path()
    with open(tmp2, "wb") as fh:
        fh.write(b"stale")
    with pytest.raises(Exception):
        store.publish_path("proj/f", 1, tmp2, 5,
                           hashlib.sha256(b"stale").hexdigest())
    after = store.q("SELECT COUNT(*) AS n FROM sync_commits")["n"]
    assert after == before + 1  # only the successful publish was journaled


def test_publish_uses_indexed_alias_lookup_not_full_scan(store):
    # the child-id index exists, so alias resolution is an index lookup
    store.mkdir("proj")
    store.create_file("proj/f")
    plan = store.qall(
        "EXPLAIN QUERY PLAN "
        "WITH RECURSIVE chain(entry_id, parent_obj, rel) AS ("
        "SELECT id, parent_id, name FROM entries WHERE child_id=? "
        "UNION ALL SELECT pe.id, pe.parent_id, pe.name || '/' || c.rel "
        "FROM entries pe JOIN chain c ON pe.child_id = c.parent_obj) "
        "SELECT rel FROM chain WHERE parent_obj=1",
        (store.stat("proj/f")["object_id"],),
    )
    detail = " ".join(r["detail"] for r in plan)
    assert "idx_entries_child" in detail


def test_finished_snapshot_is_reaped_on_next_snapshot(store):
    store.mkdir("proj")
    for i in range(4):
        store.create_file(f"proj/f{i}")
    page = store.sync.start_snapshot("proj", 2)
    while not page["done"]:
        page = store.sync.read_page(page["cursor"], 2, None)
    delta_cursor = page["cursor"]  # final page hands over a delta cursor
    # the frozen copy is marked finished but not yet deleted (page reads
    # stay read-only)
    assert store.qall("SELECT 1 FROM sync_snapshots WHERE finished=1")
    # the next snapshot creation reclaims it in its write transaction; only
    # the freshly materialised copy remains in the table.
    store.mkdir("proj/other-dir")
    store.sync.start_snapshot("proj", 50)
    rows = store.qall("SELECT token FROM sync_snapshots")
    assert len(rows) == 1
    # the delivered delta cursor remains usable; only frozen rows were reaped
    delta = store.sync.read_page(delta_cursor, None, 10)
    assert delta["kind"] == "delta"


def test_startup_sweep_reaps_orphaned_snapshot_rows(tmp_path, monkeypatch):
    import sqlite3

    monkeypatch.setenv("SYNC_HISTORY_WINDOW", "2")
    ws = str(tmp_path / "ws")
    store = Store(ws)
    store.mkdir("proj")
    store.create_file("proj/f")
    snap = store.sync.start_snapshot("proj", 50)
    # simulate history rolling forward past the snapshot anchor
    for i in range(4):
        _publish(store, "proj/f", f"b{i}".encode(), i + 1)
    # the in-commit reaper already removed it; verify a fresh process agrees
    fresh = Store(ws)
    assert fresh.qall("SELECT token FROM sync_snapshots") == []
    with pytest.raises(CursorExpired):
        fresh.sync.read_page(snap["cursor"], None, None)

    # orphan rows planted directly (as a crash could leave them) are swept
    conn = sqlite3.connect(fresh.db_path)
    conn.execute("INSERT INTO sync_snapshots (token,scope,anchor_seq,created_at)"
                 " VALUES ('orphan','proj',999999,'x')")
    conn.execute("INSERT INTO sync_snapshot_rows "
                 "(snapshot_token,path,entry_type,object_id) "
                 "VALUES ('orphan','proj/z','file',1)")
    conn.commit()
    conn.close()
    Store(ws)  # construction runs the flock-serialised startup sweep
    again = Store(ws)
    assert again.qall("SELECT token FROM sync_snapshots WHERE token='orphan'") == []
    assert again.qall(
        "SELECT 1 FROM sync_snapshot_rows WHERE snapshot_token='orphan'") == []
