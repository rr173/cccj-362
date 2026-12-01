"""Store-level semantics of the sync journal.

Focus areas that are awkward to assert over raw HTTP: exact scope prefix
behaviour (``proj`` must not match ``project``), whole-subtree move/restore
diffs, hard-link alias fan-out, and the stable-identity guarantees.
"""

import hashlib

import pytest

from wsbackend.errors import NotFound
from wsbackend.store import Store


def _publish(store: Store, path: str, body: bytes, expected: int) -> None:
    tmp = store.new_tmp_path()
    with open(tmp, "wb") as fh:
        fh.write(body)
    store.publish_path(path, expected, tmp, len(body),
                       hashlib.sha256(body).hexdigest())


def _pull_all(store: Store, cursor: str) -> tuple[list[dict], str]:
    commits: list[dict] = []
    while True:
        page = store.sync.read_page(cursor, None, 1000)
        commits.extend(page["commits"])
        cursor = page["cursor"]
        if not page["has_more"]:
            return commits, cursor


def _flatten(commits):
    out = []
    for c in commits:
        for ch in c["changes"]:
            out.append((c["seq"], ch["change"], _path_of(ch)))
    return out


def _path_of(ch):
    return ch["path"] if ch["change"] == "removed" else ch["entry"]["path"]


def test_scope_prefix_does_not_match_sibling_names(store):
    store.mkdir("proj")
    store.mkdir("project")
    store.create_file("proj/in")
    store.create_file("project/other")
    snap = store.sync.start_snapshot("proj", 100)
    cursor = snap["cursor"]
    store.create_file("project/late")      # outside the scope
    store.create_file("proj/mine")         # inside
    commits, _ = _pull_all(store, cursor)
    paths = {p for _, _, p in _flatten(commits)}
    assert paths == {"proj/mine"}


def test_root_scope_receives_every_change(store):
    store.mkdir("a")
    snap = store.sync.start_snapshot("", 100)
    cursor = snap["cursor"]
    store.create_file("a/f")
    store.mkdir("b")
    commits, _ = _pull_all(store, cursor)
    paths = {p for _, _, p in _flatten(commits)}
    assert paths == {"a/f", "b"}


def test_directory_move_carries_every_descendant_in_one_commit(store):
    store.mkdir("src")
    store.mkdir("src/d")
    store.create_file("src/d/a")
    store.create_file("src/d/b")
    store.mkdir("dst")
    snap = store.sync.start_snapshot("src", 100)
    cursor = snap["cursor"]
    store.move("src/d", "dst/d")
    commits, _ = _pull_all(store, cursor)
    assert len(commits) == 1
    changed = {p: kind for _, kind, p in _flatten(commits)}
    assert changed == {
        "src/d": "removed",
        "src/d/a": "removed",
        "src/d/b": "removed",
    }
    # the moved tree is visible under the destination scope instead
    other = store.sync.start_snapshot("dst", 100)
    paths = {e["path"] for e in other["entries"]}
    assert paths == {"dst", "dst/d", "dst/d/a", "dst/d/b"}


def test_move_back_into_scope_is_reconnected(store):
    store.mkdir("proj")
    store.mkdir("proj/keep")
    store.create_file("proj/keep/f")
    store.mkdir("outside")
    snap = store.sync.start_snapshot("proj", 100)
    cursor = snap["cursor"]
    store.move("proj/keep", "outside/keep")
    store.mkdir("proj/keep")            # same logical path, new directory
    store.create_file("proj/keep/new")
    commits, _ = _pull_all(store, cursor)
    flat = {p: kind for _, kind, p in _flatten(commits)}
    assert flat["proj/keep/f"] == "removed"
    assert flat["proj/keep/new"] == "added"
    # the recreated directory is a different object identity
    entries = {}
    page = store.sync.start_snapshot("proj", 100)
    for e in page["entries"]:
        entries[e["path"]] = e
    assert entries["proj/keep"]["type"] == "dir"


def test_hard_link_aliases_share_identity_and_diverge_after_recreate(store):
    store.mkdir("proj")
    store.create_file("proj/f")
    oid = store.stat("proj/f")["object_id"]
    store.make_hardlink("proj/f", "proj/link")
    snap = store.sync.start_snapshot("proj", 100)
    entries = {e["path"]: e for e in snap["entries"]}
    assert entries["proj/f"]["object_id"] == entries["proj/link"]["object_id"] == oid
    cursor = snap["cursor"]
    _publish(store, "proj/link", b"shared-write", 1)
    store.delete("proj/f")
    store.delete("proj/link")
    store.create_file("proj/f")
    _publish(store, "proj/f", b"shared-write", 1)  # same bytes, new object
    commits, _ = _pull_all(store, cursor)
    flat = _flatten(commits)
    # the publish reaches BOTH surviving aliases in one commit
    publish_changes = [p for seq, kind, p in flat if kind == "changed"]
    assert set(publish_changes) == {"proj/f", "proj/link"}
    fresh = store.sync.start_snapshot("proj", 100)
    new_entry = next(e for e in fresh["entries"] if e["path"] == "proj/f")
    assert new_entry["object_id"] != oid  # identity distinguishes same bytes


def test_restore_replaces_whole_subtree_as_one_commit(store):
    store.mkdir("proj")
    store.mkdir("proj/t")
    store.create_file("proj/t/old")
    store.mkdir("proj/t/sub")
    point = store.save_restore_point("proj/t")
    store.create_file("proj/t/extra")
    snap = store.sync.start_snapshot("proj", 100)
    cursor = snap["cursor"]
    store.restore_restore_point(point["id"], "proj/t", "req-1")
    commits, _ = _pull_all(store, cursor)
    assert len(commits) == 1 and commits[0]["kind"] == "restore"
    kinds = {_path_of(ch): ch["change"] for ch in commits[0]["changes"]}
    assert kinds["proj/t/extra"] == "removed"
    assert "proj/t/old" in kinds and "proj/t/sub" in kinds
    # every restored file is a brand-new object (version restarts at 1)
    old_entry = next(ch for ch in commits[0]["changes"]
                     if ch["change"] != "removed"
                     and ch["entry"]["path"] == "proj/t/old")
    assert old_entry["entry"]["version"] == 1


def test_restore_idempotent_retry_produces_no_second_commit(store):
    store.mkdir("proj")
    store.mkdir("proj/t")
    store.create_file("proj/t/f")
    point = store.save_restore_point("proj/t")
    snap = store.sync.start_snapshot("proj", 100)
    cursor = snap["cursor"]
    first = store.restore_restore_point(point["id"], "proj/t", "req-x")
    second = store.restore_restore_point(point["id"], "proj/t", "req-x")
    assert first == second
    commits, _ = _pull_all(store, cursor)
    assert len([c for c in commits if c["kind"] == "restore"]) == 1


def test_snapshot_of_missing_path_raises_not_found(store):
    with pytest.raises(NotFound):
        store.sync.start_snapshot("ghost", 100)


def test_entries_carry_file_metadata_and_dirs_do_not(store):
    store.mkdir("proj")
    store.create_file("proj/f")
    _publish(store, "proj/f", b"abc", 1)
    page = store.sync.start_snapshot("proj", 100)
    by_path = {e["path"]: e for e in page["entries"]}
    f = by_path["proj/f"]
    assert f["version"] == 2 and f["size"] == 3
    assert f["sha256"] == hashlib.sha256(b"abc").hexdigest()
    assert set(by_path["proj"]) == {"path", "type", "object_id"}


def test_delta_commit_order_matches_server_commit_sequence(store):
    store.mkdir("proj")
    snap = store.sync.start_snapshot("proj", 100)
    cursor = snap["cursor"]
    for i in range(5):
        store.create_file(f"proj/f{i}")
    # read one commit per page and verify the cursor chains them in order
    seen_seqs = []
    while True:
        page = store.sync.read_page(cursor, None, 1)
        assert len(page["commits"]) <= 1
        seen_seqs.extend(c["seq"] for c in page["commits"])
        cursor = page["cursor"]
        if not page["has_more"]:
            break
    assert seen_seqs == sorted(seen_seqs)
    assert len(seen_seqs) == 5


def test_file_scope_snapshot_and_alias_write_through_other_name(store):
    store.mkdir("proj")
    store.mkdir("other")
    store.create_file("proj/f")
    store.make_hardlink("proj/f", "other/link")
    # a scope rooted at a file contains exactly that one path
    snap = store.sync.start_snapshot("proj/f", 100)
    assert [e["path"] for e in snap["entries"]] == ["proj/f"]
    _publish(store, "other/link", b"x", 1)
    page = store.sync.read_page(snap["cursor"], None, 10)
    paths = {_path_of(ch) for c in page["commits"] for ch in c["changes"]}
    assert paths == {"proj/f"}  # the outside alias itself stays out of scope


def test_publish_to_object_with_no_names_is_not_journaled(store):
    store.mkdir("proj")
    store.create_file("proj/f")
    handle = store.open_handle("proj/f")["handle"]
    store.delete("proj/f")
    before = store.q("SELECT COUNT(*) AS n FROM sync_commits")["n"]
    tmp = store.new_tmp_path()
    with open(tmp, "wb") as fh:
        fh.write(b"nameless")
    # object survives only via the handle; no path-visible change exists
    store.publish_handle(handle, 1, tmp, 8,
                         hashlib.sha256(b"nameless").hexdigest())
    after = store.q("SELECT COUNT(*) AS n FROM sync_commits")["n"]
    assert before == after


def test_empty_delta_page_reports_checked_position(store):
    store.mkdir("proj")
    store.mkdir("elsewhere")
    snap = store.sync.start_snapshot("proj", 100)
    cursor = snap["cursor"]
    anchor = snap["anchor_seq"]
    # commits happen entirely outside the scope
    store.create_file("elsewhere/x")
    store.create_file("elsewhere/y")
    page = store.sync.read_page(cursor, None, 10)
    # the inspected commits are reported with empty in-scope change batches...
    assert all(c["changes"] == [] for c in page["commits"])
    assert page["checked_until"] > anchor            # ...position advanced
    assert page["has_more"] is False
    # the new cursor parked at the newer position still re-reads cleanly
    again = store.sync.read_page(page["cursor"], None, 10)
    assert again["commits"] == []
    assert again["checked_until"] == page["checked_until"]
    # a later in-scope change is delivered from that parked cursor
    store.create_file("proj/mine")
    later = store.sync.read_page(page["cursor"], None, 10)
    paths = {_path_of(ch) for c in later["commits"] for ch in c["changes"]}
    assert paths == {"proj/mine"}
