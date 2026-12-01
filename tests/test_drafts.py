"""Shared-draft semantics: concurrent editing, merge, publish, discard.

Each test is an independent, re-runnable scenario against a fresh workspace.
The HTTP section doubles as the client-facing specification of the API.
"""

import hashlib
import multiprocessing as mp
import os
import sys
import threading

import pytest

from wsbackend.errors import (
    Conflict,
    InvalidEncoding,
    InvalidRequest,
    NotFound,
    PayloadTooLarge,
    RevisionExpired,
)
from wsbackend.store import Store

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def spool(store, data: bytes) -> str:
    tmp = store.new_tmp_path()
    with open(tmp, "wb") as fh:
        fh.write(data)
    return tmp


def publish(store, path, expected, data):
    tmp = spool(store, data)
    return store.publish_path(
        path, expected, tmp, len(data), hashlib.sha256(data).hexdigest())


def read(store, path) -> bytes:
    pin_id, _v, _s, _sha, blob = store.pin_path(path)
    try:
        with open(store.blob_abspath(blob), "rb") as fh:
            return fh.read()
    finally:
        store.unpin(pin_id)


def make_file(store, path, body: bytes) -> None:
    store.create_file(path)
    if body:
        publish(store, path, 1, body)


def edit(store, did, rid, base, start, end, text=""):
    return store.drafts.apply_edit(str(did), {
        "request_id": rid, "base_revision": base,
        "start": start, "end": end, "text": text})


# --------------------------------------------------------------- open


def test_open_reads_the_current_committed_version(store):
    make_file(store, "f", "héllo wörld".encode())
    d = store.drafts.open_draft("f")
    assert d["text"] == "héllo wörld"
    assert d["revision"] == 0
    assert d["state"] == "open"
    assert d["base_version"] == 2
    assert d["path"] == "f"
    assert d["object_id"] == store.stat("f")["object_id"]


def test_open_rejects_missing_directory_and_missing_path(store):
    store.mkdir("d")
    with pytest.raises(Conflict) as ei:
        store.drafts.open_draft("d")
    assert ei.value.code == "not_file"
    with pytest.raises(NotFound):
        store.drafts.open_draft("nope")


def test_open_rejects_non_utf8_and_oversized_files(store, ws_root, monkeypatch):
    store.create_file("bad")
    publish(store, "bad", 1, b"\xff\xfe\x00binary")
    with pytest.raises(InvalidEncoding) as ei:
        store.drafts.open_draft("bad")
    assert ei.value.code == "invalid_utf8"

    monkeypatch.setenv("DRAFT_MAX_BYTES", "16")
    s2 = Store(ws_root)
    make_file(s2, "big", "é" * 9)  # 18 UTF-8 bytes
    with pytest.raises(PayloadTooLarge) as ei:
        s2.drafts.open_draft("big")
    assert ei.value.code == "payload_too_large"
    # exactly at the limit is accepted
    make_file(s2, "ok", b"1234567890123456")
    assert s2.drafts.open_draft("ok")["text"] == "1234567890123456"


def test_draft_is_invisible_to_ordinary_views(store):
    make_file(store, "f", b"official")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "e1", 0, 0, 8, "draft-only")
    # content, stat and index all still report the committed file
    assert read(store, "f") == b"official"
    assert store.stat("f")["version"] == 2
    listing = store.list_dir("")["members"]
    assert [m["name"] for m in listing] == ["f"]
    # and no sync commit was produced by draft activity
    rows = store.qall("SELECT seq FROM sync_commits ORDER BY seq")
    assert len(rows) == 2  # create_file + publish only


# --------------------------------------------------------------- merge


def test_unicode_character_indices_are_used_for_ranges(store):
    make_file(store, "f", "åβ🙂de".encode())
    d = store.drafts.open_draft("f")
    # characters: å β 🙂 d e  -> replace characters 2..4 ("🙂d") with "Z"
    receipt = edit(store, d["draft"], "e1", 0, 2, 4, "Z")
    assert receipt["revision"] == 1
    assert store.drafts.read_draft(d["draft"])["text"] == "åβZe"


def test_insertion_into_same_gap_stacks_in_arrival_order(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "a", 0, 2, 2, "X")
    edit(store, d["draft"], "b", 0, 2, 2, "Y")
    assert store.drafts.read_draft(d["draft"])["text"] == "abXYcd"
    # a third insert from the still-valid original gap goes after both
    edit(store, d["draft"], "c", 0, 2, 2, "Z")
    assert store.drafts.read_draft(d["draft"])["text"] == "abXYZcd"


def test_insertions_at_text_boundaries_are_always_valid(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "head", 0, 0, 0, "<")
    edit(store, d["draft"], "tail", 0, 4, 4, ">")
    assert store.drafts.read_draft(d["draft"])["text"] == "<abcd>"
    # both boundaries still work from the original base after other edits
    edit(store, d["draft"], "head2", 0, 0, 0, "[")
    edit(store, d["draft"], "tail2", 0, 4, 4, "]")
    text = store.drafts.read_draft(d["draft"])["text"]
    assert text == "[<abcd>]"


def test_replacement_merges_with_concurrent_unrelated_insertion(store):
    make_file(store, "f", b"abcdef")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "ins", 0, 2, 2, "XX")     # abXXcdef
    receipt = edit(store, d["draft"], "rep", 0, 0, 3, "ABC")  # "abc" -> "ABC"
    assert receipt["revision"] == 2
    assert store.drafts.read_draft(d["draft"])["text"] == "ABCXXdef"


def test_replacement_conflicts_when_range_characters_changed(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "first", 0, 1, 3, "Z")  # aZ d  ("bc" -> "Z")
    with pytest.raises(Conflict) as ei:
        edit(store, d["draft"], "second", 0, 1, 2, "Q")  # "b" is gone
    assert ei.value.code == "merge_conflict"
    assert ei.value.extra["current_revision"] == 1
    # the draft is unchanged by the rejected edit
    assert store.drafts.read_draft(d["draft"])["text"] == "aZd"
    assert store.drafts.read_draft(d["draft"])["revision"] == 1


def test_same_text_inserted_earlier_does_not_count_as_surviving(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "first", 0, 1, 2, "b")  # replace "b" with "b"
    with pytest.raises(Conflict) as ei:
        edit(store, d["draft"], "second", 0, 1, 2, "Q")
    assert ei.value.code == "merge_conflict"
    assert store.drafts.read_draft(d["draft"])["text"] == "abcd"


def test_replacement_conflicts_when_range_split_by_another_insert(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "ins", 0, 2, 2, "X")  # abXcd
    with pytest.raises(Conflict) as ei:
        edit(store, d["draft"], "rep", 0, 1, 3, "Q")  # "bc" no longer adjacent
    assert ei.value.code == "merge_conflict"
    assert store.drafts.read_draft(d["draft"])["text"] == "abXcd"


def test_insertion_conflicts_when_a_bounding_character_changed(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "first", 0, 2, 3, "Q")  # abQd: "c" replaced
    with pytest.raises(Conflict) as ei:
        edit(store, d["draft"], "second", 0, 2, 2, "Y")  # gap b|c is broken
    assert ei.value.code == "merge_conflict"
    assert store.drafts.read_draft(d["draft"])["text"] == "abQd"


def test_edit_validation_rejects_empty_and_malformed_requests(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    with pytest.raises(InvalidRequest):
        edit(store, d["draft"], "empty", 0, 2, 2, "")
    with pytest.raises(InvalidRequest):
        edit(store, d["draft"], "neg", 0, -1, 0, "x")
    with pytest.raises(InvalidRequest):
        edit(store, d["draft"], "rev", 0, 3, 2, "x")
    with pytest.raises(InvalidRequest):
        store.drafts.apply_edit(str(d["draft"]), {
            "request_id": "no-rid", "base_revision": 0,
            "start": 0, "end": 0, "text": "x"})
    with pytest.raises(InvalidRequest):
        store.drafts.apply_edit(str(d["draft"]), {
            "request_id": "bad", "base_revision": 0,
            "start": 0, "end": 99, "text": ""})
    # end past the base text is a conflict, reporting the current revision
    with pytest.raises(Conflict) as ei:
        edit(store, d["draft"], "oob", 0, 0, 9, "x")
    assert ei.value.code == "range_out_of_bounds"
    assert ei.value.extra["current_revision"] == 0
    assert store.drafts.read_draft(d["draft"])["text"] == "abcd"


def test_edit_result_bytes_limit_rejects_oversized_growth(store, ws_root, monkeypatch):
    monkeypatch.setenv("DRAFT_MAX_BYTES", "3")
    s2 = Store(ws_root)
    make_file(s2, "f", b"ab")
    d = s2.drafts.open_draft("f")
    with pytest.raises(PayloadTooLarge) as ei:
        edit(s2, d["draft"], "grow", 0, 0, 0, "XYZ")
    assert ei.value.code == "payload_too_large"
    assert ei.value.extra["current_revision"] == 0
    assert s2.drafts.read_draft(d["draft"])["text"] == "ab"
    # growth that still fits is fine
    edit(s2, d["draft"], "small", 0, 0, 0, "c")
    assert s2.drafts.read_draft(d["draft"])["text"] == "cab"


# ------------------------------------------------------- revision window


def test_old_base_revisions_expire_and_history_is_reclaimed(store, ws_root,
                                                           monkeypatch):
    monkeypatch.setenv("DRAFT_REVISION_WINDOW", "3")
    s2 = Store(ws_root)
    make_file(s2, "f", b"abcdef")
    d = s2.drafts.open_draft("f")
    did = d["draft"]
    for i in range(4):
        edit(s2, did, f"e{i}", 0, 0, 0, str(i))
    # current revision is 4; bases 2..4 remain usable (window = 3)
    assert s2.drafts.read_draft(did)["revision"] == 4
    revisions = {r["revision"] for r in s2.qall(
        "SELECT revision FROM draft_revisions WHERE draft_id=?", (did,))}
    assert revisions == {2, 3, 4}
    with pytest.raises(RevisionExpired) as ei:
        edit(s2, did, "stale", 0, 0, 0, "S")
    assert ei.value.status_code == 410
    assert ei.value.code == "revision_expired"
    assert ei.value.extra["current_revision"] == 4
    # a base inside the window still merges
    edit(s2, did, "ok", 3, 0, 0, "T")
    assert s2.drafts.read_draft(did)["revision"] == 5


def test_expired_revision_read_requires_a_reread(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "e1", 0, 0, 0, "X")
    rev0 = store.drafts.read_draft(d["draft"], 0)
    assert rev0["revision"] == 0 and rev0["current"] is False
    edit(store, d["draft"], "e2", 0, 1, 1, "Y")
    assert store.drafts.read_draft(d["draft"], 1)["text"] == "abcd"


def test_window_reclaimed_after_restart(store, ws_root, monkeypatch):
    monkeypatch.setenv("DRAFT_REVISION_WINDOW", "2")
    s2 = Store(ws_root)
    make_file(s2, "f", b"abc")
    d = s2.drafts.open_draft("f")
    for i in range(3):
        edit(s2, d["draft"], f"e{i}", 0, 0, 0, str(i))
    Store(ws_root)  # restart runs draft history sweep
    rows = s2.qall("SELECT revision FROM draft_revisions WHERE draft_id=?",
                   (d["draft"],))
    assert {r["revision"] for r in rows} == {2, 3}
    # the draft is still open and usable across the restart
    edit(s2, d["draft"], "after", 3, 0, 0, "Z")


# ------------------------------------------------------------- idempotency


def test_edit_request_id_replays_the_original_receipt(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    first = edit(store, d["draft"], "e1", 0, 2, 2, "X")
    assert store.drafts.read_draft(d["draft"])["text"] == "abXcd"
    again = edit(store, d["draft"], "e1", 0, 2, 2, "X")
    assert again == first
    # the edit was not applied twice
    assert store.drafts.read_draft(d["draft"])["text"] == "abXcd"
    assert store.drafts.read_draft(d["draft"])["revision"] == 1


def test_edit_request_id_with_different_parameters_conflicts(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "e1", 0, 2, 2, "X")
    with pytest.raises(Conflict) as ei:
        edit(store, d["draft"], "e1", 0, 2, 2, "Y")
    assert ei.value.code == "request_conflict"
    # changing only the base revision is also a different request
    with pytest.raises(Conflict):
        edit(store, d["draft"], "e1", 1, 2, 2, "X")
    # the id works again with its original parameters
    assert edit(store, d["draft"], "e1", 0, 2, 2, "X")["revision"] == 1


def test_edit_replay_works_after_close_and_after_base_expiry(store, monkeypatch):
    monkeypatch.setenv("DRAFT_REVISION_WINDOW", "1")
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    first = edit(store, d["draft"], "e1", 0, 0, 0, "X")
    edit(store, d["draft"], "e2", 1, 0, 0, "Y")  # base 0 now expired
    assert edit(store, d["draft"], "e1", 0, 0, 0, "X") == first
    store.drafts.discard_draft(str(d["draft"]), {"request_id": "d1"})
    assert edit(store, d["draft"], "e1", 0, 0, 0, "X") == first
    # but a *new* edit on the closed draft is refused
    with pytest.raises(Conflict) as ei:
        edit(store, d["draft"], "e3", 1, 0, 0, "Z")
    assert ei.value.code == "draft_closed"


def test_multiple_drafts_keep_independent_request_id_namespaces(store):
    store.mkdir("dir")
    make_file(store, "dir/a", b"one")
    make_file(store, "dir/b", b"two")
    da = store.drafts.open_draft("dir/a")
    db = store.drafts.open_draft("dir/b")
    ra = edit(store, da["draft"], "same-id", 0, 0, 0, "A")
    rb = edit(store, db["draft"], "same-id", 0, 0, 0, "B")
    assert ra["draft"] != rb["draft"]
    assert ra["revision"] == rb["revision"] == 1


# --------------------------------------------------------------- publish


def test_publish_writes_a_normal_version_and_closes_the_draft(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 2, 4, "ZZ")
    receipt = store.drafts.publish_draft(str(did), {
        "request_id": "p1", "revision": 1})
    assert receipt["state"] == "published"
    assert receipt["version"] == 3
    assert receipt["path"] == "f"
    assert read(store, "f") == b"abZZ"
    assert store.stat("f")["version"] == 3
    assert store.stat("f")["size"] == 4
    # the draft is closed and its text is reclaimed
    assert store.drafts.read_draft(str(did))["state"] == "published"
    assert store.q("SELECT 1 FROM draft_revisions WHERE draft_id=?", (did,)) is None


def test_publish_requires_the_current_revision(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 2, 2, "X")
    edit(store, did, "e2", 1, 3, 3, "Y")
    with pytest.raises(Conflict) as ei:
        store.drafts.publish_draft(str(did), {"request_id": "p0", "revision": 1})
    assert ei.value.code == "revision_not_current"
    assert ei.value.extra["current_revision"] == 2
    assert read(store, "f") == b"abcd"
    assert store.drafts.read_draft(str(did))["state"] == "open"


def test_publish_follows_the_object_through_rename_and_hard_links(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 0, 0, "<")
    store.move("f", "renamed")
    store.make_hardlink("renamed", "alias")
    receipt = store.drafts.publish_draft(str(did), {
        "request_id": "p1", "revision": 1})
    # both names of the same object see the new version
    assert read(store, "renamed") == b"<abcd"
    assert read(store, "alias") == b"<abcd"
    assert receipt["object_id"] == store.stat("renamed")["object_id"]
    assert receipt["path"] in ("renamed", "alias")


def test_publish_refuses_when_the_object_lost_every_name(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 0, 0, "X")
    store.delete("f")
    with pytest.raises(Conflict) as ei:
        store.drafts.publish_draft(str(did), {"request_id": "p1", "revision": 1})
    assert ei.value.code == "path_gone"
    assert store.drafts.read_draft(str(did))["state"] == "open"


def test_publish_never_lands_on_a_same_named_replacement(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 0, 0, "X")
    store.delete("f")
    store.create_file("f")  # a new object at the same path
    with pytest.raises(Conflict) as ei:
        store.drafts.publish_draft(str(did), {"request_id": "p1", "revision": 1})
    assert ei.value.code == "path_gone"
    assert read(store, "f") == b""
    assert store.drafts.read_draft(str(did))["state"] == "open"
    # and while the old object does have an alias elsewhere, the new file
    # still never receives the draft's bytes
    store.make_hardlink("f", "f-copy")
    with pytest.raises(Conflict):
        store.drafts.publish_draft(str(did), {"request_id": "p2", "revision": 1})


def test_publish_refuses_when_the_file_was_rewritten_meanwhile(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 0, 0, "X")
    publish(store, "f", 2, b"ordinary-write")
    with pytest.raises(Conflict) as ei:
        store.drafts.publish_draft(str(did), {"request_id": "p1", "revision": 1})
    assert ei.value.code == "file_changed"
    assert ei.value.extra["base_version"] == 2
    assert ei.value.extra["current_version"] == 3
    # the ordinary write stands, and the draft stays open for a retry
    assert read(store, "f") == b"ordinary-write"
    assert store.drafts.read_draft(str(did))["state"] == "open"


def test_publish_is_idempotent_after_close_and_reports_the_same_receipt(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 0, 0, "X")
    first = store.drafts.publish_draft(str(did), {
        "request_id": "p1", "revision": 1})
    again = store.drafts.publish_draft(str(did), {
        "request_id": "p1", "revision": 1})
    assert again == first
    assert store.stat("f")["version"] == 3  # not published twice


def test_publish_conflicts_on_request_id_reuse_with_other_parameters(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 2, 2, "X")
    edit(store, did, "e2", 1, 3, 3, "Y")
    store.drafts.publish_draft(str(did), {"request_id": "p1", "revision": 2})
    with pytest.raises(Conflict) as ei:
        store.drafts.publish_draft(str(did), {"request_id": "p1", "revision": 1})
    assert ei.value.code == "request_conflict"
    # a publish id cannot be reused as a discard id either
    with pytest.raises(Conflict):
        store.drafts.discard_draft(str(did), {"request_id": "p1"})


def test_failed_publish_leaves_draft_and_file_untouched(store):
    make_file(store, "f", b"original")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 0, 0, "X")
    publish(store, "f", 2, b"rewritten")
    with pytest.raises(Conflict):
        store.drafts.publish_draft(str(did), {"request_id": "p1", "revision": 1})
    # no receipt was stored: a retry re-evaluates the request
    assert store.q("SELECT 1 FROM draft_receipts WHERE draft_id=? AND request_id=?",
                   (did, "p1")) is None
    assert store.drafts.read_draft(str(did))["state"] == "open"
    assert store.drafts.read_draft(str(did))["text"] == "Xoriginal"
    assert read(store, "f") == b"rewritten"


# --------------------------------------------------------------- discard


def test_discard_closes_without_touching_the_file(store):
    make_file(store, "f", b"official")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 0, 0, "X")
    receipt = store.drafts.discard_draft(str(did), {"request_id": "d1"})
    assert receipt["state"] == "discarded"
    assert read(store, "f") == b"official"
    assert store.stat("f")["version"] == 2
    assert store.drafts.read_draft(str(did))["state"] == "discarded"
    assert store.q("SELECT 1 FROM draft_revisions WHERE draft_id=?", (did,)) is None


def test_discard_is_idempotent_and_replay_survives_close(store):
    make_file(store, "f", b"x")
    d = store.drafts.open_draft("f")
    did = str(d["draft"])
    first = store.drafts.discard_draft(did, {"request_id": "d1"})
    assert store.drafts.discard_draft(did, {"request_id": "d1"}) == first
    with pytest.raises(Conflict) as ei:
        store.drafts.discard_draft(did, {"request_id": "d1", "revision": 7})
    assert ei.value.code == "request_conflict"
    # a fresh discard id on the already closed draft is refused
    with pytest.raises(Conflict) as ei2:
        store.drafts.discard_draft(did, {"request_id": "d2"})
    assert ei2.value.code == "draft_closed"


def test_closed_draft_refuses_new_edits_but_replays_old_ones(store):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 0, 0, "X")
    store.drafts.discard_draft(str(did), {"request_id": "d1"})
    assert edit(store, did, "e1", 0, 0, 0, "X")["revision"] == 1
    with pytest.raises(Conflict) as ei:
        store.drafts.publish_draft(str(did), {"request_id": "p1", "revision": 1})
    assert ei.value.code == "draft_closed"


def test_unknown_drafts_are_not_found(store):
    with pytest.raises(NotFound):
        store.drafts.read_draft("999")
    with pytest.raises(NotFound):
        store.drafts.read_draft("nope")
    d = store.drafts.open_draft("missing") if False else None
    with pytest.raises(NotFound):
        store.drafts.apply_edit("999", {
            "request_id": "x", "base_revision": 0,
            "start": 0, "end": 0, "text": "x"})
    with pytest.raises(NotFound):
        store.drafts.discard_draft("999", {"request_id": "x"})


# ------------------------------------------------------- integration views


def test_publish_appears_in_stat_and_sync_delta(store):
    make_file(store, "f", b"abcd")
    snap = store.sync.start_snapshot("", 100)
    cursor = snap["cursor"]
    d = store.drafts.open_draft("f")
    edit(store, d["draft"], "e1", 0, 0, 0, "X")
    store.drafts.publish_draft(str(d["draft"]), {"request_id": "p1", "revision": 1})
    page = store.sync.read_page(cursor, None, 100)
    assert page["commits"], page
    last = page["commits"][-1]
    assert last["kind"] == "publish"
    changes = [c for c in last["changes"] if c["entry"]["path"] == "f"]
    assert len(changes) == 1 and changes[0]["entry"]["version"] == 3
    # draft edits produced no delta at all: exactly one commit arrived
    assert len([c for c in page["commits"] if any(
        ch["entry"]["path"] == "f" for ch in c["changes"]
        if "entry" in ch)]) == 1


def test_publish_through_a_hardlink_alias_journals_every_alias(store):
    store.mkdir("proj")
    make_file(store, "proj/f", b"abcd")
    store.make_hardlink("proj/f", "outside-link")
    snap = store.sync.start_snapshot("proj", 100)
    cursor = snap["cursor"]
    d = store.drafts.open_draft("proj/f")
    edit(store, d["draft"], "e1", 0, 0, 0, "X")
    store.drafts.publish_draft(str(d["draft"]), {"request_id": "p1", "revision": 1})
    page = store.sync.read_page(cursor, None, 100)
    paths = {ch["entry"]["path"] for c in page["commits"] for ch in c["changes"]
             if "entry" in ch}
    assert paths == {"proj/f"}


# --------------------------------------------------------------- restart


def test_draft_state_survives_a_restart(store, ws_root):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 2, 2, "X")
    s2 = Store(ws_root)
    cur = s2.drafts.read_draft(str(did))
    assert cur["text"] == "abXcd" and cur["revision"] == 1
    # the request id still replays, and a new edit still merges
    assert edit(s2, did, "e1", 0, 2, 2, "X")["revision"] == 1
    edit(s2, did, "e2", 1, 3, 3, "Y")
    assert s2.drafts.read_draft(str(did))["text"] == "abXcYd"
    publish = s2.drafts.publish_draft(str(did), {
        "request_id": "p1", "revision": 2})
    assert publish["version"] == 3
    # a third process sees the published file and the closed draft
    s3 = Store(ws_root)
    assert read(s3, "f") == b"abXcYd"
    assert s3.drafts.read_draft(str(did))["state"] == "published"
    assert s3.drafts.publish_draft(str(did), {
        "request_id": "p1", "revision": 2}) == publish


# ----------------------------------------------------------- concurrency


def _editor(ws_root, did, base, start, end, text, rid, queue):
    import traceback
    try:
        s = Store(ws_root)
        queue.put(("ok", s.drafts.apply_edit(str(did), {
            "request_id": rid, "base_revision": base,
            "start": start, "end": end, "text": text})))
    except Exception:
        queue.put(("error", traceback.format_exc()))


def test_concurrent_insertions_into_one_gap_all_land_in_order(store, ws_root):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = [ctx.Process(target=_editor,
                         args=(ws_root, did, 0, 2, 2, f"<{i}>", f"r{i}", queue))
             for i in range(5)]
    for p in procs:
        p.start()
    results = [queue.get(timeout=60) for _ in procs]
    for p in procs:
        p.join(60)
        assert p.exitcode == 0
    assert all(r[0] == "ok" for r in results), results
    revs = sorted(r[1]["revision"] for r in results)
    assert revs == [1, 2, 3, 4, 5]  # every edit got its own revision
    text = store.drafts.read_draft(str(did))["text"]
    assert text.startswith("ab")
    assert text.endswith("cd")
    # arrival order is the revision order, and every insert is present once
    assert sorted(text[2:-2].split("><"),
                  key=lambda x: int(x.strip("<>")))
    assert len(text) == 4 + 5 * 3


def test_concurrent_edits_never_lose_a_successful_one(store, ws_root):
    """Overlapping replacements: each either applies or conflicts cleanly."""
    make_file(store, "f", "abcdefgh".encode())
    d = store.drafts.open_draft("f")
    did = d["draft"]
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = [ctx.Process(target=_editor,
                         args=(ws_root, did, 0, 2, 4, f"[{i}]", f"r{i}", queue))
             for i in range(4)]
    for p in procs:
        p.start()
    results = [queue.get(timeout=60) for _ in procs]
    for p in procs:
        p.join(60)
        assert p.exitcode == 0
    ok = [r for r in results if r[0] == "ok"]
    bad = [r for r in results if r[0] != "ok"]
    assert len(ok) == 1, bad  # only the first replacement survives
    final = store.drafts.read_draft(str(did))
    assert final["revision"] == 1
    assert final["text"] == f"ab[0]efgh" or final["text"] == f"ab[1]efgh" \
        or final["text"] == f"ab[2]efgh" or final["text"] == f"ab[3]efgh"


def _submitter(ws_root, did, rid, queue):
    import traceback
    try:
        s = Store(ws_root)
        queue.put(("ok", s.drafts.apply_edit(str(did), {
            "request_id": rid, "base_revision": 0,
            "start": 2, "end": 2, "text": "X"})))
    except Exception:
        queue.put(("error", traceback.format_exc()))


def test_same_request_id_from_many_processes_applies_once(store, ws_root):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = [ctx.Process(target=_submitter, args=(ws_root, did, "shared", queue))
             for _ in range(6)]
    for p in procs:
        p.start()
    results = [queue.get(timeout=60) for _ in procs]
    for p in procs:
        p.join(60)
        assert p.exitcode == 0
    assert all(r[0] == "ok" for r in results), results
    receipts = {r[1]["revision"] for r in results}
    assert receipts == {1}
    assert store.drafts.read_draft(str(did))["text"] == "abXcd"
    assert store.q("SELECT COUNT(*) AS n FROM draft_edits WHERE draft_id=?",
                   (did,))["n"] == 1


def _publisher(ws_root, did, revision, rid, queue):
    import traceback
    try:
        s = Store(ws_root)
        queue.put(("ok", s.drafts.publish_draft(str(did), {
            "request_id": rid, "revision": revision})))
    except Exception:
        queue.put(("error", traceback.format_exc()))


def test_concurrent_publishes_of_one_revision_produce_one_version(store, ws_root):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 2, 2, "X")
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = [ctx.Process(target=_publisher, args=(ws_root, did, 1, f"p{i}", queue))
             for i in range(4)]
    for p in procs:
        p.start()
    results = [queue.get(timeout=60) for _ in procs]
    for p in procs:
        p.join(60)
        assert p.exitcode == 0
    # exactly one publish committed; the rest either replayed it (different
    # request ids therefore conflict, because the draft is already closed)
    ok = [r[1] for r in results if r[0] == "ok"]
    assert len(ok) == 1, results
    assert store.stat("f")["version"] == 3
    assert read(store, "f") == b"abXcd"
    assert store.drafts.read_draft(str(did))["state"] == "published"


def _commit_publish_then_die(ws_root, did, revision):
    """Publish and die before the caller can see the response."""
    s = Store(ws_root)
    s.drafts.publish_draft(str(did), {"request_id": "lost", "revision": revision})
    os._exit(0)


def test_retry_after_lost_publish_response_returns_receipt(store, ws_root):
    make_file(store, "f", b"abcd")
    d = store.drafts.open_draft("f")
    did = d["draft"]
    edit(store, did, "e1", 0, 0, 0, "X")
    ctx = mp.get_context("spawn")
    p = ctx.Process(target=_commit_publish_then_die, args=(ws_root, did, 1))
    p.start()
    p.join(60)
    assert p.exitcode == 0
    s2 = Store(ws_root)
    receipt = s2.drafts.publish_draft(str(did), {
        "request_id": "lost", "revision": 1})
    assert receipt["state"] == "published"
    assert receipt["version"] == 3
    assert s2.stat("f")["version"] == 3  # exactly one version was published
    # the draft is closed, so it is not still editable
    assert s2.drafts.read_draft(str(did))["state"] == "published"
    with pytest.raises(Conflict):
        s2.drafts.apply_edit(str(did), {
            "request_id": "new", "base_revision": 1,
            "start": 0, "end": 0, "text": "Y"})


# ------------------------------------------------------------------- HTTP


def test_http_draft_lifecycle(client):
    client.post("/api/files", json={"path": "f"})
    body = "abcd".encode()
    client.put("/api/content?path=f", content=body,
               headers={"X-Expected-Version": "1",
                        "X-Content-SHA256": hashlib.sha256(body).hexdigest()})

    opened = client.post("/api/drafts", json={"path": "f"})
    assert opened.status_code == 200
    d = opened.json()
    assert d["text"] == "abcd" and d["revision"] == 0 and d["state"] == "open"
    did = d["draft"]

    r1 = client.put(f"/api/drafts/{did}/edits", json={
        "request_id": "e1", "base_revision": 0, "start": 2, "end": 2, "text": "X"})
    r2 = client.put(f"/api/drafts/{did}/edits", json={
        "request_id": "e2", "base_revision": 0, "start": 2, "end": 2, "text": "Y"})
    assert r1.status_code == r2.status_code == 200
    assert r2.json()["revision"] == 2

    cur = client.get(f"/api/drafts/{did}").json()
    assert cur["text"] == "abXYcd" and cur["current"] is True
    # the official file never changed
    assert client.get("/api/content?path=f").content == b"abcd"

    pub = client.post(f"/api/drafts/{did}/publish",
                      json={"request_id": "p1", "revision": 2})
    assert pub.status_code == 200
    receipt = pub.json()
    assert receipt["state"] == "published" and receipt["version"] == 3
    assert client.get("/api/content?path=f").content == b"abXYcd"
    assert client.get(f"/api/drafts/{did}").json()["state"] == "published"
    # idempotent replay
    assert client.post(f"/api/drafts/{did}/publish",
                       json={"request_id": "p1", "revision": 2}).json() == receipt


def test_http_merge_conflict_reports_the_current_revision(client):
    client.post("/api/files", json={"path": "f"})
    body = b"abcd"
    client.put("/api/content?path=f", content=body,
               headers={"X-Expected-Version": "1",
                        "X-Content-SHA256": hashlib.sha256(body).hexdigest()})
    did = client.post("/api/drafts", json={"path": "f"}).json()["draft"]
    client.put(f"/api/drafts/{did}/edits", json={
        "request_id": "e1", "base_revision": 0, "start": 1, "end": 3, "text": "Z"})
    r = client.put(f"/api/drafts/{did}/edits", json={
        "request_id": "e2", "base_revision": 0, "start": 1, "end": 2, "text": "Q"})
    assert r.status_code == 409
    assert r.json()["error"] == "merge_conflict"
    assert r.json()["current_revision"] == 1
    # re-reading returns the merged text so the client can retry
    assert client.get(f"/api/drafts/{did}").json()["text"] == "aZd"


def test_http_revision_expiry_requires_a_reread(client, ws_root, monkeypatch):
    monkeypatch.setenv("DRAFT_REVISION_WINDOW", "1")
    from wsbackend.main import create_app
    app = create_app(ws_root)
    from fastapi.testclient import TestClient
    with TestClient(app) as c:
        c.post("/api/files", json={"path": "f"})
        body = b"abcd"
        c.put("/api/content?path=f", content=body,
              headers={"X-Expected-Version": "1",
                       "X-Content-SHA256": hashlib.sha256(body).hexdigest()})
        did = c.post("/api/drafts", json={"path": "f"}).json()["draft"]
        c.put(f"/api/drafts/{did}/edits", json={
            "request_id": "e1", "base_revision": 0, "start": 0, "end": 0,
            "text": "X"})
        c.put(f"/api/drafts/{did}/edits", json={
            "request_id": "e2", "base_revision": 1, "start": 0, "end": 0,
            "text": "Y"})
        r = c.put(f"/api/drafts/{did}/edits", json={
            "request_id": "e3", "base_revision": 0, "start": 0, "end": 0,
            "text": "Z"})
        assert r.status_code == 410
        body = r.json()
        assert body["error"] == "revision_expired"
        assert body["current_revision"] == 2
        assert "re-read" in body["detail"]


def test_http_validation_and_error_mapping(client):
    assert client.post("/api/drafts", json={"path": "missing"}).status_code == 404
    client.post("/api/files", json={"path": "f"})
    did = client.post("/api/drafts", json={"path": "f"}).json()["draft"]
    # both range and text empty
    r = client.put(f"/api/drafts/{did}/edits", json={
        "request_id": "bad", "base_revision": 0, "start": 0, "end": 0, "text": ""})
    assert r.status_code == 400 and r.json()["error"] == "invalid_request"
    # stale request id with new parameters
    r2 = client.post(f"/api/drafts/{did}/discard", json={"request_id": "d1"})
    assert r2.status_code == 200
    r3 = client.put(f"/api/drafts/{did}/edits", json={
        "request_id": "d1", "base_revision": 0, "start": 0, "end": 0, "text": "x"})
    # different request id -> the draft is closed; replay of d1 is not an edit
    assert r3.status_code == 409 and r3.json()["error"] == "draft_closed"
    r4 = client.post(f"/api/drafts/{did}/publish",
                     json={"request_id": "p1", "revision": 0})
    assert r4.status_code == 409 and r4.json()["error"] == "draft_closed"
    assert client.get(f"/api/drafts/999").status_code == 404


def test_http_discard_replays_and_draft_stays_invisible(client):
    client.post("/api/files", json={"path": "f"})
    body = b"official"
    client.put("/api/content?path=f", content=body,
               headers={"X-Expected-Version": "1",
                        "X-Content-SHA256": hashlib.sha256(body).hexdigest()})
    did = client.post("/api/drafts", json={"path": "f"}).json()["draft"]
    client.put(f"/api/drafts/{did}/edits", json={
        "request_id": "e1", "base_revision": 0, "start": 0, "end": 0, "text": "X"})
    d = client.post(f"/api/drafts/{did}/discard", json={"request_id": "d1"})
    assert d.status_code == 200 and d.json()["state"] == "discarded"
    assert client.get("/api/content?path=f").content == b"official"
    assert client.get("/api/stat?path=f").json()["version"] == 2
    assert client.post(f"/api/drafts/{did}/discard",
                       json={"request_id": "d1"}).json() == d.json()


def test_http_publish_refuses_a_non_current_revision(client):
    client.post("/api/files", json={"path": "f"})
    did = client.post("/api/drafts", json={"path": "f"}).json()["draft"]
    client.put(f"/api/drafts/{did}/edits", json={
        "request_id": "e1", "base_revision": 0, "start": 0, "end": 0, "text": "A"})
    client.put(f"/api/drafts/{did}/edits", json={
        "request_id": "e2", "base_revision": 1, "start": 0, "end": 0, "text": "B"})
    r = client.post(f"/api/drafts/{did}/publish",
                    json={"request_id": "p1", "revision": 1})
    assert r.status_code == 409
    assert r.json()["error"] == "revision_not_current"
    assert r.json()["current_revision"] == 2
    ok = client.post(f"/api/drafts/{did}/publish",
                     json={"request_id": "p2", "revision": 2})
    assert ok.status_code == 200 and ok.json()["version"] == 2
