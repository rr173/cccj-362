"""End-to-end tests for the HTTP synchronisation API.

These tests double as a specification of how a remote-editor client keeps an
index of one subscribed scope:

1. ``POST /api/sync/snapshot`` materialises the scope at one committed point
   and returns the first page plus an opaque cursor.
2. Repeated ``GET /api/sync/page`` walks the frozen snapshot pages; the final
   snapshot page hands back a *delta* cursor.
3. Every later ``GET /api/sync/page`` with the delta cursor returns whole
   commits; applying removed/added/changed changes in order reproduces the
   server-side index at ``checked_until``.
"""

import hashlib

import pytest


def hdr(data: bytes, version: int) -> dict[str, str]:
    return {
        "X-Content-SHA256": hashlib.sha256(data).hexdigest(),
        "X-Expected-Version": str(version),
    }


# --------------------------------------------------------------------- helpers

class ClientIndex:
    """Minimal reference implementation of a client-side scope index."""

    def __init__(self, client, scope: str, page_size: int = 3):
        self.client = client
        self.scope = scope
        self.entries: dict[str, dict] = {}
        self.cursor = self._bootstrap(page_size)

    def _bootstrap(self, page_size: int) -> str:
        r = self.client.post(
            "/api/sync/snapshot",
            json={"path": self.scope, "page_size": page_size},
        )
        assert r.status_code == 200, r.text
        page = r.json()
        anchor = page["anchor_seq"]
        while True:
            for e in page["entries"]:
                self.entries[e["path"]] = e
            if page["done"]:
                assert page["cursor_kind"] == "delta"
                return page["cursor"]
            cursor = page["cursor"]
            page = self.client.get(
                "/api/sync/page",
                params={"cursor": cursor, "page_size": page_size},
            ).json()
            assert page["kind"] == "snapshot"
            assert page["anchor_seq"] == anchor  # frozen across pages

    def pull(self, max_commits: int = 50) -> list[dict]:
        seen = []
        while True:
            r = self.client.get(
                "/api/sync/page",
                params={"cursor": self.cursor, "max_commits": max_commits},
            )
            assert r.status_code == 200, r.text
            page = r.json()
            assert page["kind"] == "delta"
            self.cursor = page["cursor"]
            for commit in page["commits"]:
                seen.append(commit)
                for ch in commit["changes"]:
                    if ch["change"] == "removed":
                        self.entries.pop(ch["path"], None)
                    else:
                        self.entries[ch["entry"]["path"]] = ch["entry"]
            if not page["has_more"]:
                return seen


def write_file(client, path: str, body: bytes, expected: int) -> None:
    r = client.put(f"/api/content?path={path}", content=body,
                   headers=hdr(body, expected))
    assert r.status_code == 200, r.text


def change_path(ch: dict) -> str:
    return ch["path"] if ch["change"] == "removed" else ch["entry"]["path"]


# --------------------------------------------------------------------- tests

def test_snapshot_includes_scope_root_and_whole_subtree(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/dirs", json={"path": "proj/deep"})
    client.post("/api/dirs", json={"path": "proj/deep/nest"})
    client.post("/api/files", json={"path": "proj/f"})
    client.post("/api/files", json={"path": "proj/deep/nest/g"})
    r = client.post("/api/sync/snapshot", json={"path": "proj", "page_size": 2})
    assert r.status_code == 200
    page = r.json()
    assert page["kind"] == "snapshot"
    assert page["scope"] == "proj"
    paths = []
    while True:
        paths += [e["path"] for e in page["entries"]]
        if page["done"]:
            break
        page = client.get("/api/sync/page",
                          params={"cursor": page["cursor"], "page_size": 2}).json()
    # keyset order is strictly increasing across pages
    assert all(paths[i] < paths[i + 1] for i in range(len(paths) - 1))
    assert set(paths) == {
        "proj", "proj/f", "proj/deep", "proj/deep/nest", "proj/deep/nest/g"}
    # file entries carry version/size/summary; directory entries do not
    first = client.post("/api/sync/snapshot", json={"path": "proj"}).json()
    file_entry = next(e for e in first["entries"] if e["path"] == "proj/f")
    dir_entry = next(e for e in first["entries"] if e["path"] == "proj")
    assert set(file_entry) == {"path", "type", "object_id", "version",
                               "size", "sha256"}
    assert set(dir_entry) == {"path", "type", "object_id"}
    assert file_entry["sha256"] == hashlib.sha256(b"").hexdigest()


def test_root_scope_snapshot_uses_empty_path(client):
    client.post("/api/dirs", json={"path": "a"})
    client.post("/api/files", json={"path": "a/f"})
    r = client.post("/api/sync/snapshot", json={"path": "", "page_size": 1})
    page = r.json()
    paths = []
    while True:
        paths += [e["path"] for e in page["entries"]]
        if page["done"]:
            break
        page = client.get("/api/sync/page",
                          params={"cursor": page["cursor"], "page_size": 1}).json()
    assert "" in paths  # workspace root represented by the empty path
    assert "a" in paths and "a/f" in paths


def test_snapshot_is_frozen_while_workspace_keeps_changing(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/files", json={"path": "proj/keep"})
    page = client.post("/api/sync/snapshot",
                       json={"path": "proj", "page_size": 1}).json()
    anchor = page["anchor_seq"]
    # mutate while the client is still paging through the frozen copy
    client.post("/api/files", json={"path": "proj/late"})
    client.post("/api/delete", json={"path": "proj/keep"})
    seen = []
    while True:
        seen += [e["path"] for e in page["entries"]]
        if page["done"]:
            break
        page = client.get("/api/sync/page",
                          params={"cursor": page["cursor"], "page_size": 1}).json()
        assert page["anchor_seq"] == anchor
    assert set(seen) == {"proj", "proj/keep"}  # late changes excluded
    # the delta cursor then catches the post-anchor changes
    delta = client.get("/api/sync/page",
                       params={"cursor": page["cursor"]}).json()
    flat = {change_path(c): c["change"]
            for commit in delta["commits"] for c in commit["changes"]}
    assert flat["proj/late"] == "added"
    assert flat["proj/keep"] == "removed"


def test_client_index_converges_after_mixed_operations(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/dirs", json={"path": "proj/d"})
    client.post("/api/files", json={"path": "proj/d/a"})
    client.post("/api/files", json={"path": "proj/d/b"})
    idx = ClientIndex(client, "proj", page_size=2)
    assert set(idx.entries) == {"proj", "proj/d", "proj/d/a", "proj/d/b"}

    write_file(client, "proj/d/a", b"one", 1)
    client.post("/api/move", json={"source": "proj/d/b",
                                   "destination": "proj/d/b2"})
    client.post("/api/links", json={"source": "proj/d/a",
                                    "destination": "proj/alias"})
    client.post("/api/delete", json={"path": "proj/d/b2"})
    idx.pull()
    assert set(idx.entries) == {"proj", "proj/d", "proj/d/a", "proj/alias"}
    # hard-linked aliases share the stable object identity
    assert (idx.entries["proj/d/a"]["object_id"]
            == idx.entries["proj/alias"]["object_id"])
    assert idx.entries["proj/d/a"]["version"] == 2
    # and the index matches a fresh server-side snapshot exactly
    fresh = client.post("/api/sync/snapshot", json={"path": "proj"}).json()
    fresh_paths = {e["path"]: e for e in fresh["entries"]}
    while not fresh["done"]:
        fresh = client.get("/api/sync/page",
                           params={"cursor": fresh["cursor"]}).json()
        fresh_paths.update({e["path"]: e for e in fresh["entries"]})
    assert set(fresh_paths) == set(idx.entries)
    for path, entry in idx.entries.items():
        assert entry == fresh_paths[path]


def test_delete_and_recreate_same_path_gets_distinct_identity(client):
    client.post("/api/files", json={"path": "f"})
    idx = ClientIndex(client, "", page_size=2)
    old_id = idx.entries["f"]["object_id"]
    body = b"same bytes"
    write_file(client, "f", body, 1)
    client.post("/api/delete", json={"path": "f"})
    client.post("/api/files", json={"path": "f"})
    write_file(client, "f", body, 1)  # identical content, brand-new object
    idx.pull()
    assert idx.entries["f"]["object_id"] != old_id
    assert idx.entries["f"]["sha256"] == hashlib.sha256(body).hexdigest()
    # a further pull after convergence delivers nothing
    assert idx.pull() == []


def test_scope_follows_logical_path_after_move_and_recreation(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/files", json={"path": "proj/f"})
    idx = ClientIndex(client, "proj", page_size=1)
    # move the whole directory away; subscription stays on the logical path
    client.post("/api/move", json={"source": "proj", "destination": "archive"})
    idx.pull()
    assert set(idx.entries) == set()  # the logical path no longer exists
    # recreate the same logical path with different content
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/files", json={"path": "proj/new"})
    idx.pull()
    assert set(idx.entries) == {"proj", "proj/new"}
    # the old tree is reachable elsewhere but is not part of this scope
    delta = client.get("/api/sync/page",
                       params={"cursor": idx.cursor}).json()
    assert delta["commits"] == []


def test_hardlink_write_outside_scope_updates_inside_alias(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/dirs", json={"path": "other"})
    client.post("/api/files", json={"path": "proj/f"})
    client.post("/api/links", json={"source": "proj/f",
                                    "destination": "other/link"})
    idx = ClientIndex(client, "proj", page_size=2)
    write_file(client, "other/link", b"via-outside-alias", 1)
    idx.pull()
    assert idx.entries["proj/f"]["version"] == 2
    assert idx.entries["proj/f"]["sha256"] == hashlib.sha256(
        b"via-outside-alias").hexdigest()


def test_handle_write_updates_surviving_path_aliases(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/files", json={"path": "proj/f"})
    client.post("/api/links", json={"source": "proj/f",
                                    "destination": "proj/alias"})
    h = client.post("/api/open", json={"path": "proj/f"}).json()["handle"]
    idx = ClientIndex(client, "proj", page_size=1)
    body = b"through-handle"
    r = client.put(f"/api/handles/{h}/content", content=body,
                   headers=hdr(body, 1))
    assert r.status_code == 200
    idx.pull()
    for path in ("proj/f", "proj/alias"):
        assert idx.entries[path]["version"] == 2
        assert idx.entries[path]["sha256"] == hashlib.sha256(body).hexdigest()


def test_failed_and_uncommitted_writes_are_invisible(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/files", json={"path": "proj/f"})
    idx = ClientIndex(client, "proj", page_size=1)
    # checksum failure: no version, no journal commit
    bad = b"bad"
    r = client.put("/api/content?path=proj/f", content=bad,
                   headers={**hdr(bad, 1),
                            "X-Content-SHA256": "ab" * 32})
    assert r.status_code == 422
    # version conflict: optimistic lock rejects the stale write
    good = b"good"
    write_file(client, "proj/f", good, 1)
    r2 = client.put("/api/content?path=proj/f", content=b"late",
                    headers=hdr(b"late", 1))
    assert r2.status_code == 409
    commits = idx.pull()
    assert len(commits) == 1  # only the successful publish
    assert idx.entries["proj/f"]["version"] == 2
    assert idx.entries["proj/f"]["sha256"] == hashlib.sha256(good).hexdigest()


def test_delta_pages_limit_commits_and_never_split_one(client):
    client.post("/api/dirs", json={"path": "proj"})
    idx = ClientIndex(client, "proj")
    for i in range(5):
        client.post("/api/files", json={"path": f"proj/f{i}"})
    page = client.get("/api/sync/page",
                      params={"cursor": idx.cursor, "max_commits": 2}).json()
    assert len(page["commits"]) == 2
    assert page["has_more"] is True
    # the returned cursor is a resumable position
    page2 = client.get("/api/sync/page",
                       params={"cursor": page["cursor"], "max_commits": 2}).json()
    assert [c["seq"] for c in page2["commits"]] == [
        c["seq"] + 2 for c in page["commits"]]
    # one commit remains; draining it ends with has_more False
    drained = client.get("/api/sync/page",
                         params={"cursor": page2["cursor"]}).json()
    assert len(drained["commits"]) == 1
    assert drained["has_more"] is False
    # an empty page still reports the position checked up to and is re-readable
    idle = client.get("/api/sync/page",
                      params={"cursor": drained["cursor"]}).json()
    assert idle["commits"] == []
    assert idle["checked_until"] == drained["checked_until"]
    assert idle["has_more"] is False
    assert client.get("/api/sync/page",
                      params={"cursor": drained["cursor"]}).json()["commits"] == []


def test_same_cursor_can_be_reread_for_delivered_changes(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/files", json={"path": "proj/f"})
    idx = ClientIndex(client, "proj")
    write_file(client, "proj/f", b"x", 1)
    page = client.get("/api/sync/page",
                      params={"cursor": idx.cursor}).json()
    assert len(page["commits"]) == 1
    again = client.get("/api/sync/page",
                       params={"cursor": idx.cursor}).json()
    assert again == page  # stateless cursor: identical re-read


def test_swap_across_scope_boundary_reports_descendants(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/dirs", json={"path": "outside"})
    client.post("/api/dirs", json={"path": "proj/d"})
    client.post("/api/files", json={"path": "proj/d/inner"})
    client.post("/api/files", json={"path": "outside/x"})
    idx = ClientIndex(client, "proj", page_size=1)
    client.post("/api/swap", json={"a": "proj/d", "b": "outside/x"})
    idx.pull()
    # the directory (and its descendant) left; the file from outside took
    # over the exact name slot proj/d
    assert "proj/d/inner" not in idx.entries
    assert idx.entries["proj/d"]["type"] == "file"
    # the displaced directory now lives at outside/x; swap it back
    client.post("/api/swap", json={"a": "proj/d", "b": "outside/x"})
    idx.pull()
    assert idx.entries["proj/d"]["type"] == "dir"
    assert "proj/d/inner" in idx.entries


def test_restore_point_replace_emits_one_complete_commit(client):
    client.post("/api/dirs", json={"path": "proj"})
    client.post("/api/dirs", json={"path": "proj/target"})
    client.post("/api/files", json={"path": "proj/target/old"})
    client.post("/api/dirs", json={"path": "proj/target/olddir"})
    point = client.post("/api/restore-points",
                        json={"path": "proj/target"}).json()
    # mutate the target after the point was saved
    client.post("/api/files", json={"path": "proj/target/extra"})
    idx = ClientIndex(client, "proj", page_size=2)
    r = client.post(f"/api/restore-points/{point['id']}/restore",
                    json={"request_id": "r-1", "target": "proj/target"})
    assert r.status_code == 200
    # a retried restore with the same request id changes nothing more
    r2 = client.post(f"/api/restore-points/{point['id']}/restore",
                     json={"request_id": "r-1", "target": "proj/target"})
    assert r2.status_code == 200 and r2.json() == r.json()
    commits = idx.pull()
    restore_commits = [c for c in commits if c["kind"] == "restore"]
    assert len(restore_commits) == 1  # idempotent retry adds no change
    paths = {change_path(ch): ch["change"]
             for ch in restore_commits[0]["changes"]}
    assert paths["proj/target/extra"] == "removed"
    assert paths["proj/target/old"] in ("added", "changed")
    # whole committed index matches the server
    fresh = client.post("/api/sync/snapshot", json={"path": "proj"}).json()
    fresh_paths = {e["path"] for e in fresh["entries"]}
    while not fresh["done"]:
        fresh = client.get("/api/sync/page",
                           params={"cursor": fresh["cursor"]}).json()
        fresh_paths |= {e["path"] for e in fresh["entries"]}
    assert fresh_paths == set(idx.entries)


def test_tampered_or_wrong_kind_cursor_rejected(client):
    client.post("/api/dirs", json={"path": "proj"})
    for i in range(3):
        client.post("/api/files", json={"path": f"proj/f{i}"})
    page = client.post("/api/sync/snapshot",
                       json={"path": "proj", "page_size": 2}).json()
    assert page["cursor_kind"] == "snapshot"
    good = page["cursor"]
    # not a cursor at all
    assert client.get("/api/sync/page", params={"cursor": "not-a-cursor"}
                      ).status_code == 400
    body, mac = good.split(".")
    # flip a byte of the signature while keeping its length
    flipped = ("a" if mac[-1] != "a" else "b") + mac[:-1]
    r = client.get("/api/sync/page", params={"cursor": body + "." + flipped})
    assert r.status_code == 400 and r.json()["error"] == "invalid_cursor"
    # alter the payload but keep the old signature: HMAC no longer matches
    import json as _json
    import base64
    pad = "=" * (-len(body) % 4)
    payload = _json.loads(base64.urlsafe_b64decode(body + pad))
    payload["t"] = "d"
    wrong = base64.urlsafe_b64encode(
        _json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).rstrip(b"=").decode()
    r2 = client.get("/api/sync/page", params={"cursor": wrong + "." + mac})
    assert r2.status_code == 400 and r2.json()["error"] == "invalid_cursor"


def test_snapshot_of_missing_scope_is_404(client):
    r = client.post("/api/sync/snapshot", json={"path": "nope"})
    assert r.status_code == 404 and r.json()["error"] == "not_found"


def test_invalid_paging_arguments(client):
    client.post("/api/dirs", json={"path": "proj"})
    for i in range(4):
        client.post("/api/files", json={"path": f"proj/f{i}"})
    # small page size keeps the first response on a snapshot cursor
    page = client.post("/api/sync/snapshot",
                       json={"path": "proj", "page_size": 2}).json()
    assert page["cursor_kind"] == "snapshot"
    r = client.get("/api/sync/page",
                   params={"cursor": page["cursor"], "page_size": 0})
    assert r.status_code == 400 and r.json()["error"] == "invalid_request"
    r = client.get("/api/sync/page",
                   params={"cursor": page["cursor"], "max_commits": -1})
    assert r.status_code == 400
