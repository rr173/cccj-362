"""Multi-worker smoke for the synchronisation API.

Run a real uvicorn cluster first:

    WORKSPACE_ROOT=/tmp/sync-smoke-ws SYNC_HISTORY_WINDOW=20 \
      python -m uvicorn --factory --app-dir . \
        wsbackend.main:create_app_from_env --workers 4 --port 8766

Then:  python tests/sync_smoke.py
"""
import sys

import httpx

BASE = "http://127.0.0.1:8766"


def snapshot_all(c, scope, page_size=3):
    page = c.post("/api/sync/snapshot",
                  json={"path": scope, "page_size": page_size}).json()
    entries = {}
    anchor = page["anchor_seq"]
    while True:
        for e in page["entries"]:
            entries[e["path"]] = e
        if page["done"]:
            return entries, page["cursor"], anchor
        page = c.get("/api/sync/page",
                     params={"cursor": page["cursor"],
                             "page_size": page_size}).json()


def pull(c, cursor):
    commits = []
    while True:
        page = c.get("/api/sync/page",
                     params={"cursor": cursor, "max_commits": 2}).json()
        commits.extend(page["commits"])
        cursor = page["cursor"]
        if not page["has_more"]:
            return commits, cursor


def main():
    c = httpx.Client(base_url=BASE, timeout=30)
    assert c.get("/health").status_code == 200
    c.post("/api/dirs", json={"path": "proj"})
    c.post("/api/dirs", json={"path": "proj/d"})
    for i in range(8):
        c.post("/api/files", json={"path": f"proj/d/f{i}"})

    # paged initial snapshot, small pages, served by arbitrary workers
    entries, cursor, anchor = snapshot_all(c, "proj", page_size=3)
    assert len(entries) == 10, len(entries)  # root + dir + 8 files

    # hard links share identity
    c.post("/api/links", json={"source": "proj/d/f0",
                               "destination": "proj/alias0"})
    # a flurry of mutations, each landing on whichever worker accepts it
    for i in range(8):
        c.put(f"/api/content?path=proj/d/f{i}", content=f"b{i}".encode(),
              headers={"X-Expected-Version": "1",
                       "X-Content-SHA256": __import__("hashlib").sha256(
                           f"b{i}".encode()).hexdigest()})
    c.post("/api/move", json={"source": "proj/d/f7",
                              "destination": "proj/moved7"})
    c.post("/api/delete", json={"path": "proj/d/f6"})

    commits, cursor = pull(c, cursor)
    assert commits  # something was delivered
    # apply every commit onto the bootstrapped index
    for commit in commits:
        for ch in commit["changes"]:
            if ch["change"] == "removed":
                entries.pop(ch["path"], None)
            else:
                entries[ch["entry"]["path"]] = ch["entry"]

    # index now equals a fresh snapshot taken from another worker
    fresh, _, _ = snapshot_all(c, "proj", page_size=7)
    assert set(fresh) == set(entries), (set(fresh) ^ set(entries))
    for path, e in entries.items():
        assert e == fresh[path], path

    # alias identity and moved/removed paths
    assert entries["proj/alias0"]["object_id"] == entries["proj/d/f0"]["object_id"]
    assert "proj/moved7" in entries and "proj/d/f7" not in entries
    assert "proj/d/f6" not in entries
    # every file write bumped the version
    assert entries["proj/d/f0"]["version"] == 2

    # cursor re-read is idempotent while inside the retention window
    again = c.get("/api/sync/page",
                  params={"cursor": anchor and cursor}).json()
    assert again["commits"] == [] and again["has_more"] is False

    # retention expiry: fill the window and confirm an old delta cursor dies
    old_cursor = cursor
    for i in range(25):
        c.post("/api/files", json={"path": f"proj/rot{i}"})
    r = c.get("/api/sync/page", params={"cursor": old_cursor})
    assert r.status_code == 410 and r.json()["error"] == "cursor_expired"

    # re-initialise after expiry and converge again
    entries2, cursor2, _ = snapshot_all(c, "proj", page_size=100)
    fresh2, _, _ = snapshot_all(c, "proj", page_size=100)
    assert set(entries2) == set(fresh2)

    print("ALL SYNC MULTI-WORKER CHECKS PASSED")


if __name__ == "__main__":
    sys.exit(main())
