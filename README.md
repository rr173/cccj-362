# Shared Workspace File Backend

A multi-process, crash-safe file backend for a remote editor. Clients work
exclusively with **logical workspace paths** and opaque **handle ids**; real
server filesystem paths are never accepted or returned.

## Stack

- **FastAPI** HTTP layer (streaming up- and download)
- **SQLite (WAL)** as the single metadata authority shared by all web processes
- **Real local files** under `blobs/` holding immutable object content
- Everything runs on the standard library plus FastAPI/uvicorn/pydantic

## Storage model

Two layers, kept consistent by committing them together:

| Layer | Contents |
| --- | --- |
| `meta.db` | `objects` (file/directory inode), `object_versions` (version → blob), `entries` (directory entries: parent/name/child), `handles`, `pins`, plus the sync journal (`sync_commits`, `sync_changes`) and frozen initial-sync copies (`sync_snapshots`, `sync_snapshot_rows`) |
| `blobs/xx/yy/<rowid>` | one immutable content file per object version |
| `tmp/` | streaming uploads in progress |

- A **file object** is the inode. Multiple `entries` can point at the same
  file object → hard links. Directories have exactly one entry (directory
  hard links are rejected).
- A **handle** binds to an object id, never to a path. Renaming, swapping,
  deleting and recreating a same-named path never redirects an open handle.
- Each write creates a new **object version** with an object-local,
  monotonically increasing version number, gated by an optimistic
  `X-Expected-Version`. Concurrent same-version writes serialise through
  SQLite; at most one wins, the rest get `409 version_conflict`.
- A **pin** fixes a specific version for an in-flight download so the reader
  always finishes the bytes it started with even after a newer version is
  published. Unpinned old versions are garbage collected, so history does
  not grow without bound.

### Atomicity and crash safety

- Every structural mutation is one `BEGIN IMMEDIATE` transaction, so path
  resolution and the mutation it feeds always see one directory state (a
  move can never splice a pre-move parent onto a post-move child).
- An upload streams to `tmp/`, is length/SHA-256 validated, then the blob is
  `rename(2)`d into place inside the version transaction. A failed checksum
  changes nothing; an unconfirmed publish leaves at most an orphan that
  startup recovery deletes.
- `swap` exchanges two entries through a unique temporary name in three
  statements inside one transaction. No other process can observe an
  intermediate state, so neither path is ever briefly missing; a directory
  carries its whole subtree with it. Ancestor-related paths are rejected.
- On restart, recovery (serialised by an flock) clears stale pins and
  unfinished uploads, garbage-collects unreachable objects/versions and
  removes orphan blob files. Persistent handles survive restarts; closing a
  handle is idempotent and safe to retry.
- An object is reclaimed only when it has **no entry, no handle and no pin**.
  Deleting the last name keeps it alive under open handles; closing the last
  handle physically removes its blobs.

## Running

```bash
pip install -r requirements.txt
WORKSPACE_ROOT=/path/to/workspace-data \
  python -m uvicorn --factory --app-dir . wsbackend.main:create_app_from_env \
    --workers 4 --port 8000
```

Multiple uvicorn workers share one `WORKSPACE_ROOT` safely.

## HTTP API

All paths are workspace-relative logical strings (e.g. `docs/note.txt`).

### Tree operations
| Method & path | Body | Meaning |
| --- | --- | --- |
| `POST /api/dirs` | `{"path": "a/b"}` | create a directory (parent must exist) |
| `POST /api/files` | `{"path": "a/f"}` | create an empty file (version 1) |
| `POST /api/links` | `{"source","destination"}` | hard link (files only) |
| `POST /api/move` | `{"source","destination"}` | rename/move; cycles rejected |
| `POST /api/swap` | `{"a","b"}` | atomic exchange; ancestor pairs rejected |
| `POST /api/delete` | `{"path"}` | remove a name (dirs must be empty) |
| `GET  /api/ls?path=` | — | direct members at one point in time |
| `GET  /api/stat?path=` | — | object id, type, version/size/sha256 |

### Handles (files only)
| Method & path | Meaning |
| --- | --- |
| `POST /api/open` `{"path"}` | open a persistent handle |
| `GET  /api/handles/{id}` | current object/version of a handle |
| `GET  /api/handles/{id}/content` | stream the object's current bytes |
| `PUT  /api/handles/{id}/content` | write a new version through the handle |
| `POST /api/handles/{id}/close` | close (idempotent, retriable) |

### Content
| Method & path | Headers | Meaning |
| --- | --- | --- |
| `GET /api/content?path=` | — | stream; `X-Version`, `X-Content-SHA256` returned |
| `PUT /api/content?path=` | `X-Expected-Version`, `X-Content-SHA256` | streaming whole-body replace |

Upload bodies are spooled in fixed-size chunks (the full file is never held
in memory) and rejected with `422 checksum_mismatch` on length or SHA-256
failure without altering the existing version.

### Restore points
A restore point is a saved copy of one non-root directory. It can later
restore that directory over any existing non-root directory, any number of
times, and can be deleted when no longer needed.

| Method & path | Body | Meaning |
| --- | --- | --- |
| `POST /api/restore-points` | `{"path": "docs"}` | save a point of an existing directory |
| `GET /api/restore-points` | — | list points (`id`, `source_path`, `created_at`) |
| `DELETE /api/restore-points/{id}` | — | delete a point |
| `POST /api/restore-points/{id}/restore` | `{"request_id","target"}` | replace `target` with the point |

Restoring returns a receipt, e.g.

```json
{"request_id": "r-1", "restore_point": "rp-…", "target": "docs",
 "object_id": 42, "replaced_object_id": 17, "files": 3, "directories": 2}
```

Semantics:

- **What is saved** is exactly what the committed directory holds at the
  moment of `POST`: names, empty subdirectories, file bytes, and, for every
  file, the group of names *inside this tree* that are hard links of one
  object. A link whose other names all live outside the saved tree is
  recorded as an ordinary single-name file (the outside names are not part
  of the point). Saving reads one tree snapshot; content is copied out (or,
  where the filesystem allows, hard-linked to the immutable version blob,
  which costs no bytes). The point is independent of the live tree: renaming
  the source, deleting it, or writing through a hard link alias elsewhere
  leaves the point usable, including across a process restart.
- **Restoring** replaces the target's entry in one transaction. Every other
  process sees the complete old or the complete new tree. Names not present
  in the point are removed. Every restored file is a **new object** starting
  at version 1: a set of names that was one file at save time is one new
  object again (still mutually hard-linked), while distinct files that merely
  had equal bytes stay distinct. Repeated restores of one point each produce
  independent trees.
- **Old objects are never reused.** Handles opened on the old tree, in-flight
  downloads (`GET /api/content` pins), and hard links outside the target keep
  reading/writing their original object. New content is materialised before
  commit under `snap/` staging, so a rejected, invalid or missing point never
  leaves half a tree.
- **Ordering.** A restore serialises in the same SQLite write transactions as
  moves, swaps, links and version publishes, so any concurrent mix has a
  well-defined complete-operation order. Content copying happens outside the
  tree lock (restore points live in their own database), so writes to other
  directories do not wait for a large copy.
- **Idempotency.** `request_id` is the caller's idempotency key. A retry with
  the same id and parameters returns the original success receipt — even if
  the target has since been edited or the point deleted — and does not
  restore again. Reusing an id with different parameters is
  `409 request_conflict`. If the process dies after the commit, the receipt
  is already stored; if it dies before, the retry performs the restore
  (a rollback leaves nothing behind).
- **Deleting a point** removes its saved content and prevents *new* restores
  of it. Files already spliced into the workspace, and old objects still in
  use, are unaffected; retries of an already committed `request_id` still
  return their receipt.
- **Reclamation.** Snapshot content is unlinked when its point is deleted
  and orphaned at startup; staging directories left by a crash are swept
  when stale. The old tree displaced by a restore is collected in the same
  commit (its objects lose every name), except for objects still named by
  an outside hard link, an open handle or a download pin — those stay alive
  and are collected once the last of those references goes away, exactly as
  for ordinary deletes. Unreferenced blob files younger than the upload
  staleness window are left for a later restart so they are never mistaken
  for crash leftovers while another process is still committing them.

Points are stored in `snapshot.db` / `snapshot-work.db` plus `snap/` under
`WORKSPACE_ROOT`; startup recovery (shared by all workers via an flock)
drops unreferenced snapshot rows and content files.

### Error codes
`400 invalid_path`, `400 invalid_request`, `404 not_found`, `409 conflict`
(`version_conflict`, `ancestor_cycle`, `ancestor_relation`, `dir_hardlink`,
`dir_not_empty`, `not_file`, `not_directory`, `request_conflict`),
`422 checksum_mismatch`.

## Synchronisation API

A remote editor that lost its connection must not have to re-read the whole
workspace. Two endpoints maintain an index of one **scope** — a caller-given
logical path meaning that location and everything below it. The subscription
follows the *logical path*: move the directory away and the scope becomes
empty; recreate the same path later and the new tree is delivered through the
same cursor.

| Method & path | Body / query | Meaning |
| --- | --- | --- |
| `POST /api/sync/snapshot` | `{"path": "proj", "page_size": 500}` | begin an initial (re)sync |
| `GET  /api/sync/page` | `?cursor=<opaque>&page_size=&max_commits=` | next snapshot or delta page |

Cursors are opaque, HMAC-signed tokens (no server-side session state). All
durable state is in `meta.db`, so any worker — or a restarted process — can
serve any page from a cursor another process issued.

### Initial (snapshot) sync

`POST /api/sync/snapshot` takes one committed point (`anchor_seq`),
materialises a **frozen copy** of the scope subtree into the snapshot tables
and returns the first page. Repeated `GET /api/sync/page` walks the frozen
copy with a keyset cursor (`path > last`, so no offset scan):

```json
{
  "kind": "snapshot",
  "scope": "proj",
  "anchor_seq": 42,
  "done": false,
  "cursor_kind": "snapshot",
  "cursor": "eyJ….<hmac>",
  "entries": [
    {"path": "proj", "type": "dir", "object_id": 7},
    {"path": "proj/a.txt", "type": "file", "object_id": 12,
     "version": 3, "size": 128, "sha256": "…"}
  ]
}
```

- Every page belongs to the **same committed point**; mutations while paging
  never change the frozen rows (the workspace stays fully writable).
- Entries carry path, type and a stable `object_id`. Files additionally carry
  `version`, `size` and the SHA-256 `sha256` summary. File contents are never
  transferred.
- Hard links share one `object_id`; deleting a file and creating a new one at
  the same path (even with identical bytes) yields a new `object_id` because
  object ids are `AUTOINCREMENT` and never reused.
- The final snapshot page (`"done": true`) returns a **delta cursor** parked
  at `anchor_seq`.
- A scope that does not exist is `404 not_found`; retry later once it appears.

### Incremental (delta) sync

Feeding the delta cursor to `GET /api/sync/page` returns commits in server
commit order. One commit is never split across pages; `max_commits` bounds how
many commits are inspected per page:

```json
{
  "kind": "delta",
  "scope": "proj",
  "checked_until": 47,
  "has_more": true,
  "cursor_kind": "delta",
  "cursor": "…",
  "commits": [
    {"seq": 46, "kind": "publish",
     "changes": [
       {"change": "changed", "entry": {"path": "proj/a.txt", "type": "file",
        "object_id": 12, "version": 4, "size": 130, "sha256": "…"}}]},
    {"seq": 47, "kind": "move",
     "changes": [
       {"change": "removed", "path": "proj/sub/b"},
       {"change": "added", "entry": {"path": "proj/b", "type": "file", …}}]}
  ]
}
```

- `removed` carries the path only; `added`/`changed` carry the complete new
  entry. Applying one commit's whole batch yields the index as of that commit.
- A directory move or swap across the scope boundary emits removed/added rows
  for **every descendant**, and a restore-point replacement emits one
  `restore` commit covering the whole replaced subtree. No reader ever sees
  half a swap or half a restore — journaling shares the mutation transaction.
- A write through a hard link outside the scope, or through an open handle,
  produces a `changed` row for **every surviving alias** of the object inside
  the scope. Alias lookup uses the indexed `entries(child_id)`, not a
  workspace scan, and historical delta pages read indexed journal rows rather
  than re-walking the tree per commit.
- Failed or uncommitted writes leave no journal trace (the journal is written
  inside the same transaction as the tree change). A retried restore with an
  already-committed `request_id` returns its receipt and produces no second
  commit. A commit whose HTTP response was lost (or whose worker died) is
  still delivered, because the durable commit is what the cursor reads.
- A page with no in-scope change still reports `checked_until`; the same
  cursor can be re-read any number of times while it remains inside the
  retention window and returns identical results.
- Paging arguments are validated on every call: `page_size` and `max_commits`
  must be positive (`400 invalid_request`); a malformed or unsigned cursor is
  `400 invalid_cursor`.

### Retention and re-initialisation

`SYNC_HISTORY_WINDOW` (default `100`) sets how many of the **most recent
path-view-changing commits** are kept globally. On every new commit, older
`sync_commits`/`sync_changes` rows and snapshots anchored outside the window
are reaped in the same transaction; startup recovery additionally sweeps rows
a crashed process could have orphaned.

Any cursor — snapshot or delta — that needs history older than the oldest
retained commit fails explicitly with:

```
410 cursor_expired
{"error": "cursor_expired",
 "detail": "sync history behind this cursor has been reaped; restart …"}
```

The client's only required reaction is to discard the cursor and run a fresh
`POST /api/sync/snapshot`. No silent gap is possible.

### How a client maintains its index

1. `POST /api/sync/snapshot` for the scope, then page with
   `GET /api/sync/page` until `done`; store every entry keyed by path and keep
   the returned delta cursor.
2. Poll (or long-poll behind a gateway) `GET /api/sync/page` with the delta
   cursor. For each commit, in order: remove `removed` paths, then upsert
   `added`/`changed` entries. Persist the new cursor only **after** the whole
   commit batch has been applied — a crash before that simply re-reads the
   same cursor, which is idempotent.
3. On `410 cursor_expired`, drop the local index for that scope and restart at
   step 1.
4. Compare `object_id` to detect hard links (same id) versus same-named
   recreated files (different id); use `version`/`sha256` to decide whether
   cached content needs refetching via the existing content endpoints.

`tests/test_sync_http.py` contains a runnable reference implementation of
this state machine (`ClientIndex`) including convergence assertions against a
fresh server snapshot.

## Tests

```bash
python -m pytest tests/ -q
```

Coverage includes: directory swap with independent byte contents, old-path
recreation vs. open handles, cross-hard-link competing writes, writing after
the last name is removed, replacement during an in-flight download, physical
blob reclamation, crash recovery (orphan uploads/blobs, half swaps), and
real multi-process tests that spawn separate OS processes against one shared
workspace, plus a live multi-worker uvicorn smoke script
(`tests/multiworker_smoke.py`).

Restore-point coverage (`tests/test_restore_points.py`): a save/restore with
internal and external hard links and empty directories, byte-identical
distinct files, request-id idempotency (including a process killed after
commit and one killed before commit), deletion semantics, a restore that
copies content while another directory is written, and real multi-process
restores racing moves, swaps, links and publishes (plus concurrent saves
and a download pinned across a restore).
