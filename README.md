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
| `meta.db` | `objects` (file/directory inode), `object_versions` (version → blob), `entries` (directory entries: parent/name/child), `handles`, `pins` |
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

### Error codes
`400 invalid_path`, `404 not_found`, `409 conflict`
(`version_conflict`, `ancestor_cycle`, `ancestor_relation`, `dir_hardlink`,
`dir_not_empty`, `not_file`, `not_directory`), `422 checksum_mismatch`.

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
