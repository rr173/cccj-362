"""HTTP subscription/synchronisation support for the workspace.

Two mechanisms sit on top of the ordinary metadata tables, all inside the
same SQLite database (and therefore the same cross-process locking) as the
tree itself:

* A **commit journal**. Every mutating tree transaction also inserts one
  ``sync_commits`` row plus the per-path ``sync_changes`` it produced, in the
  *same* ``BEGIN IMMEDIATE`` transaction. A rolled-back or never-committed
  write thus leaves no journal trace, and a committed write is observable by
  every worker and after every restart, even if the original HTTP response
  was lost.
* **Snapshot tables** for paged initial sync. The first call materialises the
  subscribed subtree at one committed sequence number; later pages read the
  frozen copy with a keyset cursor, so concurrent mutations never change what
  a paging client sees, and any worker (or a restarted process) can continue
  paging from the opaque cursor.

Cursors are stateless, HMAC-signed tokens. All durable state lives in
SQLite, so no synchronisation state is lost when a worker exits.

Retention is the last ``history_window`` commits that changed the global path
view (file versions included; pure no-op operations write nothing). Anything
older -- journal rows and snapshots anchored there -- is reaped inside the
commit transaction, and cursors pointing into reaped history fail explicitly
with :class:`~wsbackend.errors.CursorExpired` so the client re-initialises.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import sqlite3
import threading
from typing import Any

from .errors import CursorExpired, InvalidCursor, InvalidRequest, NotFound
from .paths import split as split_path

DIR = "dir"
FILE = "file"

DEFAULT_PAGE_SIZE = 500
MAX_PAGE_SIZE = 10_000
DEFAULT_DELTA_COMMITS = 100
MAX_DELTA_COMMITS = 1_000
DEFAULT_HISTORY_WINDOW = 100

# Journal change kinds.
ADDED = "added"
CHANGED = "changed"
REMOVED = "removed"


class Cursors:
    """Stateless signed cursor codecs.

    Payload layout (JSON, kind first)::

        {"t": "s", "snap": "<token>", "after": "<path>", "seq": <anchor>}
        {"t": "d", "scope": ["parts"], "seq": <last-delivered-seq>}

    The HMAC key is generated once and stored in ``sync_meta`` so every worker
    process shares it and it survives restarts.
    """

    KIND_SNAPSHOT = "s"
    KIND_DELTA = "d"

    def __init__(self, store: "StoreLike"):  # noqa: F821
        self._store = store

    def _key(self) -> bytes:
        row = self._store.q("SELECT v FROM sync_meta WHERE k='cursor_key'")
        if row is None:  # pragma: no cover - created by init_schema
            raise RuntimeError("sync schema not initialised")
        return bytes.fromhex(row["v"])

    def encode(self, payload: dict[str, Any]) -> str:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        mac = hmac.new(self._key(), body, hashlib.sha256).digest()
        return (base64.urlsafe_b64encode(body).rstrip(b"=").decode()
                + "."
                + base64.urlsafe_b64encode(mac).rstrip(b"=").decode())

    def decode(self, token: str, expected: str | None = None) -> dict[str, Any]:
        if not isinstance(token, str) or "." not in token or len(token) > 4096:
            raise InvalidCursor("malformed sync cursor")
        body_b64, mac_b64 = token.split(".", 1)
        try:
            body = base64.urlsafe_b64decode(body_b64 + "=" * (-len(body_b64) % 4))
            mac = base64.urlsafe_b64decode(mac_b64 + "=" * (-len(mac_b64) % 4))
            payload = json.loads(body)
        except (ValueError, json.JSONDecodeError):
            raise InvalidCursor("malformed sync cursor")
        expected_mac = hmac.new(self._key(), body, hashlib.sha256).digest()
        if not hmac.compare_digest(mac, expected_mac):
            raise InvalidCursor("cursor signature does not match")
        if not isinstance(payload, dict) or not isinstance(payload.get("t"), str):
            raise InvalidCursor("malformed sync cursor")
        if expected is not None and payload["t"] != expected:
            raise InvalidCursor(
                f"wrong cursor kind: expected {expected!r}, got {payload['t']!r}")
        return payload


class SyncService:
    """Journal recording, snapshot paging and delta delivery for one Store."""

    def __init__(self, store: "StoreLike", history_window: int):  # noqa: F821
        self._store = store
        self._history_window = history_window
        self._tls = threading.local()
        self.cursors = Cursors(store)

    # ------------------------------------------------------------- schema
    def init_schema(self, conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_commits (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                created_at TEXT NOT NULL
            )"""
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_changes (
                seq INTEGER NOT NULL,
                path TEXT NOT NULL,
                change TEXT NOT NULL CHECK (change IN ('added','changed','removed')),
                object_id INTEGER,
                entry_type TEXT,
                version INTEGER,
                size INTEGER,
                sha256 TEXT,
                PRIMARY KEY (seq, path)
            ) WITHOUT ROWID"""
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sync_changes_seq ON sync_changes(seq)")
        # Hard-link alias lookup for a version publish must hit the object
        # directly instead of scanning the whole entries table.
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_entries_child ON entries(child_id)")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_snapshots (
                token TEXT PRIMARY KEY,
                scope TEXT NOT NULL,
                anchor_seq INTEGER NOT NULL,
                finished INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            )"""
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_snapshot_rows (
                snapshot_token TEXT NOT NULL,
                path TEXT NOT NULL,
                entry_type TEXT NOT NULL,
                object_id INTEGER NOT NULL,
                version INTEGER,
                size INTEGER,
                sha256 TEXT,
                PRIMARY KEY (snapshot_token, path)
            ) WITHOUT ROWID"""
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS sync_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)")
        conn.execute(
            "INSERT OR IGNORE INTO sync_meta (k, v) VALUES ('cursor_key', ?)",
            (secrets.token_hex(32),),
        )

    # -------------------------------------------------- per-tx watch state
    def reset_watches(self) -> None:
        """Forget watches from a previous (committed or rolled back) tx."""
        self._tls.watches = []

    def watch(self, parts: list[str]) -> None:
        """Record the bindings currently visible under a logical scope.

        Must be called inside the mutation transaction *before* the change.
        At commit time the same scope is read again; the before/after diff is
        exactly the set of path-view changes this operation produced, so no
        full-workspace scan is ever needed.
        """
        watches = getattr(self._tls, "watches", None)
        if watches is None:
            watches = []
            self._tls.watches = watches
        watches.append((tuple(parts), self._bindings_under(parts)))

    def _take_watches(self) -> list[tuple[tuple[str, ...], dict[str, dict]]]:
        watches = getattr(self._tls, "watches", None) or []
        self._tls.watches = []
        return watches

    # ------------------------------------------------------ binding reads
    def _bindings_under(self, parts: list[str]) -> dict[str, dict]:
        """All entries at ``parts`` and below it, keyed by full logical path.

        Returns ``{}`` when the path does not exist in the current snapshot.
        The walk is scoped to one subtree (a single object for file scopes),
        never the whole workspace.
        """
        store = self._store
        root = store.resolve(list(parts), need=False)
        if root is None:
            return {}
        prefix = "/".join(parts)
        rows = store.qall(
            """
            WITH RECURSIVE walk(obj_id, rel) AS (
                SELECT id, '' FROM objects WHERE id=?
                UNION ALL
                SELECT e.child_id, rel || '/' || e.name
                FROM entries e JOIN walk w ON e.parent_id = w.obj_id
            )
            SELECT w.rel AS rel, o.id AS object_id, o.type AS entry_type,
                   v.version AS version, v.size AS size, v.sha256 AS sha256
            FROM walk w
            JOIN objects o ON o.id = w.obj_id
            LEFT JOIN object_versions v
              ON v.object_id = o.id
             AND v.version = (
                 SELECT MAX(version) FROM object_versions
                 WHERE object_id = o.id)
            """,
            (root["id"],),
        )
        out: dict[str, dict] = {}
        for r in rows:
            path = prefix if r["rel"] == "" else prefix + r["rel"]
            out[path] = self._binding_from_row(r)
        return out

    @staticmethod
    def _binding_from_row(r: sqlite3.Row) -> dict:
        binding = {
            "object_id": r["object_id"],
            "entry_type": r["entry_type"],
            "version": r["version"],
            "size": r["size"],
            "sha256": r["sha256"],
        }
        return binding

    @staticmethod
    def _same_binding(a: dict | None, b: dict | None) -> bool:
        if a is None or b is None:
            return False
        return (a["object_id"] == b["object_id"]
                and a["entry_type"] == b["entry_type"]
                and a["version"] == b["version"]
                and a["size"] == b["size"]
                and a["sha256"] == b["sha256"])

    def _alias_paths(self, obj_id: int) -> list[str]:
        """Logical paths of every entry (hard-link alias) naming a file.

        One indexed lookup on ``entries.child_id`` plus parent-chain walks;
        the number of aliases is tiny and unrelated trees are never touched.
        """
        store = self._store
        rows = store.qall(
            """
            WITH RECURSIVE chain(entry_id, parent_obj, rel) AS (
                SELECT id, parent_id, name FROM entries WHERE child_id=?
                UNION ALL
                SELECT pe.id, pe.parent_id, pe.name || '/' || c.rel
                FROM entries pe JOIN chain c ON pe.child_id = c.parent_obj
            )
            SELECT rel FROM chain WHERE parent_obj=?
            """,
            (obj_id, 1),  # ROOT_ID
        )
        return sorted(r["rel"] for r in rows)

    # ------------------------------------------------------- journal write
    def record_commit(self, kind: str) -> int | None:
        """Diff all scopes watched in this tx and journal the result.

        Called inside the mutation transaction, before it commits. Returns
        the new journal sequence, or ``None`` when the operation changed no
        path view (nothing is journaled in that case).
        """
        store = self._store
        watches = self._take_watches()
        if not watches:
            return None
        before: dict[str, dict] = {}
        scopes: list[list[str]] = []
        for parts, bindings in watches:
            scopes.append(list(parts))
            before.update(bindings)
        after: dict[str, dict] = {}
        for parts in scopes:
            after.update(self._bindings_under(parts))

        changes: list[tuple[str, str, dict | None]] = []
        for path in sorted(set(before) | set(after)):
            old = before.get(path)
            new = after.get(path)
            if old is None and new is not None:
                changes.append((path, ADDED, new))
            elif new is None and old is not None:
                changes.append((path, REMOVED, None))
            elif not self._same_binding(old, new):
                changes.append((path, CHANGED, new))
        if not changes:
            return None
        return self._insert_commit(kind, changes)

    def record_publish(self, obj_id: int, kind: str, *, version: int,
                       size: int, sha256: str) -> int | None:
        """Journal a new file version on every surviving alias of the object.

        Covers writes arriving through a hard link outside the subscription
        scope or through an open handle: every in-scope name of the same
        object gets a ``changed`` row. Objects with no surviving name produce
        no path-visible change and nothing is journaled.
        """
        paths = self._alias_paths(obj_id)
        if not paths:
            return None
        obj = self._store.q("SELECT type FROM objects WHERE id=?", (obj_id,))
        changes = [
            (path, CHANGED, {
                "object_id": obj_id,
                "entry_type": obj["type"] if obj is not None else FILE,
                "version": version,
                "size": size,
                "sha256": sha256,
            })
            for path in paths
        ]
        return self._insert_commit(kind, changes)

    def _insert_commit(
        self, kind: str, changes: list[tuple[str, str, dict | None]]
    ) -> int:
        store = self._store
        from .store import _now  # local import: store imports this module

        seq = store.q(
            "INSERT INTO sync_commits (kind, created_at) VALUES (?,?) RETURNING seq",
            (kind, _now()),
        )["seq"]
        for path, change, binding in changes:
            if binding is None:
                store.q(
                    "INSERT INTO sync_changes (seq,path,change) VALUES (?,?,?)",
                    (seq, path, change),
                )
            else:
                store.q(
                    """
                    INSERT INTO sync_changes
                      (seq,path,change,object_id,entry_type,version,size,sha256)
                    VALUES (?,?,?,?,?,?,?,?)
                    """,
                    (seq, path, change, binding["object_id"],
                     binding["entry_type"], binding["version"],
                     binding["size"], binding["sha256"]),
                )
        self._apply_retention(seq)
        return seq

    def _apply_retention(self, newest_seq: int) -> None:
        """Keep only the last N path-view-changing commits and reap the rest.

        Snapshots anchored before the oldest retained commit are removed in
        the same transaction, so every cursor that can still be resolved is
        guaranteed to have the history it needs.
        """
        store = self._store
        store.q(
            """
            DELETE FROM sync_commits
            WHERE seq <= (
                SELECT seq FROM sync_commits
                ORDER BY seq DESC LIMIT 1 OFFSET ?)
            """,
            (self._history_window,),
        )
        store.q(
            "DELETE FROM sync_changes WHERE seq NOT IN (SELECT seq FROM sync_commits)")
        store.q(
            """
            DELETE FROM sync_snapshot_rows
            WHERE snapshot_token IN (
                SELECT token FROM sync_snapshots
                WHERE anchor_seq < COALESCE((SELECT MIN(seq) FROM sync_commits), 0))
            """)
        store.q(
            """
            DELETE FROM sync_snapshots
            WHERE anchor_seq < COALESCE((SELECT MIN(seq) FROM sync_commits), 0)
               OR finished = 1
            """)

    def _oldest_retained_seq(self) -> int | None:
        row = self._store.q("SELECT MIN(seq) AS m FROM sync_commits")
        return None if row is None or row["m"] is None else row["m"]

    def sweep_on_startup(self) -> None:
        """Reap snapshots/journal rows orphaned by a process crash.

        Ordinary reaping happens inside each commit, but a process that dies
        after materialising a snapshot (or after the window rolled) can leave
        rows no cursor will ever resolve again. Startup recovery runs this
        once under its cross-process flock.
        """
        store = self._store
        with store.tx(immediate=True):
            self._reap_finished_snapshots(store.conn)
            oldest = self._oldest_retained_seq()
            if oldest is None:
                # No retained commits: a snapshot is only reachable while its
                # anchor 0 cursor can still be re-read, so keep anchor-0 rows
                # and drop everything a crash left at a higher anchor.
                store.q(
                    """
                    DELETE FROM sync_snapshot_rows
                    WHERE snapshot_token IN (
                        SELECT token FROM sync_snapshots WHERE anchor_seq > 0)
                    """)
                store.q("DELETE FROM sync_snapshots WHERE anchor_seq > 0")
                return
            # A snapshot is reachable only while its anchor is inside the
            # retained commit window (or 0, taken before any commit). Anything
            # anchored below the oldest commit or above the newest one (rows a
            # crashed process left behind) can never be resolved again.
            store.q(
                "DELETE FROM sync_changes WHERE seq NOT IN "
                "(SELECT seq FROM sync_commits)")
            store.q(
                """
                DELETE FROM sync_snapshot_rows
                WHERE snapshot_token IN (
                    SELECT token FROM sync_snapshots
                    WHERE anchor_seq < ? OR anchor_seq > (
                        SELECT MAX(seq) FROM sync_commits))
                """,
                (oldest,))
            store.q(
                """
                DELETE FROM sync_snapshots
                WHERE anchor_seq < ? OR anchor_seq > (
                    SELECT MAX(seq) FROM sync_commits)
                """,
                (oldest,))

    def _reap_finished_snapshots(self, conn: sqlite3.Connection) -> None:
        """Drop frozen copies whose final page has already been delivered.

        A snapshot is marked finished when its last page is handed out (the
        client then holds a delta cursor and the snapshot cursor can never be
        used again). The actual delete is deferred to a later write
        transaction so page reads stay read-only.
        """
        conn.execute(
            "DELETE FROM sync_snapshot_rows WHERE snapshot_token IN "
            "(SELECT token FROM sync_snapshots WHERE finished=1)")
        conn.execute("DELETE FROM sync_snapshots WHERE finished=1")

    def _assert_seq_available(self, seq: int) -> None:
        if seq <= 0:
            return
        oldest = self._oldest_retained_seq()
        if oldest is None or seq < oldest:
            # The cursor wants changes after ``seq``; commit ``oldest`` is the
            # earliest one still available, so history the client needs is gone.
            raise CursorExpired(
                "sync history behind this cursor has been reaped; "
                "restart the subscription with a new initial sync")

    # ------------------------------------------------------- initial sync
    def start_snapshot(self, scope_path: str, page_size: int | None) -> dict:
        parts = split_path(scope_path)
        limit = self._page_limit(page_size)
        store = self._store
        with store.tx(immediate=True):
            root = store.resolve(parts, need=False)
            if root is None:
                raise NotFound(f"path not found: {'/'.join(parts) or '/'}")
            anchor_row = store.q("SELECT MAX(seq) AS m FROM sync_commits")
            anchor_seq = anchor_row["m"] if anchor_row is not None else None
            anchor_seq = anchor_seq or 0
            token = secrets.token_urlsafe(18)
            from .store import _now

            # Reclaim frozen copies fully delivered to earlier subscriptions
            # before materialising this one.
            self._reap_finished_snapshots(store.conn)
            store.q(
                "INSERT INTO sync_snapshots (token,scope,anchor_seq,created_at) "
                "VALUES (?,?,?,?)",
                (token, "/".join(parts), anchor_seq, _now()),
            )
            # Materialise the frozen subtree in one recursive walk. The copy
            # is detached from the live tree: later commits never edit it.
            prefix = "/".join(parts)
            store.q(
                """
                INSERT INTO sync_snapshot_rows
                  (snapshot_token, path, entry_type, object_id, version, size, sha256)
                WITH RECURSIVE walk(obj_id, rel) AS (
                    SELECT id, '' FROM objects WHERE id=?
                    UNION ALL
                    SELECT e.child_id, rel || '/' || e.name
                    FROM entries e JOIN walk w2 ON e.parent_id = w2.obj_id
                )
                SELECT ?,
                       CASE WHEN w.rel = '' THEN ?
                            WHEN ? = '' THEN SUBSTR(w.rel, 2)
                            ELSE ? || w.rel END,
                       o.type, o.id, v.version, v.size, v.sha256
                FROM walk w
                JOIN objects o ON o.id = w.obj_id
                LEFT JOIN object_versions v
                  ON v.object_id = o.id
                 AND v.version = (
                     SELECT MAX(version) FROM object_versions
                     WHERE object_id = o.id)
                """,
                (root["id"], token, prefix, prefix, prefix),
            )        # The frozen copy is now committed; the first page is served from a
        # separate read transaction exactly like every later page, so any
        # worker process can continue paging from the returned cursor.
        # ``after=None`` (SQL NULL) means "from the first row"; an empty
        # string would be wrong because the workspace root itself has the
        # empty path and keyset comparison uses ``path > after``.
        payload = {"t": Cursors.KIND_SNAPSHOT, "snap": token,
                   "after": None, "seq": anchor_seq}
        return self._snapshot_page(payload, limit, first=True)

    def read_page(self, token: str, page_size: int | None,
                  max_commits: int | None) -> dict:
        # Validate every *supplied* parameter up front, regardless of cursor
        # kind, so an out-of-range value is never silently ignored. A missing
        # parameter (None) falls back to the kind-specific default.
        if page_size is not None:
            self._check_limit(page_size, MAX_PAGE_SIZE, "page_size")
        if max_commits is not None:
            self._check_limit(max_commits, MAX_DELTA_COMMITS, "max_commits")
        payload = self.cursors.decode(token)
        if payload["t"] == Cursors.KIND_SNAPSHOT:
            return self._snapshot_page(payload, self._page_limit(page_size))
        if payload["t"] == Cursors.KIND_DELTA:
            return self._delta_page(payload, self._commit_limit(max_commits))
        raise InvalidCursor(f"unknown cursor kind: {payload['t']!r}")

    def _snapshot_page(self, payload: dict, limit: int,
                       first: bool = False) -> dict:
        token = payload["snap"]
        after = payload.get("after")
        anchor_seq = payload["seq"]
        store = self._store
        with store.tx(immediate=False):
            snap = store.q(
                "SELECT * FROM sync_snapshots WHERE token=?", (token,))
            if snap is None:
                raise CursorExpired(
                    "snapshot expired or already reaped; restart the "
                    "subscription with a new initial sync")
            self._assert_seq_available(anchor_seq)
            rows = store.qall(
                """
                SELECT path, entry_type, object_id, version, size, sha256
                FROM sync_snapshot_rows
                WHERE snapshot_token=?
                  AND (? IS NULL OR path > ?)
                ORDER BY path LIMIT ?
                """,
                (token, after, after, limit + 1),
            )
            has_more = len(rows) > limit
            page = rows[:limit]
            entries = [self._entry_dict(r) for r in page]
            if has_more:
                next_payload = {"t": Cursors.KIND_SNAPSHOT, "snap": token,
                                "after": page[-1]["path"], "seq": anchor_seq}
                done = False
            else:
                # Snapshot complete: hand over a delta cursor parked at the
                # snapshot's anchor commit and mark the frozen copy for
                # deletion by the next write transaction.
                next_payload = {"t": Cursors.KIND_DELTA,
                                "scope": split_path(snap["scope"]),
                                "seq": anchor_seq}
                done = True
                store.q("UPDATE sync_snapshots SET finished=1 WHERE token=?",
                        (token,))
            return {
                "kind": "snapshot",
                "scope": snap["scope"],
                "anchor_seq": anchor_seq,
                "done": done,
                "entries": entries,
                "cursor_kind": "delta" if done else "snapshot",
                "cursor": self.cursors.encode(next_payload),
                "first": first,
            }

    # -------------------------------------------------------------- deltas
    def _delta_page(self, payload: dict, max_commits: int) -> dict:
        scope = payload.get("scope")
        if not isinstance(scope, list) or not all(isinstance(p, str) for p in scope):
            raise InvalidCursor("delta cursor has no valid scope")
        last_seq = payload.get("seq")
        if not isinstance(last_seq, int) or last_seq < 0:
            raise InvalidCursor("delta cursor has no valid sequence")
        scope_tuple = tuple(scope)
        store = self._store
        with store.tx(immediate=False):
            self._assert_seq_available(last_seq)
            commit_rows = store.qall(
                "SELECT seq, kind FROM sync_commits WHERE seq > ? "
                "ORDER BY seq LIMIT ?",
                (last_seq, max_commits),
            )
            if commit_rows:
                seqs = [r["seq"] for r in commit_rows]
                placeholders = ",".join("?" * len(seqs))
                change_rows = store.qall(
                    f"SELECT * FROM sync_changes WHERE seq IN ({placeholders}) "
                    "ORDER BY seq, path",
                    tuple(seqs),
                )
                checked_until = seqs[-1]
            else:
                change_rows = []
                checked_until = last_seq
            by_commit: dict[int, list[dict]] = {r["seq"]: [] for r in commit_rows}
            for r in change_rows:
                if not self._in_scope(r["path"], scope_tuple):
                    continue
                by_commit[r["seq"]].append(self._change_dict(r))
            commits = [
                {"seq": r["seq"], "kind": r["kind"],
                 "changes": by_commit[r["seq"]]}
                for r in commit_rows
            ]
            more_row = store.q(
                "SELECT 1 FROM sync_commits WHERE seq > ? LIMIT 1",
                (checked_until,))
            next_payload = {"t": Cursors.KIND_DELTA, "scope": scope,
                            "seq": checked_until}
            return {
                "kind": "delta",
                "scope": "/".join(scope),
                "checked_until": checked_until,
                "has_more": more_row is not None,
                # A commit is never split: every selected commit is delivered
                # whole; an empty page still advances checked_until.
                "commits": commits,
                "cursor_kind": "delta",
                "cursor": self.cursors.encode(next_payload),
            }

    @staticmethod
    def _in_scope(path: str, scope: tuple[str, ...]) -> bool:
        parts = path.split("/") if path else []
        if len(parts) < len(scope):
            return False
        if tuple(parts[:len(scope)]) != scope:
            return False
        return True

    # ------------------------------------------------------------- helpers
    @staticmethod
    def _entry_dict(r: sqlite3.Row) -> dict:
        entry: dict[str, Any] = {
            "path": r["path"],
            "type": r["entry_type"],
            "object_id": r["object_id"],
        }
        if r["entry_type"] == FILE:
            entry.update(version=r["version"], size=r["size"],
                         sha256=r["sha256"])
        return entry

    def _change_dict(self, r: sqlite3.Row) -> dict:
        if r["change"] == REMOVED:
            return {"change": REMOVED, "path": r["path"]}
        entry = {
            "path": r["path"],
            "type": r["entry_type"],
            "object_id": r["object_id"],
        }
        if r["entry_type"] == FILE:
            entry.update(version=r["version"], size=r["size"],
                         sha256=r["sha256"])
        return {"change": r["change"], "entry": entry}

    @staticmethod
    def _check_limit(value: int, maximum: int, name: str) -> None:
        if not isinstance(value, int) or isinstance(value, bool) \
                or value < 1 or value > maximum:
            raise InvalidRequest(f"{name} must be an integer in 1..{maximum}")

    @staticmethod
    def _page_limit(value: int | None) -> int:
        if value is None:
            return DEFAULT_PAGE_SIZE
        SyncService._check_limit(value, MAX_PAGE_SIZE, "page_size")
        return value

    @staticmethod
    def _commit_limit(value: int | None) -> int:
        if value is None:
            return DEFAULT_DELTA_COMMITS
        SyncService._check_limit(value, MAX_DELTA_COMMITS, "max_commits")
        return value
