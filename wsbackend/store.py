"""Workspace metadata + content store.

Two storage layers:

* SQLite database (``meta.db``) holds the directory tree, object/version
  metadata, persistent handles and download pins. Every structural mutation
  runs in one *immediate* SQLite transaction so concurrent web processes
  serialise through it.
* Real files under ``blobs/`` hold immutable file content. A new version is
  streamed into ``tmp/`` and atomically renamed into place inside the same
  transaction that publishes the version; an unconfirmed publish therefore
  leaves, at worst, an orphan blob that startup recovery deletes.

Clients only ever see logical workspace paths; blob paths never cross the
API boundary.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import shutil
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Iterator

from .errors import ChecksumMismatch, Conflict, InvalidPath, InvalidRequest, NotFound
from .drafts import DraftService
from .paths import MAX_NAME_LEN
from .paths import split as split_path
from .sync import DEFAULT_HISTORY_WINDOW, SyncService

DIR = "dir"
FILE = "file"

ROOT_ID = 1
SCHEMA_VERSION = 1
BUSY_RETRY_S = 30.0
BUSY_SLEEP_S = 0.02
# A tmp upload older than this (by mtime) is treated as a leftover from a
# process that died mid-upload. It must comfortably exceed any legitimate
# upload duration so a live upload in another process is never reaped.
STALE_TMP_AGE_S = 60 * 60
# Restore-point content lives outside the version-blob shards, so it is
# never touched by the generic orphan-blob sweeper; it has its own cleanup.
SNAP_SUBDIR = "snap"
COPY_CHUNK = 8 * 1024 * 1024


def _now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())


class Store:
    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        self.db_path = os.path.join(self.root, "meta.db")
        self.blobs_dir = os.path.join(self.root, "blobs")
        self.tmp_dir = os.path.join(self.root, "tmp")
        os.makedirs(self.blobs_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)
        self.snap_dir = os.path.join(self.root, SNAP_SUBDIR)
        os.makedirs(self.snap_dir, exist_ok=True)
        self._tls = threading.local()
        # Sync history retention: number of path-view-changing commits kept
        # for paged initial sync and delta subscriptions.
        try:
            history_window = int(os.environ.get("SYNC_HISTORY_WINDOW",
                                                str(DEFAULT_HISTORY_WINDOW)))
            if history_window < 1:
                raise ValueError
        except ValueError:
            history_window = DEFAULT_HISTORY_WINDOW
        self.sync = SyncService(self, history_window)
        # Shared drafts: a server-side text working copy of one file version.
        # Limits are stored per draft at open time, so every worker reads a
        # draft under the limits it was created with.
        self.drafts = DraftService.from_env(self)
        self._init_schema()
        self.startup_recover()

    # ------------------------------------------------------------------ conn
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=BUSY_RETRY_S,
            isolation_level=None,  # explicit BEGIN/COMMIT
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA journal_mode=WAL")
        # NORMAL under WAL is safe across process crashes (fsync at every
        # checkpoint) while avoiding an fsync per commit.
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA recursive_triggers=ON")
        return conn

    @property
    def conn(self) -> sqlite3.Connection:
        conn = getattr(self._tls, "conn", None)
        if conn is None:
            conn = self._connect()
            self._tls.conn = conn
        return conn

    @property
    def conn(self) -> sqlite3.Connection:
        conn = getattr(self._tls, "conn", None)
        if conn is None:
            conn = self._connect()
            self._tls.conn = conn
        return conn

    @contextmanager
    def _begin(self, conn: sqlite3.Connection, stmt: str) -> Iterator[sqlite3.Connection]:
        """BEGIN with busy-retry, common rollback/commit handling."""
        deadline = time.monotonic() + BUSY_RETRY_S
        while True:
            try:
                conn.execute(stmt)
                break
            except sqlite3.OperationalError as exc:
                if "locked" in str(exc).lower() and time.monotonic() < deadline:
                    time.sleep(BUSY_SLEEP_S)
                    continue
                raise
        # Transactions on different SQLite connections (the tree database and
        # the separate restore-point snapshot database) may nest on one
        # thread. Track depth per connection so only the tree connection's
        # top-level transaction drives sync-journal bookkeeping.
        stack = getattr(self._tls, "tx_stack", None)
        if stack is None:
            stack = []
            self._tls.tx_stack = stack
        top = stack[-1] if stack else None
        is_new_top_level = top is None or top is not conn
        stack.append(conn)
        if is_new_top_level and conn is self.conn:
            # Fresh top-level tree transaction: watches left by a previous
            # one (committed or rolled back) belong to dead state.
            self.sync.reset_watches()
            self._tls.pending_publish = None
        try:
            yield conn
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.OperationalError:
                pass
            stack.pop()
            if is_new_top_level and conn is self.conn:
                # A rolled-back write must leave no sync trace; the watches
                # it collected are discarded, so nothing is journaled later.
                self.sync.reset_watches()
                self._tls.pending_publish = None
                self._tls.sync_kind = None
            raise
        else:
            tree_top_level = is_new_top_level and conn is self.conn
            if tree_top_level:
                publish = getattr(self._tls, "pending_publish", None)
                if publish is not None:
                    # A content publish records version changes by object
                    # alias rather than by a watched subtree; both journaling
                    # paths use the same commit/retention tables.
                    self.sync.record_publish(
                        publish["obj_id"], publish["kind"],
                        version=publish["version"], size=publish["size"],
                        sha256=publish["sha256"])
                else:
                    self.sync.record_commit(
                        getattr(self._tls, "sync_kind", "mutation"))
                self.sync.reset_watches()
                self._tls.sync_kind = None
            conn.execute("COMMIT")
            stack.pop()

    @contextmanager
    def tx(self, immediate: bool = True) -> Iterator[sqlite3.Connection]:
        """One transaction with busy-retry.

        ``immediate=True`` takes the write lock up-front so concurrent
        writers serialise rather than hit deferred-lock deadlocks. Pure
        reads pass ``immediate=False``: under WAL a deferred read transaction
        takes no write lock, so any number of readers run concurrently and
        never block on (or block) a writer.
        """
        stmt = "BEGIN IMMEDIATE" if immediate else "BEGIN"
        with self._begin(self.conn, stmt) as conn:
            yield conn

    def q(self, sql: str, params: tuple = ()) -> sqlite3.Row | None:
        return self.conn.execute(sql, params).fetchone()

    def qall(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        return self.conn.execute(sql, params).fetchall()

    # ------------------------------------------------- restore-point storage
    #
    # Snapshot trees and content live in two SQLite databases with their own
    # locks, separate from the tree database. This is what lets a large
    # restore copy its content without blocking tree mutations in other
    # directories: the (short) tree splice takes the tree lock, while
    # preparing bytes only contends with other restore-point bookkeeping.
    #
    #   snapshot.db        committed snapshot rows (readers may run alongside
    #                      the writer at any time, never blocking)
    #   snapshot-work.db   staging rows for a save in progress; a save builds
    #                      its tree here first, then copies it into
    #                      snapshot.db in one transaction, so a crash
    #                      mid-save leaves only unreferenced rows that the
    #                      next startup can sweep without racing a live save.
    def _open_snapshot_db(self, name: str) -> sqlite3.Connection:
        path = os.path.join(self.root, name)
        conn = sqlite3.connect(
            path, timeout=BUSY_RETRY_S, isolation_level=None,
            check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=30000")
        # WAL lets readers see the latest committed rows without blocking
        # the writer that is staging a save.
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        for ddl in (
            # AUTOINCREMENT so a deleted snapshot id is never handed out
            # again: a point deletion unlinks content *after* its commit, and
            # a reused id would let that late unlink delete the content a
            # concurrent save just placed under the same name. The same
            # reasoning applies to object_versions in the tree database.
            """
            CREATE TABLE IF NOT EXISTS snapshot_objects (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                type TEXT NOT NULL CHECK (type IN ('dir','file')),
                blob_path TEXT,
                size INTEGER,
                sha256 TEXT
            )""",
            """
            CREATE TABLE IF NOT EXISTS snapshot_entries (
                id INTEGER PRIMARY KEY,
                parent_id INTEGER NOT NULL
                    REFERENCES snapshot_objects(id) ON DELETE CASCADE,
                name TEXT NOT NULL,
                child_id INTEGER NOT NULL
                    REFERENCES snapshot_objects(id) ON DELETE RESTRICT,
                UNIQUE (parent_id, name)
            )""",
            # A save commits its snapshot rows, inserts the point's reference
            # row in the tree database, then clears this marker -- all while
            # holding this database's write lock. The startup sweeper takes
            # the same lock and still skips a marked tree, so a save that is
            # about to publish is never mistaken for an orphan (nor is its
            # snapshot lost if the process dies between the two commits).
            # A marker left by such a crash is harmless: once the point row
            # exists it doesn't need the marker, and if the point row never
            # arrived the next restart (after the marker is cleared) sweeps
            # the tree.
            """
            CREATE TABLE IF NOT EXISTS pending_snapshots (
                token TEXT PRIMARY KEY,
                root_sid INTEGER NOT NULL,
                created_at TEXT NOT NULL
            )""",
        ):
            conn.execute(ddl)
        return conn

    @property
    def snapshot_conn(self) -> sqlite3.Connection:
        """Committed snapshot rows: read transactions are deferred."""
        conn = getattr(self._tls, "snap_conn", None)
        if conn is None:
            conn = self._open_snapshot_db("snapshot.db")
            self._tls.snap_conn = conn
        return conn

    @property
    def snapshot_work_conn(self) -> sqlite3.Connection:
        """Save-in-progress staging rows: serialised with an exclusive lock."""
        conn = getattr(self._tls, "snap_work_conn", None)
        if conn is None:
            conn = self._open_snapshot_db("snapshot-work.db")
            self._tls.snap_work_conn = conn
        return conn

    @contextmanager
    def _db_tx(self, conn: sqlite3.Connection, statement: str) -> Iterator[sqlite3.Connection]:
        with self._begin(conn, statement) as inner:
            yield inner

    def snap_tx(self) -> Iterator[sqlite3.Connection]:
        """Exclusive transaction on the committed snapshot database."""
        return self._db_tx(self.snapshot_conn, "BEGIN EXCLUSIVE")

    def snap_read_tx(self) -> Iterator[sqlite3.Connection]:
        return self._db_tx(self.snapshot_conn, "BEGIN")

    def snap_work_tx(self) -> Iterator[sqlite3.Connection]:
        return self._db_tx(self.snapshot_work_conn, "BEGIN EXCLUSIVE")

    def _snap_blob_rel(self, blob_id: int) -> str:
        # Fixed-width shard names, so the sweep can tell a shard directory
        # (two hex digits) from ``staging`` and other bookkeeping entries.
        return os.path.join(f"{blob_id % 256:02x}", str(blob_id))

    def snap_blob_abspath(self, rel: str) -> str:
        return os.path.join(self.snap_dir, rel)

    @staticmethod
    def _required_name(name: str | None) -> None:
        if not isinstance(name, str):
            raise InvalidRequest("name must be a string")
        bad = (not name or name in (".", "..") or "/" in name or "\x00" in name
               or len(name) > MAX_NAME_LEN)
        if bad:
            raise InvalidRequest(f"invalid file/directory name: {name!r}")

    # ---------------------------------------------------------------- schema
    def _init_schema(self) -> None:
        with self.tx() as c:
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_meta (
                    k TEXT PRIMARY KEY,
                    v TEXT NOT NULL
                )"""
            )
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS objects (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    type TEXT NOT NULL CHECK (type IN ('dir','file')),
                    created_at TEXT NOT NULL
                )"""
            )
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS object_versions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    object_id INTEGER NOT NULL
                        REFERENCES objects(id) ON DELETE CASCADE,
                    version INTEGER NOT NULL,
                    blob_path TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    sha256 TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE (object_id, version)
                )"""
            )
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS entries (
                    id INTEGER PRIMARY KEY,
                    parent_id INTEGER NOT NULL
                        REFERENCES objects(id) ON DELETE CASCADE,
                    name TEXT NOT NULL,
                    child_id INTEGER NOT NULL
                        REFERENCES objects(id) ON DELETE RESTRICT,
                    UNIQUE (parent_id, name)
                )"""
            )
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS handles (
                    id TEXT PRIMARY KEY,
                    object_id INTEGER NOT NULL
                        REFERENCES objects(id) ON DELETE RESTRICT,
                    created_at TEXT NOT NULL
                )"""
            )
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS pins (
                    id INTEGER PRIMARY KEY,
                    object_id INTEGER NOT NULL
                        REFERENCES objects(id) ON DELETE CASCADE,
                    version_id INTEGER NOT NULL
                        REFERENCES object_versions(id) ON DELETE CASCADE,
                    created_at TEXT NOT NULL
                )"""
            )
            # ---- restore points -------------------------------------------------
            # A restore point is a self-contained copy of one committed
            # directory moment: its content blobs live under snap/, never
            # under the version blob shards, and a restore builds *new*
            # objects whose versions point at those blobs. Deleting a point
            # later cannot disturb the workspace objects it was restored into.
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS restore_points (
                    id TEXT PRIMARY KEY,
                    source_path TEXT NOT NULL,
                    root_snapshot_id INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                )"""
            )
            # Snapshot trees live in their own database (snapshot.db) so that
            # copying large content never holds the tree write lock; only the
            # tiny reference row is kept here. See ``snapshot_conn``.
            # Idempotency journal for restore requests. ``receipt`` is the
            # committed success response; ``null`` means the request was
            # accepted but its commit never completed (crash) and it may be
            # retried with the same id and parameters.
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS restore_requests (
                    request_id TEXT PRIMARY KEY,
                    point_id TEXT NOT NULL,
                    target_path TEXT NOT NULL,
                    state TEXT NOT NULL,
                    receipt TEXT,
                    created_at TEXT NOT NULL
                )"""
            )
            row = c.execute("SELECT v FROM schema_meta WHERE k='version'").fetchone()
            if row is None:
                c.execute(
                    "INSERT INTO objects (id, type, created_at) VALUES (?, ?, ?)",
                    (ROOT_ID, DIR, _now()),
                )
                c.execute(
                    "INSERT INTO schema_meta (k, v) VALUES ('version', ?)",
                    (str(SCHEMA_VERSION),),
                )
            # Directory single-parent (no directory hard links) is enforced
            # in _assert_dir_has_no_other_parent at every structural write;
            # a trigger would fire on the transient intermediate rows of an
            # atomic swap even though the committed state is perfectly valid.
            c.execute("DROP TRIGGER IF EXISTS trg_entries_dir_one_parent_insert")
            c.execute("DROP TRIGGER IF EXISTS trg_entries_dir_one_parent_update")
            # Synchronisation journal + snapshot tables (same database, same
            # cross-process transactions as the tree itself).
            self.sync.init_schema(c)
            # Shared draft text/revision/receipt tables.
            self.drafts.init_schema(c)

    # ------------------------------------------------------------- blob paths
    def _blob_relpath(self, blob_id: int) -> str:
        # 3-level fan-out keeps any single directory small.
        b = blob_id
        return os.path.join(f"{b % 256:02x}", f"{(b // 256) % 256:02x}", str(blob_id))

    def blob_abspath(self, blob_path: str) -> str:
        return os.path.join(self.blobs_dir, blob_path)

    def new_tmp_path(self) -> str:
        return os.path.join(self.tmp_dir, f"upload-{secrets.token_hex(16)}-{os.getpid()}")

    def _fsync_dir(self, path: str) -> None:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    # ------------------------------------------------------------- recovery
    def startup_recover(self) -> None:
        """Clean leftovers of processes that died mid-operation.

        Held while an flock on ``recover.lock`` exists, so several worker
        processes starting together run recovery exactly once.
        """
        lock_path = os.path.join(self.root, "recover.lock")
        with open(lock_path, "w") as lockf:
            import fcntl

            fcntl.flock(lockf.fileno(), fcntl.LOCK_EX)
            # 1. Stale download pins: readers are gone after restart. Clearing
            #    them can make previously pinned versions/objects unreachable,
            #    so run the normal GC + reclamation in the same transaction
            #    and unlink the backing files afterwards.
            reclaimed_blobs: list[int] = []
            with self.tx() as c:
                c.execute("DELETE FROM pins")
                reclaimed_blobs.extend(self._gc_old_versions())
                reclaimed_blobs.extend(self._reclaim_unreachable())
            self._remove_blob_files(reclaimed_blobs)
            # 1b. Sync history: drop journal rows and frozen snapshots that
            #     fell outside the retention window without a later commit to
            #     trigger the normal in-transaction reaping.
            self.sync.sweep_on_startup()
            # 1c. Restore points: drop uncommitted request receipts, snapshot
            #     rows no point can reach, orphaned content files and stale
            #     staging directories from a crash.
            self._recover_restore_points()
            # 1d. Drafts: reclaim revision history that fell outside each
            #     draft's base-revision window (and text of closed drafts).
            self.drafts.sweep_on_startup()
            # 2. Stale unfinished uploads. The tmp directory is shared by all
            #    live worker processes, so we must NOT unlink everything: a
            #    younger file may be an upload in flight in another process.
            #    Only files older than the staleness threshold (left behind by
            #    a process that died) are removed.
            cutoff = time.time() - STALE_TMP_AGE_S
            for name in os.listdir(self.tmp_dir):
                path = os.path.join(self.tmp_dir, name)
                try:
                    if os.path.getmtime(path) < cutoff:
                        os.unlink(path)
                except FileNotFoundError:
                    pass
            # 3. Orphan blobs: versions without a row, or objects/versions
            #    whose delete was committed but whose file unlink was not.
            #    Only files older than the staleness threshold are removed:
            #    a publish (or a restore) renames its blob into place *before*
            #    the transaction that makes its row visible commits, so a
            #    young unreferenced file may be content of an in-flight
            #    operation in another live process. Genuine crash orphans
            #    stay unreferenced and are collected on a later restart.
            referenced: set[str] = set()
            for row in self.qall("SELECT blob_path FROM object_versions"):
                referenced.add(row["blob_path"])
            for sub in sorted(os.listdir(self.blobs_dir)):
                d1 = os.path.join(self.blobs_dir, sub)
                if not os.path.isdir(d1) or len(sub) != 2:
                    continue
                for sub2 in sorted(os.listdir(d1)):
                    d2 = os.path.join(d1, sub2)
                    if not os.path.isdir(d2):
                        continue
                    for name in sorted(os.listdir(d2)):
                        rel = os.path.join(sub, sub2, name)
                        if rel in referenced:
                            continue
                        path = os.path.join(d2, name)
                        try:
                            if os.path.getmtime(path) >= cutoff:
                                continue  # possibly an in-flight publish
                            os.unlink(path)
                        except FileNotFoundError:
                            pass
            # 4. Empty shard dirs.
            for sub in sorted(os.listdir(self.blobs_dir)):
                d1 = os.path.join(self.blobs_dir, sub)
                if not os.path.isdir(d1):
                    continue
                for sub2 in sorted(os.listdir(d1)):
                    d2 = os.path.join(d1, sub2)
                    if os.path.isdir(d2) and not os.listdir(d2):
                        os.rmdir(d2)
                if not os.listdir(d1):
                    os.rmdir(d1)

    # ------------------------------------------------------------ resolution
    def resolve(self, parts: list[str], need: bool = True) -> sqlite3.Row | None:
        """Resolve a logical path against the current transaction snapshot.

        Must be called inside :meth:`tx` so that resolution and the mutation
        it feeds see one single directory state.
        """
        cur_id = ROOT_ID
        for name in parts:
            row = self.q(
                "SELECT o.* FROM entries e JOIN objects o ON o.id = e.child_id "
                "WHERE e.parent_id=? AND e.name=?",
                (cur_id, name),
            )
            if row is None:
                if need:
                    raise NotFound(f"path not found: {'/'.join(parts)}")
                return None
            cur_id = row["id"]
        row = self.q("SELECT * FROM objects WHERE id=?", (cur_id,))
        if row is None and need:
            raise NotFound(f"path not found: {'/'.join(parts)}")
        return row

    def _entry(self, parent_id: int, name: str) -> sqlite3.Row | None:
        return self.q(
            "SELECT e.*, o.type AS child_type FROM entries e "
            "JOIN objects o ON o.id=e.child_id WHERE e.parent_id=? AND e.name=?",
            (parent_id, name),
        )

    def _assert_dir_single_parent(self, child_id: int) -> None:
        """Defence-in-depth: a directory must have exactly one name."""
        row = self.q("SELECT type FROM objects WHERE id=?", (child_id,))
        if row is None or row["type"] != DIR:
            return  # files legitimately have several hard-link names
        n = self.q(
            "SELECT COUNT(*) AS n FROM entries WHERE child_id=?", (child_id,)
        )["n"]
        if n > 1:
            raise Conflict("directory cannot have multiple parents",
                           code="dir_hardlink")

    def _assert_tree_invariant(self) -> None:
        row = self.q(
            "SELECT child_id FROM entries e JOIN objects o ON o.id=e.child_id "
            "WHERE o.type='dir' GROUP BY child_id HAVING COUNT(*) > 1 LIMIT 1"
        )
        if row is not None:
            raise Conflict("directory cannot have multiple parents",
                           code="dir_hardlink")

    def _is_ancestor(self, maybe_ancestor_id: int, node_id: int) -> bool:
        """True when maybe_ancestor_id is node_id itself or one of its ancestors.

        The walk follows object parent chains; callers must only use it for
        directory ancestry checks, where every node has exactly one entry.
        """
        row = self.q(
            """
            WITH RECURSIVE chain(id) AS (
                SELECT ?
                UNION ALL
                SELECT e.parent_id FROM entries e JOIN chain ON e.child_id = chain.id
            )
            SELECT 1 FROM chain WHERE id=? LIMIT 1
            """,
            (node_id, maybe_ancestor_id),
        )
        return row is not None

    def _entry_is_under_dir(self, ancestor_entry_id: int,
                            maybe_descendant_entry_id: int) -> bool:
        """True when ancestor_entry_id is on the parent chain of the other.

        Walks upward from maybe_descendant_entry_id: each step joins the
        current entry's parent *object* to the entry that names it. Following
        one concrete name's chain means two hard links of one object never
        appear related (unlike an object-id walk). Identity counts too, but
        the equal-path check upstream has excluded swapping an entry with
        itself.
        """
        row = self.q(
            """
            WITH RECURSIVE chain(entry_id) AS (
                SELECT id FROM entries WHERE id = ?
                UNION ALL
                SELECT parent_entry.id FROM entries AS cur
                JOIN chain ON cur.id = chain.entry_id
                JOIN entries AS parent_entry
                  ON parent_entry.child_id = cur.parent_id
                 AND parent_entry.id != cur.id
            )
            SELECT 1 FROM chain WHERE entry_id = ? LIMIT 1
            """,
            (maybe_descendant_entry_id, ancestor_entry_id),
        )
        return row is not None

    # ------------------------------------------------------------- reads
    def list_dir(self, path: str) -> dict:
        parts = split_path(path)
        with self.tx(immediate=False) as c:
            obj = self.resolve(parts)
            if obj["type"] != DIR:
                raise Conflict(f"not a directory: {path}", code="not_directory")
            rows = c.execute(
                "SELECT e.name, o.id AS object_id, o.type FROM entries e "
                "JOIN objects o ON o.id=e.child_id "
                "WHERE e.parent_id=? ORDER BY e.name",
                (obj["id"],),
            ).fetchall()
            members = [
                {"name": r["name"], "type": r["type"], "object_id": r["object_id"]}
                for r in rows
            ]
        return {"path": path, "members": members}

    def stat(self, path: str) -> dict:
        parts = split_path(path)
        with self.tx(immediate=False):
            obj = self.resolve(parts)
            out = self._stat_obj(obj)
        return out

    def _stat_obj(self, obj: sqlite3.Row) -> dict:
        out = {"object_id": obj["id"], "type": obj["type"]}
        if obj["type"] == FILE:
            ver = self.q(
                "SELECT version, size, sha256 FROM object_versions "
                "WHERE object_id=? ORDER BY version DESC LIMIT 1",
                (obj["id"],),
            )
            out.update(version=ver["version"], size=ver["size"], sha256=ver["sha256"])
        return out

    def pin_path(self, path: str) -> tuple[int, int, int, str, str]:
        """Resolve and pin the current version for a streaming download.

        Returns ``(pin_id, version, size, sha256, blob_path)``. The pin keeps
        the blob alive for the whole download even if a newer version is
        published, so the reader always finishes the bytes it started with.
        """
        parts = split_path(path)
        with self.tx():
            obj = self.resolve(parts)
            if obj["type"] != FILE:
                raise Conflict(f"not a file: {path}", code="not_file")
            ver = self.q(
                "SELECT id, version, blob_path, size, sha256 FROM object_versions "
                "WHERE object_id=? ORDER BY version DESC LIMIT 1",
                (obj["id"],),
            )
            pin_id = self.q(
                "INSERT INTO pins (object_id, version_id, created_at) VALUES (?,?,?) RETURNING id",
                (obj["id"], ver["id"], _now()),
            )["id"]
            return pin_id, ver["version"], ver["size"], ver["sha256"], ver["blob_path"]

    def unpin(self, pin_id: int) -> None:
        reclaimed: list[int] = []
        with self.tx() as c:
            c.execute("DELETE FROM pins WHERE id=?", (pin_id,))
            # Releasing the last pin may make an object fully unreachable
            # (e.g. its last name and handle already went away); reclaim now
            # rather than waiting for some later mutation.
            reclaimed = self._reclaim_unreachable()
        self._remove_blob_files(reclaimed)

    def pin_handle(self, handle_id: str) -> tuple[int, int, int, str, str]:
        with self.tx():
            h = self.q("SELECT * FROM handles WHERE id=?", (handle_id,))
            if h is None:
                raise NotFound("unknown handle")
            ver = self.q(
                "SELECT id, version, blob_path, size, sha256 FROM object_versions "
                "WHERE object_id=? ORDER BY version DESC LIMIT 1",
                (h["object_id"],),
            )
            pin_id = self.q(
                "INSERT INTO pins (object_id, version_id, created_at) VALUES (?,?,?) RETURNING id",
                (h["object_id"], ver["id"], _now()),
            )["id"]
            return pin_id, ver["version"], ver["size"], ver["sha256"], ver["blob_path"]

    # ------------------------------------------------------- tree mutations
    def mkdir(self, path: str) -> dict:
        parts = split_path(path)
        if not parts:
            raise InvalidPath("cannot mkdir the workspace root")
        parent_parts, name = parts[:-1], parts[-1]
        with self.tx():
            self._tls.sync_kind = "mkdir"
            self.sync.watch(parts)
            parent = self.resolve(parent_parts)
            if parent["type"] != DIR:
                raise Conflict(f"not a directory: {'/'.join(parent_parts)}",
                               code="not_directory")
            if self._entry(parent["id"], name) is not None:
                raise Conflict(f"path already exists: {path}")
            obj_id = self._create_object(DIR)
            self._link(parent["id"], name, obj_id)
            obj = self.q("SELECT * FROM objects WHERE id=?", (obj_id,))
            return self._stat_obj(obj)

    def create_file(self, path: str) -> dict:
        parts = split_path(path)
        if not parts:
            raise InvalidPath("cannot create a file at the workspace root")
        parent_parts, name = parts[:-1], parts[-1]
        with self.tx():
            self._tls.sync_kind = "create_file"
            self.sync.watch(parts)
            parent = self.resolve(parent_parts)
            if parent["type"] != DIR:
                raise Conflict(f"not a directory: {'/'.join(parent_parts)}",
                               code="not_directory")
            if self._entry(parent["id"], name) is not None:
                raise Conflict(f"path already exists: {path}")
            obj_id = self._create_file_with_empty_blob()
            self._link(parent["id"], name, obj_id)
            obj = self.q("SELECT * FROM objects WHERE id=?", (obj_id,))
            return self._stat_obj(obj)

    def _create_object(self, otype: str) -> int:
        cur = self.q(
            "INSERT INTO objects (type, created_at) VALUES (?,?) RETURNING id",
            (otype, _now()),
        )
        return cur["id"]

    def _create_file_with_empty_blob(self) -> int:
        obj_id = self._create_object(FILE)
        ver_id = self.q(
            "INSERT INTO object_versions (object_id, version, blob_path, size, sha256, created_at) "
            "VALUES (?,?,?,?,?,?) RETURNING id",
            (obj_id, 1, "", 0, hashlib.sha256(b"").hexdigest(), _now()),
        )["id"]
        # Version 1 is an empty blob materialised as a real zero-length file
        # at this version's own blob path, so every version has a backing
        # file and the read path is uniform.
        empty_rel = self._blob_relpath(ver_id)
        empty_abs = self.blob_abspath(empty_rel)
        os.makedirs(os.path.dirname(empty_abs), exist_ok=True)
        if not os.path.exists(empty_abs):
            fd = os.open(empty_abs, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(fd)
        self.q(
            "UPDATE object_versions SET blob_path=? WHERE id=?",
            (empty_rel, ver_id),
        )
        return obj_id

    def _link(self, parent_id: int, name: str, child_id: int) -> None:
        self.q(
            "INSERT INTO entries (parent_id, name, child_id) VALUES (?,?,?)",
            (parent_id, name, child_id),
        )

    def _unlink_entry(self, entry_id: int) -> None:
        self.q("DELETE FROM entries WHERE id=?", (entry_id,))

    def make_hardlink(self, source: str, destination: str) -> dict:
        src_parts = split_path(source)
        dst_parts = split_path(destination)
        if not dst_parts:
            raise InvalidPath("cannot create a link at the workspace root")
        with self.tx():
            self._tls.sync_kind = "hardlink"
            src = self.resolve(src_parts)
            if src["type"] == DIR:
                raise Conflict("hard links to directories are not supported",
                               code="dir_hardlink")
            self.sync.watch(dst_parts)
            dst_parent = self.resolve(dst_parts[:-1])
            if dst_parent["type"] != DIR:
                raise Conflict("destination parent is not a directory",
                               code="not_directory")
            if self._entry(dst_parent["id"], dst_parts[-1]) is not None:
                raise Conflict(f"destination already exists: {destination}")
            self._link(dst_parent["id"], dst_parts[-1], src["id"])
            self._assert_dir_single_parent(src["id"])
            return self._stat_obj(src)

    def move(self, source: str, destination: str) -> dict:
        src_parts = split_path(source)
        dst_parts = split_path(destination)
        if not src_parts:
            raise InvalidPath("cannot move the workspace root")
        if not dst_parts:
            raise InvalidPath("cannot move something onto the workspace root")
        with self.tx():
            # Resolution and mutation share this one snapshot/transaction.
            # Watch both ends before anything changes: the diff then shows
            # every descendant path leaving the source and arriving at the
            # destination in the same commit.
            self._tls.sync_kind = "move"
            self.sync.watch(src_parts)
            self.sync.watch(dst_parts)
            src = self.resolve(src_parts)
            src_parent = self.resolve(src_parts[:-1])
            src_entry = self._entry(src_parent["id"], src_parts[-1])
            dst_parent = self.resolve(dst_parts[:-1])
            if dst_parent["type"] != DIR:
                raise Conflict("destination parent is not a directory",
                               code="not_directory")
            if self._entry(dst_parent["id"], dst_parts[-1]) is not None:
                raise Conflict(f"destination already exists: {destination}")
            # Reject cycles: moving a directory into its own subtree would
            # make it an ancestor of itself. Entry-chain walk is unambiguous
            # because directories have exactly one parent entry.
            if src["type"] == DIR and self._is_ancestor(src["id"], dst_parent["id"]):
                raise Conflict("move would create an ancestor cycle",
                               code="ancestor_cycle")
            self.q(
                "UPDATE entries SET parent_id=?, name=? WHERE id=?",
                (dst_parent["id"], dst_parts[-1], src_entry["id"]),
            )
            self._assert_dir_single_parent(src["id"])
            return self._stat_obj(src)

    def swap(self, a: str, b: str) -> dict:
        a_parts = split_path(a)
        b_parts = split_path(b)
        if not a_parts or not b_parts:
            raise InvalidPath("cannot swap the workspace root")
        if a_parts == b_parts:
            raise Conflict("cannot swap a path with itself")
        with self.tx():
            self._tls.sync_kind = "swap"
            self.sync.watch(a_parts)
            self.sync.watch(b_parts)
            obj_a = self.resolve(a_parts)
            obj_b = self.resolve(b_parts)
            parent_a = self.resolve(a_parts[:-1])
            parent_b = self.resolve(b_parts[:-1])
            ent_a = self._entry(parent_a["id"], a_parts[-1])
            ent_b = self._entry(parent_b["id"], b_parts[-1])
            # Reject when one named location is inside the other's directory
            # subtree. Entry-based walking makes this precise even when both
            # paths are hard links of one file object (which is allowed).
            if (self._entry_is_under_dir(ent_a["id"], ent_b["id"])
                    or self._entry_is_under_dir(ent_b["id"], ent_a["id"])):
                raise Conflict("swap paths must not be ancestors of each other",
                               code="ancestor_relation")
            # Atomic exchange of two directory entries through a temp name.
            # SQLite enforces (parent_id, name) uniqueness per row update, so
            # the two final positions cannot be written directly:
            #   1. park A under B's parent with a unique temp name,
            #   2. move B into A's slot (parent + final name),
            #   3. move parked A into B's slot.
            # Every intermediate state satisfies all constraints (the temp
            # name is unique, and A vacated its slot before B takes it). All
            # three statements are one write transaction, so no other process
            # can observe an intermediate state; at commit boundaries both
            # logical paths always exist. A directory entry carries its whole
            # subtree because descendants reference its object id. The same
            # sequence works when both entries already share a parent.
            temp_name = f".swap-{secrets.token_hex(12)}"
            while self._entry(parent_b["id"], temp_name) is not None:
                temp_name = f".swap-{secrets.token_hex(12)}"
            self.q(
                "UPDATE entries SET parent_id=?, name=? WHERE id=?",
                (parent_b["id"], temp_name, ent_a["id"]),
            )
            self.q(
                "UPDATE entries SET parent_id=?, name=? WHERE id=?",
                (parent_a["id"], a_parts[-1], ent_b["id"]),
            )
            self.q(
                "UPDATE entries SET parent_id=?, name=? WHERE id=?",
                (parent_b["id"], b_parts[-1], ent_a["id"]),
            )
            self._assert_tree_invariant()
            return {"swapped": True, "a": a, "b": b}

    def delete(self, path: str) -> dict:
        parts = split_path(path)
        if not parts:
            raise InvalidPath("cannot delete the workspace root")
        reclaimed: list[int] = []
        with self.tx():
            self._tls.sync_kind = "delete"
            self.sync.watch(parts)
            obj = self.resolve(parts)
            parent = self.resolve(parts[:-1])
            entry = self._entry(parent["id"], parts[-1])
            if obj["type"] == DIR:
                child = self.q("SELECT 1 FROM entries WHERE parent_id=? LIMIT 1",
                               (obj["id"],))
                if child is not None:
                    raise Conflict("directory not empty", code="dir_not_empty")
            self._unlink_entry(entry["id"])
            reclaimed = self._reclaim_unreachable()
        self._remove_blob_files(reclaimed)
        return {"deleted": path}

    # ------------------------------------------------------------- handles
    def open_handle(self, path: str) -> dict:
        parts = split_path(path)
        with self.tx():
            obj = self.resolve(parts)
            if obj["type"] != FILE:
                raise Conflict(f"not a file: {path}", code="not_file")
            handle_id = secrets.token_urlsafe(24)
            self.q(
                "INSERT INTO handles (id, object_id, created_at) VALUES (?,?,?)",
                (handle_id, obj["id"], _now()),
            )
            return {"handle": handle_id, "object_id": obj["id"],
                    **{k: v for k, v in self._stat_obj(obj).items()
                       if k != "object_id"}}

    def close_handle(self, handle_id: str) -> dict:
        # Idempotent: a retried close of an already-closed handle succeeds.
        reclaimed: list[int] = []
        with self.tx():
            row = self.q("SELECT object_id FROM handles WHERE id=?", (handle_id,))
            if row is not None:
                self.q("DELETE FROM handles WHERE id=?", (handle_id,))
                reclaimed = self._reclaim_unreachable()
        self._remove_blob_files(reclaimed)
        return {"closed": handle_id}

    def stat_handle(self, handle_id: str) -> dict:
        with self.tx(immediate=False):
            h = self.q(
                "SELECT h.*, o.type FROM handles h JOIN objects o ON o.id=h.object_id "
                "WHERE h.id=?",
                (handle_id,),
            )
            if h is None:
                raise NotFound("unknown handle")
            obj = self.q("SELECT * FROM objects WHERE id=?", (h["object_id"],))
            return {"handle": handle_id, **self._stat_obj(obj)}

    # ------------------------------------------------------------- writes
    def _validate_upload(self, tmp_abs: str, size: int, sha256: str) -> None:
        """Check the spooled bytes against the declared length/SHA-256.

        Runs outside any transaction; a mismatch deletes the temp file and
        leaves no metadata change behind.
        """
        try:
            actual_size = os.path.getsize(tmp_abs)
        except FileNotFoundError:
            raise NotFound("uploaded temporary file is gone")
        if actual_size != size:
            self.remove_tmp(tmp_abs)
            raise ChecksumMismatch(
                f"length mismatch: got {actual_size}, declared {size}")
        digest = hashlib.sha256()
        with open(tmp_abs, "rb") as fh:
            while True:
                chunk = fh.read(8 * 1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
        actual_sha = digest.hexdigest()
        if actual_sha != sha256.lower():
            self.remove_tmp(tmp_abs)
            raise ChecksumMismatch(
                f"sha256 mismatch: got {actual_sha}, declared {sha256}")

    def _publish_version_in_tx(
        self,
        c: sqlite3.Connection,
        *,
        obj_id: int,
        expected_version: int,
        tmp_abs: str,
        size: int,
        sha256: str,
    ) -> dict:
        """Create a new version row + blob inside the caller's transaction.

        Returns ``{"version": int, "gc": [rowids], "blob_abs": str}``. ``gc``
        lists version rowids whose blob files may be unlinked after commit
        (they belong to superseded versions of this object).
        """
        obj = c.execute("SELECT * FROM objects WHERE id=?", (obj_id,)).fetchone()
        if obj is None:
            raise NotFound("file object no longer exists")
        if obj["type"] != FILE:
            raise Conflict("object is not a file", code="not_file")
        cur = c.execute(
            "SELECT MAX(version) AS v FROM object_versions WHERE object_id=?",
            (obj_id,),
        ).fetchone()["v"]
        if cur != expected_version:
            raise Conflict(
                f"version conflict: expected {expected_version}, current {cur}",
                code="version_conflict",
            )
        new_version = cur + 1
        # The journal is recorded per surviving alias at commit time
        # (see _begin), so writes via a hard link or an open handle reach
        # every in-scope name without scanning the workspace.
        self._tls.pending_publish = {
            "obj_id": obj_id, "kind": "publish",
            "version": new_version, "size": size, "sha256": sha256,
        }
        ver_id = c.execute(
            "INSERT INTO object_versions (object_id, version, blob_path, size, sha256, created_at) "
            "VALUES (?,?,?,?,?,?)",
            (obj_id, new_version, "", size, sha256, _now()),
        ).lastrowid
        rel = self._blob_relpath(ver_id)
        dest = self.blob_abspath(rel)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        renamed = False
        try:
            os.rename(tmp_abs, dest)
            renamed = True
            self._fsync_dir(os.path.dirname(dest))
            c.execute(
                "UPDATE object_versions SET blob_path=? WHERE id=?",
                (rel, ver_id))
            old_gc = self._gc_old_versions()
        except BaseException:
            if renamed:
                try:
                    os.unlink(dest)
                except FileNotFoundError:
                    pass
            raise
        return new_version, old_gc

    def publish_version(
        self,
        *,
        obj_id: int,
        expected_version: int,
        tmp_abs: str,
        size: int,
        sha256: str,
    ) -> int:
        """Publish an upload as a new object version after validating it.

        Length and SHA-256 are verified against the real spooled file before
        any metadata changes, so a failed checksum never alters the current
        version. The blob is then renamed into place *inside* the version
        transaction, so the version row and its file become visible together.
        On rollback the renamed blob is unlinked again; on crash startup
        recovery treats it as an orphan.
        """
        self._validate_upload(tmp_abs, size, sha256)
        with self.tx() as c:
            new_version, old_gc = self._publish_version_in_tx(
                c, obj_id=obj_id, expected_version=expected_version,
                tmp_abs=tmp_abs, size=size, sha256=sha256)
        # Old versions are only removed after the new version is durably
        # committed; readers still mid-download hold pins on the old row.
        self._remove_blob_files(old_gc)
        return new_version

    def publish_path(
        self, path: str, expected_version: int, tmp_abs: str, size: int, sha256: str
    ) -> dict:
        parts = split_path(path)
        with self.tx():
            obj = self.resolve(parts)
            if obj["type"] != FILE:
                raise Conflict(f"not a file: {path}", code="not_file")
            obj_id = obj["id"]
        return {"version": self.publish_version(
            obj_id=obj_id, expected_version=expected_version,
            tmp_abs=tmp_abs, size=size, sha256=sha256)}

    def publish_handle(
        self, handle_id: str, expected_version: int, tmp_abs: str, size: int, sha256: str
    ) -> dict:
        with self.tx():
            h = self.q("SELECT object_id FROM handles WHERE id=?", (handle_id,))
            if h is None:
                raise NotFound("unknown handle")
            obj_id = h["object_id"]
        return {"version": self.publish_version(
            obj_id=obj_id, expected_version=expected_version,
            tmp_abs=tmp_abs, size=size, sha256=sha256)}

    # ===================================================== restore points
    #
    # A restore point captures one committed directory moment:
    #
    # * The tree shape (names, empty directories, hard-link groups) is read
    #   in a single read transaction and stored in ``snapshot.db``.
    # * File content is stored once per file object. A copy is preferred but
    #   a hard link to the immutable version blob is used when possible, so
    #   saving a large tree costs no data copies. Blob files are never
    #   modified in place (every write publishes a new version), so a link
    #   always captures exactly the committed bytes.
    # * The snapshot is independent of the live tree: renaming or deleting
    #   the source, or writing through a hard link alias elsewhere, cannot
    #   change it.
    #
    # A restore builds brand-new workspace objects (fresh ids, version 1)
    # whose empty-or-not content is materialised from the snapshot into
    # ordinary workspace blobs. The whole directory replacement -- tear down
    # the old entry, splice in the new subtree, record the idempotency
    # receipt -- is one tree transaction, so every other process sees the
    # complete old or the complete new tree, never a mix. Because the old
    # objects are only unlinked (never reused), open handles, in-flight
    # downloads (pins) and hard links living outside the target keep working
    # on their original object.

    def _read_tree_for_snapshot(self, root_id: int) -> dict:
        """Walk one committed directory subtree (call inside a read tx).

        Returns snapshot ids assigned breadth-first (so parents precede
        children) plus entries keyed by snapshot ids. A file object reachable
        through several names is visited once, which is what makes internal
        hard links come back as one object later.
        """
        nodes: list[dict] = []
        files: list[dict] = []
        pending_entries: list[tuple[int, str, int]] = []
        mapping: dict[int, int] = {}
        seen_dirs = {root_id}
        queue = [root_id]
        head = 0
        while head < len(queue):
            oid = queue[head]
            head += 1
            if oid in mapping:
                continue
            obj = self.q("SELECT * FROM objects WHERE id=?", (oid,))
            if obj is None:
                raise Conflict("tree changed while snapshotting",
                               code="snapshot_inconsistent")
            sid = len(nodes) + 1
            mapping[oid] = sid
            if obj["type"] == DIR:
                nodes.append({"id": sid, "type": DIR, "blob_path": None,
                              "size": None, "sha256": None})
                rows = self.qall(
                    "SELECT e.name, e.child_id FROM entries e "
                    "WHERE e.parent_id=? ORDER BY e.id", (oid,))
                for row in rows:
                    self._required_name(row["name"])
                    pending_entries.append((sid, row["name"], row["child_id"]))
                    if (row["child_id"] not in mapping
                            and row["child_id"] not in seen_dirs):
                        seen_dirs.add(row["child_id"])
                        queue.append(row["child_id"])
            else:
                ver = self.q(
                    "SELECT blob_path, size, sha256 FROM object_versions "
                    "WHERE object_id=? ORDER BY version DESC LIMIT 1", (oid,))
                if ver is None:
                    raise Conflict("file object has no content",
                                   code="snapshot_inconsistent")
                nodes.append({"id": sid, "type": FILE,
                              "blob_path": ver["blob_path"],
                              "size": ver["size"], "sha256": ver["sha256"]})
                files.append({"snapshot_id": sid, "src": ver["blob_path"],
                              "size": ver["size"], "sha256": ver["sha256"]})
        entries = [(parent, name, mapping[child])
                   for parent, name, child in pending_entries]
        return {"nodes": nodes, "files": files, "entries": entries}

    def _read_snapshot_tree(self, root_sid: int) -> dict:
        """Read a snapshot tree from snapshot.db (deferred read tx)."""
        with self.snap_read_tx() as conn:
            nodes: list[dict] = []
            mapping: dict[int, int] = {}
            pending: list[tuple[int, str, int]] = []
            queue = [root_sid]
            head = 0
            while head < len(queue):
                sid = queue[head]
                head += 1
                if sid in mapping:
                    continue
                row = conn.execute(
                    "SELECT * FROM snapshot_objects WHERE id=?", (sid,)
                ).fetchone()
                if row is None:
                    raise NotFound("restore point content is missing")
                mapping[sid] = sid
                nodes.append({"id": sid, "type": row["type"],
                              "blob_path": row["blob_path"],
                              "size": row["size"], "sha256": row["sha256"]})
                if row["type"] == DIR:
                    for e in conn.execute(
                        "SELECT name, child_id FROM snapshot_entries "
                        "WHERE parent_id=? ORDER BY id", (sid,)
                    ).fetchall():
                        pending.append((sid, e["name"], e["child_id"]))
                        if e["child_id"] not in mapping:
                            queue.append(e["child_id"])
            entries = [(p, n, c) for p, n, c in pending if c in mapping]
        return {"nodes": nodes, "entries": entries}

    @staticmethod
    def _snapshot_reachable(conn: sqlite3.Connection, root_ids: list[int]) -> set[int]:
        reach: set[int] = set()
        for root_id in root_ids:
            rows = conn.execute(
                """
                WITH RECURSIVE reach(id) AS (
                    SELECT ?
                    UNION ALL
                    SELECT se.child_id FROM snapshot_entries se
                    JOIN reach r ON se.parent_id = r.id
                )
                SELECT id FROM reach
                """,
                (root_id,),
            ).fetchall()
            reach.update(r["id"] for r in rows)
        return reach

    def _copy_blob(self, src_abs: str, dst_abs: str) -> None:
        """Materialise ``src_abs`` at ``dst_abs``, preferring a hard link."""
        os.makedirs(os.path.dirname(dst_abs), exist_ok=True)
        try:
            os.link(src_abs, dst_abs)
            return
        except FileNotFoundError:
            raise NotFound("restore point content is missing")
        except OSError:
            pass  # cross-device / link limit / unsupported: copy instead
        tmp = dst_abs + f".tmp-{secrets.token_hex(8)}"
        try:
            with open(src_abs, "rb") as src, open(tmp, "wb") as dst:
                while True:
                    chunk = src.read(COPY_CHUNK)
                    if not chunk:
                        break
                    dst.write(chunk)
                dst.flush()
                os.fsync(dst.fileno())
            os.replace(tmp, dst_abs)
        except FileNotFoundError:
            self.remove_tmp(tmp)
            raise NotFound("restore point content is missing")
        except BaseException:
            self.remove_tmp(tmp)
            raise

    def save_restore_point(self, path: str) -> dict:
        if not isinstance(path, str):
            raise InvalidPath("path must be a string")
        parts = split_path(path)
        if not parts:
            raise InvalidPath("cannot save a restore point of the workspace root")
        relpath = "/".join(parts)
        with self.tx(immediate=False):
            root = self.resolve(parts)
            if root["type"] != DIR:
                raise Conflict(f"not a directory: {path}", code="not_directory")
            tree = self._read_tree_for_snapshot(root["id"])

        point_id = "rp-" + secrets.token_urlsafe(18)
        created_at = _now()
        staging = self._new_staging_dir("save-" + point_id)
        try:
            # 1. Stage the content, outside every database transaction. A
            #    hard link is preferred, so saving a large tree normally
            #    copies no bytes at all; version blobs are immutable, so the
            #    link can never observe a later write.
            for f in tree["files"]:
                self._copy_blob(
                    self.blob_abspath(f["src"]),
                    os.path.join(staging, str(f["snapshot_id"])))

            # 2. Build the snapshot tree in the staging database. Its
            #    exclusive lock serialises concurrent saves, and a crash here
            #    leaves only unreferenced rows that startup sweeps without
            #    touching committed data.
            with self.snap_work_tx() as wconn:
                wconn.execute("DELETE FROM snapshot_entries")
                wconn.execute("DELETE FROM snapshot_objects")
                for node in tree["nodes"]:
                    wconn.execute(
                        "INSERT INTO snapshot_objects "
                        "(id,type,blob_path,size,sha256) VALUES (?,?,?,?,?)",
                        (node["id"], node["type"], node["blob_path"],
                         node["size"], node["sha256"]),
                    )
                for parent, name, child in tree["entries"]:
                    wconn.execute(
                        "INSERT INTO snapshot_entries "
                        "(parent_id,name,child_id) VALUES (?,?,?)",
                        (parent, name, child),
                    )
                work_nodes = {node["id"]: dict(node) for node in tree["nodes"]}
                work_edges = list(tree["entries"])

            # 3. Copy the staging tree into the committed snapshot database
            #    in one transaction, move the content into place, and record
            #    the point's reference row before that lock is released.
            #    Holding the lock across the reference insert means the
            #    startup sweeper can never observe committed snapshot rows
            #    whose reference row is still missing.
            try:
                with self.snap_tx() as conn:
                    base = conn.execute(
                        "SELECT COALESCE(seq, 0) AS m FROM sqlite_sequence "
                        "WHERE name='snapshot_objects'"
                    ).fetchone()
                    base = base["m"] if base is not None else 0
                    ids = {sid: base + sid for sid in work_nodes}
                    for sid, node in work_nodes.items():
                        conn.execute(
                            "INSERT INTO snapshot_objects "
                            "(id,type,blob_path,size,sha256) VALUES (?,?,?,?,?)",
                            (ids[sid], node["type"], node["blob_path"],
                             node["size"], node["sha256"]),
                        )
                    for parent, name, child in work_edges:
                        conn.execute(
                            "INSERT INTO snapshot_entries "
                            "(parent_id,name,child_id) VALUES (?,?,?)",
                            (ids[parent], name, ids[child]),
                        )
                    root_sid = ids[1]
                    # Move the staged content into its final location before
                    # touching the rows: if a content file is gone, this
                    # transaction rolls back and no snapshot row ever claims
                    # a file that is not there.
                    for f in tree["files"]:
                        sid = ids[f["snapshot_id"]]
                        dest_rel = self._snap_blob_rel(sid)
                        dest_abs = self.snap_blob_abspath(dest_rel)
                        os.makedirs(os.path.dirname(dest_abs), exist_ok=True)
                        try:
                            os.rename(
                                os.path.join(staging, str(f["snapshot_id"])),
                                dest_abs)
                        except FileNotFoundError:
                            raise NotFound("restore point content is missing")
                        try:
                            self._fsync_dir(os.path.dirname(dest_abs))
                        except OSError:
                            pass
                    for sid, node in work_nodes.items():
                        if node["type"] != FILE:
                            continue
                        conn.execute(
                            "UPDATE snapshot_objects SET blob_path=? WHERE id=?",
                            (self._snap_blob_rel(ids[sid]), ids[sid]))
                    # The point row is inserted in the *tree* database while
                    # the snapshot lock is still held. A pending marker (also
                    # written under this lock) tells the startup sweeper that
                    # this tree must not be treated as an orphan between the
                    # two commits; it is cleared once the point row exists.
                    token = secrets.token_hex(16)
                    conn.execute(
                        "INSERT INTO pending_snapshots (token,root_sid,created_at) "
                        "VALUES (?,?,?)", (token, root_sid, created_at))
                    with self.tx() as c:
                        c.execute(
                            "INSERT INTO restore_points "
                            "(id,source_path,root_snapshot_id,created_at) "
                            "VALUES (?,?,?,?)",
                            (point_id, relpath, root_sid, created_at),
                        )
                    conn.execute(
                        "DELETE FROM pending_snapshots WHERE token=?", (token,))
            except BaseException:
                # No point references this tree: remove it immediately
                # rather than waiting for startup cleanup.
                if "root_sid" in locals():
                    self._drop_snapshot_tree(root_sid)
                raise
        finally:
            shutil.rmtree(staging, ignore_errors=True)
        return {
            "id": point_id,
            "path": relpath,
            "files": len(tree["files"]),
            "directories": sum(1 for n in tree["nodes"] if n["type"] == DIR),
            "created_at": created_at,
        }

    def _drop_snapshot_tree(self, root_sid: int) -> None:
        """Delete one snapshot tree and its content files."""
        blob_rows: list[sqlite3.Row] = []
        with self.snap_tx() as conn:
            ids = self._snapshot_reachable(conn, [root_sid])
            if ids:
                blob_rows = conn.execute(
                    "SELECT blob_path FROM snapshot_objects WHERE type='file' "
                    f"AND id IN ({','.join('?' * len(ids))})",
                    tuple(sorted(ids)),
                ).fetchall()
                keys = tuple(sorted(ids))
                conn.execute(
                    f"DELETE FROM snapshot_entries WHERE parent_id IN "
                    f"({','.join('?' * len(keys))}) OR child_id IN "
                    f"({','.join('?' * len(keys))})", keys * 2)
                conn.execute(
                    f"DELETE FROM snapshot_objects WHERE id IN "
                    f"({','.join('?' * len(keys))})", keys)
        for row in blob_rows:
            self._unlink_snapshot_blob(row["blob_path"])

    def _unlink_snapshot_blob(self, rel: str | None) -> None:
        if not rel:
            return
        try:
            os.unlink(self.snap_blob_abspath(rel))
        except FileNotFoundError:
            pass

    def delete_restore_point(self, point_id: str) -> dict:
        with self.tx() as c:
            row = c.execute(
                "SELECT root_snapshot_id FROM restore_points WHERE id=?",
                (point_id,)).fetchone()
            if row is None:
                raise NotFound("unknown restore point")
            c.execute("DELETE FROM restore_points WHERE id=?", (point_id,))
        # After this request returns the point is gone for new restores.
        # Files already spliced into the workspace own independent object
        # versions and are not affected by unlinking the snapshot content.
        self._drop_snapshot_tree(row["root_snapshot_id"])
        return {"deleted": point_id}

    def list_restore_points(self) -> dict:
        with self.tx(immediate=False):
            rows = self.qall(
                "SELECT id, source_path, created_at FROM restore_points "
                "ORDER BY created_at, id")
        return {"restore_points": [dict(r) for r in rows]}

    def restore_restore_point(
        self, point_id: str, target: str, request_id: str
    ) -> dict:
        """Replace ``target`` (a non-root directory) with the snapshot.

        Idempotent on ``request_id``: a committed request returns its stored
        receipt even if the target has been edited or the point deleted
        since; the same id with different parameters is a conflict.
        """
        if not isinstance(request_id, str) or not request_id.strip():
            raise InvalidRequest("request_id must be a non-empty string")
        if len(request_id) > 200:
            raise InvalidRequest("request_id too long")
        target_parts = split_path(target)
        if not target_parts:
            raise InvalidPath("cannot restore over the workspace root")
        target_rel = "/".join(target_parts)

        # Fast path: a committed receipt is returned without any content
        # preparation. Conflicting reuse is rejected here too.
        with self.tx(immediate=False):
            receipt = self._committed_receipt(request_id, point_id, target_rel)
            if receipt is not None:
                return receipt
            if self.q("SELECT 1 FROM restore_points WHERE id=?", (point_id,)) is None:
                raise NotFound("unknown restore point")
            point = self.q(
                "SELECT root_snapshot_id FROM restore_points WHERE id=?",
                (point_id,))
            self._check_restore_target(target_parts, target)
            tree = self._read_snapshot_tree(point["root_snapshot_id"])
            if not tree["nodes"] or tree["nodes"][0]["id"] != point["root_snapshot_id"]:
                raise NotFound("restore point content is missing")

        staging = self._new_staging_dir(request_id)
        moved: list[str] = []
        detached: list[int] = []
        committed = False
        try:
            # ---- content preparation: no tree lock is held here, so other
            # directories keep accepting writes while bytes move.
            for node in tree["nodes"]:
                if node["type"] != FILE:
                    continue
                if node["blob_path"] is None:
                    raise NotFound("restore point content is missing")
                self._copy_blob(self.snap_blob_abspath(node["blob_path"]),
                                os.path.join(staging, str(node["id"])))

            with self._begin(self.conn, "BEGIN IMMEDIATE") as c:
                # ---- commit point: re-check idempotency and target state and
                # splice the tree in one tree transaction.
                receipt = self._committed_receipt(request_id, point_id, target_rel)
                if receipt is not None:
                    return receipt
                # Snapshot the old target subtree before the splice; the
                # post-commit diff yields one commit containing all removed
                # descendants and all newly materialised ones.
                self._tls.sync_kind = "restore"
                self.sync.watch(target_parts)
                point = c.execute(
                    "SELECT root_snapshot_id FROM restore_points WHERE id=?",
                    (point_id,)).fetchone()
                if point is None:
                    raise NotFound("unknown restore point")
                target_obj = self.resolve(target_parts)
                parent = self.resolve(target_parts[:-1])
                if parent["type"] != DIR:
                    raise Conflict(
                        f"not a directory: {'/'.join(target_parts[:-1])}",
                        code="not_directory")
                target_entry = self._entry(parent["id"], target_parts[-1])
                if target_entry is None:
                    raise NotFound(f"path not found: {target}")

                id_map: dict[int, int] = {}
                for node in tree["nodes"]:  # BFS order: parents first
                    id_map[node["id"]] = self._create_object(node["type"])
                for parent_sid, name, child_sid in tree["entries"]:
                    self._link(id_map[parent_sid], name, id_map[child_sid])

                file_versions: list[tuple[int, int, str]] = []
                for node in tree["nodes"]:
                    if node["type"] != FILE:
                        continue
                    ver_id = c.execute(
                        "INSERT INTO object_versions "
                        "(object_id,version,blob_path,size,sha256,created_at) "
                        "VALUES (?,?,?,?,?,?)",
                        (id_map[node["id"]], 1, "", node["size"],
                         node["sha256"], _now()),
                    ).lastrowid
                    file_versions.append((id_map[node["id"]], ver_id, str(node["id"])))

                new_root_id = id_map[tree["nodes"][0]["id"]]
                self.q("UPDATE entries SET child_id=? WHERE id=?",
                       (new_root_id, target_entry["id"]))
                # Materialise the new subtree's blobs before commit so the
                # version row and its file become visible together.
                for _obj_id, ver_id, staged_key in file_versions:
                    rel = self._blob_relpath(ver_id)
                    dest = self.blob_abspath(rel)
                    os.makedirs(os.path.dirname(dest), exist_ok=True)
                    try:
                        os.rename(os.path.join(staging, staged_key), dest)
                    except FileNotFoundError:
                        raise NotFound("restore point content is missing")
                    moved.append(dest)
                    try:
                        self._fsync_dir(os.path.dirname(dest))
                    except OSError:
                        pass
                    c.execute(
                        "UPDATE object_versions SET blob_path=? WHERE id=?",
                        (rel, ver_id))
                # Reclaim the detached old tree's content unless a handle,
                # pin, or hard link outside the target still references it.
                detached = self._reclaim_unreachable()
                receipt = {
                    "request_id": request_id,
                    "restore_point": point_id,
                    "target": target_rel,
                    "object_id": new_root_id,
                    "replaced_object_id": target_obj["id"],
                    "files": sum(1 for n in tree["nodes"] if n["type"] == FILE),
                    "directories": sum(1 for n in tree["nodes"] if n["type"] == DIR),
                }
                self.q(
                    "INSERT INTO restore_requests "
                    "(request_id,point_id,target_path,state,receipt,created_at) "
                    "VALUES (?,?,?,?,?,?)",
                    (request_id, point_id, target_rel, "committed",
                     json.dumps(receipt, sort_keys=True), _now()),
                )
            committed = True
            self._remove_blob_files(detached)
            return receipt
        finally:
            if not committed:
                # Rolled back (or died before the receipt insert): remove
                # the moved content files and the staging directory, so no
                # half tree's bytes are left behind.
                for dest in moved:
                    try:
                        os.unlink(dest)
                    except FileNotFoundError:
                        pass
            shutil.rmtree(staging, ignore_errors=True)

    def _committed_receipt(self, request_id: str, point_id: str,
                           target: str) -> dict | None:
        row = self.q(
            "SELECT point_id, target_path, receipt FROM restore_requests "
            "WHERE request_id=?", (request_id,))
        if row is None:
            return None
        if row["point_id"] != point_id or row["target_path"] != target:
            raise Conflict(
                "request id already used with different parameters",
                code="request_conflict")
        if row["receipt"]:
            return json.loads(row["receipt"])
        return None

    def _check_restore_target(self, parts: list[str], target: str) -> None:
        """Cheap pre-check before content preparation.

        The authoritative check (target exists and currently names a
        directory) runs inside the commit transaction. Here a missing target
        or a non-directory target is rejected so a hopeless request does not
        copy bytes first.
        """
        try:
            obj = self.resolve(parts)
        except NotFound:
            raise NotFound(f"path not found: {target}")
        if obj["type"] != DIR:
            raise Conflict(f"not a directory: {target}", code="not_directory")

    def _new_staging_dir(self, request_id: str) -> str:
        token = hashlib.sha256(request_id.encode()).hexdigest()[:24]
        token += "-" + secrets.token_hex(8)
        staging = os.path.join(self.snap_dir, "staging", token)
        os.makedirs(staging, exist_ok=True)
        return staging

    # ============================================ restore-point maintenance

    def _recover_restore_points(self) -> None:
        """Startup cleanup for crash leftovers of restore-point operations.

        * Uncommitted restore receipts (never produced by the one-transaction
          commit path, but tolerated) are dropped so a retry may proceed.
        * Snapshot rows and files not reachable from any live point are
          removed (a crash between snapshot extraction and the reference-row
          insert, or during point deletion).
        * Staging directories with no recent activity are removed; a live
          process's preparation is recent and must be kept.
        """
        with self.tx() as c:
            c.execute("DELETE FROM restore_requests WHERE receipt IS NULL")
        # Staging rows are transient by definition; drop any left by a save
        # that died before committing (safe: a live save reads them inside
        # the same exclusive transaction that writes them).
        with self.snap_work_tx() as wconn:
            wconn.execute("DELETE FROM snapshot_entries")
            wconn.execute("DELETE FROM snapshot_objects")

        # The committed snapshot database's exclusive lock serialises the
        # sweep with any live save/restore in another worker process. The
        # point's reference row is read *inside* that lock: a save holds the
        # lock until its reference row is committed and its marker cleared,
        # so every tree seen here is either referenced or genuinely
        # abandoned. Content files are only ever added before the rows that
        # name them become visible, so the sweep can only find extra files,
        # never lose one a live save just placed.
        with self.snap_tx() as conn:
            roots = [r["root_snapshot_id"] for r in self.qall(
                "SELECT root_snapshot_id FROM restore_points")]
            pending = {r["root_sid"] for r in conn.execute(
                "SELECT root_sid FROM pending_snapshots").fetchall()}
            conn.execute("DELETE FROM pending_snapshots")
            reachable = (self._snapshot_reachable(conn, roots)
                         if roots else set())
            protected = reachable | pending
            keep = set()
            if protected:
                ids = tuple(sorted(protected))
                for r in conn.execute(
                    "SELECT blob_path FROM snapshot_objects WHERE type='file' "
                    f"AND id IN ({','.join('?' * len(ids))})", ids
                ).fetchall():
                    if r["blob_path"]:
                        keep.add(r["blob_path"])
            self._sweep_snapshot_files(keep)
            all_ids = {r["id"] for r in conn.execute(
                "SELECT id FROM snapshot_objects").fetchall()}
            orphan_ids = all_ids - protected
            if orphan_ids:
                ids = tuple(sorted(orphan_ids))
                conn.execute(
                    "DELETE FROM snapshot_entries WHERE parent_id IN "
                    f"({','.join('?' * len(ids))}) OR child_id IN "
                    f"({','.join('?' * len(ids))})", ids * 2)
                conn.execute(
                    "DELETE FROM snapshot_objects WHERE id IN "
                    f"({','.join('?' * len(ids))})", ids)

        self._sweep_staging()

    def _sweep_snapshot_files(self, keep: set[str]) -> None:
        """Remove content files not named by any reachable snapshot row."""
        for sub in sorted(os.listdir(self.snap_dir)):
            d1 = os.path.join(self.snap_dir, sub)
            if not os.path.isdir(d1) or len(sub) != 2:
                continue  # staging/, dot temp files
            for name in sorted(os.listdir(d1)):
                rel = os.path.join(sub, name)
                if rel not in keep:
                    try:
                        os.unlink(os.path.join(d1, name))
                    except FileNotFoundError:
                        pass
            if not os.listdir(d1):
                os.rmdir(d1)

    def _sweep_staging(self) -> None:
        staging_root = os.path.join(self.snap_dir, "staging")
        if not os.path.isdir(staging_root):
            return
        cutoff = time.time() - STALE_TMP_AGE_S
        for name in sorted(os.listdir(staging_root)):
            path = os.path.join(staging_root, name)
            if not os.path.isdir(path):
                continue
            newest = 0.0
            try:
                newest = os.path.getmtime(path)
                for child in os.listdir(path):
                    newest = max(newest, os.path.getmtime(
                        os.path.join(path, child)))
            except OSError:
                continue
            if newest < cutoff:
                shutil.rmtree(path, ignore_errors=True)

    # ------------------------------------------------------------- gc
    def _gc_old_versions(self) -> list[int]:
        """Drop non-current versions nobody has pinned. Returns blob rowids."""
        rows = self.qall(
            """
            DELETE FROM object_versions
            WHERE id NOT IN (
                SELECT v.id FROM object_versions v
                JOIN (SELECT object_id, MAX(version) AS mv
                      FROM object_versions GROUP BY object_id) m
                  ON m.object_id = v.object_id AND m.mv = v.version
            )
            AND id NOT IN (SELECT version_id FROM pins)
            RETURNING id
            """
        )
        return [r["id"] for r in rows]

    def _reclaim_unreachable(self) -> list[int]:
        """Delete objects with no names, no handles and (for files) no pins.

        Called inside a write transaction. Returns blob rowids whose files
        can be unlinked after commit.
        """
        blob_rows = self.qall(
            """
            SELECT v.id FROM object_versions v
            WHERE v.object_id IN (
                SELECT o.id FROM objects o
                WHERE NOT EXISTS (SELECT 1 FROM entries e WHERE e.child_id = o.id)
                  AND NOT EXISTS (SELECT 1 FROM handles h WHERE h.object_id = o.id)
                  AND NOT EXISTS (SELECT 1 FROM pins p WHERE p.object_id = o.id)
            )
            AND v.id NOT IN (SELECT version_id FROM pins)
            """
        )
        blob_ids = [r["id"] for r in blob_rows]
        if blob_ids:
            self.q(
                f"DELETE FROM object_versions WHERE id IN ({','.join('?' * len(blob_ids))})",
                tuple(blob_ids),
            )
        self.q(
            """
            DELETE FROM objects
            WHERE NOT EXISTS (SELECT 1 FROM entries e WHERE e.child_id = objects.id)
              AND NOT EXISTS (SELECT 1 FROM handles h WHERE h.object_id = objects.id)
              AND NOT EXISTS (SELECT 1 FROM pins p WHERE p.object_id = objects.id)
              AND id != ?
            """,
            (ROOT_ID,),
        )
        return blob_ids

    def _remove_blob_files(self, version_rowids: list[int]) -> None:
        """Best-effort unlink after commit; startup recovery handles leftovers."""
        for vid in version_rowids:
            rel = self._blob_relpath(vid)
            try:
                os.unlink(self.blob_abspath(rel))
            except FileNotFoundError:
                pass

    def remove_tmp(self, tmp_abs: str) -> None:
        try:
            os.unlink(tmp_abs)
        except FileNotFoundError:
            pass

    # ------------------------------------------------------------- helpers
    def current_version(self, obj_id: int) -> sqlite3.Row:
        row = self.q(
            "SELECT id, version, blob_path, size, sha256 FROM object_versions "
            "WHERE object_id=? ORDER BY version DESC LIMIT 1",
            (obj_id,),
        )
        if row is None:
            raise NotFound("object has no versions")
        return row
