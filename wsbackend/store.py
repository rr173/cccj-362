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
import os
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Iterator

from .errors import ChecksumMismatch, Conflict, InvalidPath, NotFound
from .paths import split as split_path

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
        self._tls = threading.local()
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

    @contextmanager
    def tx(self, immediate: bool = True) -> Iterator[sqlite3.Connection]:
        """One transaction with busy-retry.

        ``immediate=True`` takes the write lock up-front so concurrent
        writers serialise rather than hit deferred-lock deadlocks. Pure
        reads pass ``immediate=False``: under WAL a deferred read transaction
        takes no write lock, so any number of readers run concurrently and
        never block on (or block) a writer.
        """
        conn = self.conn
        stmt = "BEGIN IMMEDIATE" if immediate else "BEGIN"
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
        try:
            yield conn
        except Exception:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")

    def q(self, sql: str, params: tuple = ()) -> sqlite3.Row | None:
        return self.conn.execute(sql, params).fetchone()

    def qall(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        return self.conn.execute(sql, params).fetchall()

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
                    id INTEGER PRIMARY KEY,
                    type TEXT NOT NULL CHECK (type IN ('dir','file')),
                    created_at TEXT NOT NULL
                )"""
            )
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS object_versions (
                    id INTEGER PRIMARY KEY,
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
                        if rel not in referenced:
                            try:
                                os.unlink(os.path.join(d2, name))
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
            src = self.resolve(src_parts)
            if src["type"] == DIR:
                raise Conflict("hard links to directories are not supported",
                               code="dir_hardlink")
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
        # ---- content validation (outside the transaction, read-only) ----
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

        with self.tx() as c:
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
