"""Shared workspace drafts: concurrent text editing on top of one file.

A draft is a private, server-side working copy of a committed file version.
Several editors may edit it at once: each sends a small *replacement* against
a base revision of the draft, and the server merges that replacement into the
current draft revision. Ordinary file reads/writes and the directory index
never see a draft; only an explicit publish turns one into a normal file
version.

Design notes
------------

* Every draft revision carries the text plus one stable *item id* per Unicode
  character.  Revisions are immutable; an edit produces a new revision.  Item
  identity is what makes "the same text" inserted by an earlier replacement
  count as changed: surviving characters are tracked by id, never by value.
* An edit names a base revision and a half-open range of Unicode character
  indices in that revision plus replacement text.  It is merged into the
  *current* draft revision:
    - replacement: every character of the base range must still be present
      (by id) and adjacent in the current revision; those characters are
      replaced by the new text;
    - insertion (empty range): the two characters bounding the original gap
      must still be present (by id).  The new text is placed immediately
      before the original right boundary, i.e. after anything already
      inserted into that same gap.  Text start/end are always valid
      boundaries.  Starting from ``abcd``, an insert of ``X`` between ``b``
      and ``c`` followed by an insert of ``Y`` from the original revision at
      the same place yields ``abXYcd``.
  A merge that cannot be applied is rejected without touching the draft and
  reports the current revision, so the client can re-read and retry.
* All draft state lives in ``meta.db`` and every mutation is one
  ``BEGIN IMMEDIATE`` transaction that also stores the request receipt.
  Every worker process (and any restarted process) therefore shares one
  draft state, a successful request is applied at most once, and a publish
  can never commit the file while leaving the draft editable.
* Only the last ``DRAFT_REVISION_WINDOW`` revisions may be named as an edit
  base.  Older edits fail with ``revision_expired`` and the client must
  re-read; superseded revision rows are reclaimed at that point (and on
  startup).
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import sqlite3
import time

from .errors import (
    Conflict,
    InvalidEncoding,
    InvalidRequest,
    NotFound,
    PayloadTooLarge,
    RevisionExpired,
)
from .paths import split as split_path

FILE = "file"

DEFAULT_MAX_BYTES = 4 * 1024 * 1024
DEFAULT_REVISION_WINDOW = 32
MAX_REQUEST_ID_LEN = 200


def _now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())


class DraftService:
    """Draft open/read/edit/publish/discard over the shared metadata db."""

    def __init__(self, store, max_bytes: int, revision_window: int):
        self._store = store
        self._max_bytes = max_bytes
        self._revision_window = revision_window

    @classmethod
    def from_env(cls, store) -> "DraftService":
        def _int(name: str, default: int) -> int:
            try:
                value = int(os.environ.get(name, str(default)))
                if value < 1:
                    raise ValueError
                return value
            except ValueError:
                return default

        return cls(
            store,
            _int("DRAFT_MAX_BYTES", DEFAULT_MAX_BYTES),
            _int("DRAFT_REVISION_WINDOW", DEFAULT_REVISION_WINDOW),
        )

    # ------------------------------------------------------------- schema
    def init_schema(self, conn: sqlite3.Connection) -> None:
        # A draft is bound to the *object* the file name denoted when it was
        # opened, not to the name: renames and extra hard links are fine.
        # ``base_version`` plus ``base_sha256`` pin the initial content, and
        # publishing requires the object to still be exactly at that version.
        #
        # Per-draft limits are stored so a draft opened under one worker's
        # configuration keeps the same limits when another worker (or a
        # restarted process) reads or edits it.
        #
        # AUTOINCREMENT ids are never reused, so a late request for a closed
        # draft can never be confused with a fresh one at the same id.
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS drafts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                object_id INTEGER NOT NULL,
                base_version INTEGER NOT NULL,
                base_sha256 TEXT NOT NULL,
                max_bytes INTEGER NOT NULL,
                window INTEGER NOT NULL,
                state TEXT NOT NULL
                    CHECK (state IN ('open','published','discarded')),
                current_revision INTEGER NOT NULL DEFAULT 0,
                next_revision INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                closed_at TEXT
            )"""
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS draft_revisions (
                draft_id INTEGER NOT NULL REFERENCES drafts(id) ON DELETE CASCADE,
                revision INTEGER NOT NULL,
                text TEXT NOT NULL,
                size INTEGER NOT NULL,
                ids TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (draft_id, revision)
            )"""
        )
        # One row per successful edit. ``params_sha256`` pins exactly which
        # parameters were used, so a retry with the same id and materially
        # different parameters is detectable even when the resulting text
        # alone happens to match.
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS draft_edits (
                draft_id INTEGER NOT NULL REFERENCES drafts(id) ON DELETE CASCADE,
                request_id TEXT NOT NULL,
                params_sha256 TEXT NOT NULL,
                base_revision INTEGER NOT NULL,
                start INTEGER NOT NULL,
                end INTEGER NOT NULL,
                length INTEGER NOT NULL,
                new_size INTEGER NOT NULL,
                new_revision INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (draft_id, request_id)
            )"""
        )
        # Publish/discard receipts. They outlive the closed draft's text and
        # revisions, so a retried request still gets its original answer.
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS draft_receipts (
                draft_id INTEGER NOT NULL,
                request_id TEXT NOT NULL,
                action TEXT NOT NULL CHECK (action IN ('publish','discard')),
                params_sha256 TEXT NOT NULL,
                receipt TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (draft_id, request_id)
            )"""
        )

    # ------------------------------------------------------------- helpers
    @staticmethod
    def _draft_id(raw: str) -> int:
        try:
            value = int(raw)
        except (TypeError, ValueError):
            raise NotFound("unknown draft")
        if value < 1:
            raise NotFound("unknown draft")
        return value

    @staticmethod
    def _params(body: dict) -> dict:
        """Everything the caller sent except the idempotency key itself."""
        return {k: v for k, v in body.items() if k != "request_id"}

    @staticmethod
    def _request_id(value: str | None) -> str:
        if not isinstance(value, str) or not value.strip():
            raise InvalidRequest("request_id must be a non-empty string")
        if len(value) > MAX_REQUEST_ID_LEN:
            raise InvalidRequest("request_id too long")
        return value

    @staticmethod
    def _params_sha(payload: dict) -> str:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(body.encode()).hexdigest()

    def _row(self, draft_id: int) -> sqlite3.Row:
        row = self._store.q("SELECT * FROM drafts WHERE id=?", (draft_id,))
        if row is None:
            raise NotFound("unknown draft")
        return row

    def _revision_row(self, draft_id: int, revision: int) -> sqlite3.Row | None:
        return self._store.q(
            "SELECT * FROM draft_revisions WHERE draft_id=? AND revision=?",
            (draft_id, revision))

    def _current_row(self, row: sqlite3.Row) -> sqlite3.Row:
        rev = self._revision_row(row["id"], row["current_revision"])
        if rev is None:  # pragma: no cover - only if reclaimed behind our back
            raise RevisionExpired(
                "draft revision is no longer available; re-read the draft",
                extra={"draft": row["id"]})
        return rev

    @staticmethod
    def _view(row: sqlite3.Row, rev: sqlite3.Row) -> dict:
        return {
            "draft": row["id"],
            "state": row["state"],
            "object_id": row["object_id"],
            "base_version": row["base_version"],
            "revision": rev["revision"],
            "text": rev["text"],
            "size": rev["size"],
            "max_bytes": row["max_bytes"],
            "revisions_for_base": row["window"],
        }

    def _trim_revisions(self, row: sqlite3.Row) -> None:
        """Drop revisions older than the window ending at the current one.

        Called inside the write transaction that created the newest revision,
        so an edit that names a base outside this window sees
        ``revision_expired`` instead of a stale row.
        """
        if row["state"] != "open":
            return
        floor = row["current_revision"] - row["window"] + 1
        if floor <= 0:
            return
        self._store.q(
            "DELETE FROM draft_revisions WHERE draft_id=? AND revision < ?",
            (row["id"], floor),
        )

    # -------------------------------------------------------------- open
    def open_draft(self, path: str) -> dict:
        """Start a draft from the file's current committed version."""
        parts = split_path(path)
        store = self._store
        with store.tx(immediate=False):
            obj = store.resolve(parts)
            if obj["type"] != FILE:
                raise Conflict(f"not a file: {path}", code="not_file")
            ver = self._current_version_row(obj["id"])
            blob_abs = store.blob_abspath(ver["blob_path"])
            try:
                with open(blob_abs, "rb") as fh:
                    raw = fh.read(self._max_bytes + 1)
            except FileNotFoundError:
                raise Conflict("file content is missing",
                               code="snapshot_inconsistent")
        # Length is checked before decoding: reading stopped one byte past
        # the limit, and decoding a truncated multi-byte sequence would be
        # misleading.
        if len(raw) > self._max_bytes:
            raise PayloadTooLarge(
                f"file exceeds the draft limit of {self._max_bytes} bytes",
                extra={"limit": self._max_bytes})
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise InvalidEncoding(f"file is not valid UTF-8: {exc}")
        if hashlib.sha256(raw).hexdigest() != ver["sha256"]:
            raise Conflict("file content changed while reading it",
                           code="snapshot_inconsistent")
        ids = ",".join(str(i + 1) for i in range(len(text)))

        with store.tx() as c:
            # Re-resolve in the write transaction: a publish or rename
            # between the read above and this insert must not silently bind
            # the draft to a different object or a newer version.
            obj2 = store.resolve(parts)
            if obj2["id"] != obj["id"] or obj2["type"] != FILE:
                raise Conflict("file changed while opening the draft",
                               code="version_conflict")
            cur = self._current_version_row(obj["id"])
            if cur["version"] != ver["version"] or cur["sha256"] != ver["sha256"]:
                raise Conflict("file changed while opening the draft",
                               code="version_conflict")
            draft_id = store.q(
                "INSERT INTO drafts (object_id, base_version, base_sha256, "
                "max_bytes, window, state, current_revision, next_revision, "
                "created_at) VALUES (?,?,?,?,?,'open',0,1,?) RETURNING id",
                (obj["id"], ver["version"], ver["sha256"],
                 self._max_bytes, self._revision_window, _now()),
            )["id"]
            c.execute(
                "INSERT INTO draft_revisions "
                "(draft_id, revision, text, size, ids, created_at) "
                "VALUES (?,?,?,?,?,?)",
                (draft_id, 0, text, len(raw), ids, _now()),
            )
            row = self._row(draft_id)
            rev = self._current_row(row)
        return {"path": "/".join(parts), **self._view(row, rev)}

    def _current_version_row(self, obj_id: int) -> sqlite3.Row:
        ver = self._current_version_row_if_any(obj_id)
        if ver is None:
            raise Conflict("file object has no content",
                           code="snapshot_inconsistent")
        return ver

    def _current_version_row_if_any(self, obj_id: int) -> sqlite3.Row | None:
        return self._store.q(
            "SELECT id, version, blob_path, size, sha256 FROM object_versions "
            "WHERE object_id=? ORDER BY version DESC LIMIT 1",
            (obj_id,))

    # -------------------------------------------------------------- read
    def read_draft(self, draft_id: str, revision: int | None = None) -> dict:
        """Current text/revision, or one still-retained historic revision."""
        did = self._draft_id(draft_id)
        store = self._store
        with store.tx(immediate=False):
            row = self._row(did)
            if row["state"] != "open":
                if revision is not None and revision != row["current_revision"]:
                    raise RevisionExpired(
                        "draft revision is no longer available; re-read the draft",
                        extra={"draft": did, "state": row["state"]})
                # A closed draft only reports its terminal state; its text
                # and revisions may already have been reclaimed.
                return {
                    "draft": did,
                    "state": row["state"],
                    "object_id": row["object_id"],
                    "base_version": row["base_version"],
                    "revision": row["current_revision"],
                    "current": revision is None,
                }
            target = row["current_revision"] if revision is None else revision
            if not isinstance(target, int) or isinstance(target, bool):
                raise InvalidRequest("revision must be an integer")
            rev = self._revision_row(did, target)
            if rev is None:
                raise RevisionExpired(
                    "draft revision is no longer available; re-read the draft",
                    extra={"draft": did,
                           "current_revision": row["current_revision"]})
            view = self._view(row, rev)
            view["current"] = rev["revision"] == row["current_revision"]
        return view
    # -------------------------------------------------------------- edit
    def apply_edit(self, draft_id: str, body: dict) -> dict:
        """Merge one replacement into the draft's current revision.

        Idempotent on ``request_id``: the stored receipt is returned even
        when the draft has since closed or the base revision was reclaimed.
        Reusing an id with different parameters is ``request_conflict``.
        """
        did = self._draft_id(draft_id)
        request_id = self._request_id(body.get("request_id"))
        base_revision = body.get("base_revision")
        start = body.get("start")
        end = body.get("end")
        repl = body.get("text", "")
        if not isinstance(base_revision, int) or isinstance(base_revision, bool) \
                or base_revision < 0:
            raise InvalidRequest("base_revision must be a non-negative integer")
        if not isinstance(start, int) or isinstance(start, bool) or start < 0:
            raise InvalidRequest("start must be a non-negative character index")
        if not isinstance(end, int) or isinstance(end, bool) or end < start:
            raise InvalidRequest("end must be an integer >= start")
        if not isinstance(repl, str):
            raise InvalidRequest("text must be a string")
        if start == end and not repl:
            raise InvalidRequest(
                "range and replacement text cannot both be empty")
        params_sha = self._params_sha(self._params(body))

        store = self._store
        with store.tx() as c:
            row = self._row(did)
            # ---- replay first: it must win even if the draft has closed or
            #      the base revision has been reclaimed.
            receipt = self._edit_receipt(did, request_id, params_sha)
            if receipt is not None:
                return receipt
            if row["state"] != "open":
                raise Conflict(
                    f"draft is closed ({row['state']})", code="draft_closed",
                    extra={"draft": did, "state": row["state"]})
            window = int(row["window"])
            if (base_revision > row["current_revision"]
                    or base_revision < row["current_revision"] - window + 1):
                # Stale (or future) base: the client must re-read first.
                raise RevisionExpired(
                    "base revision is no longer usable; re-read the draft",
                    extra={"draft": did,
                           "base_revision": base_revision,
                           "current_revision": row["current_revision"]})
            base = self._revision_row(did, base_revision)
            if base is None:
                raise RevisionExpired(
                    "base revision is no longer usable; re-read the draft",
                    extra={"draft": did,
                           "base_revision": base_revision,
                           "current_revision": row["current_revision"]})
            cur = self._current_row(row)
            base_text = base["text"]
            base_ids = base["ids"].split(",") if base["ids"] else []
            if end > len(base_text):
                raise Conflict(
                    f"end {end} is past the end of base revision "
                    f"{base_revision} ({len(base_text)} characters)",
                    code="range_out_of_bounds",
                    extra={"draft": did, "base_revision": base_revision,
                           "start": start, "end": end, "length": len(base_text),
                           "current_revision": row["current_revision"]})
            new_text, new_ids = self._merge(base_ids, start, end, repl, cur)
            encoded = new_text.encode("utf-8")
            limit = int(row["max_bytes"])
            if len(encoded) > limit:
                raise PayloadTooLarge(
                    f"edited draft would be {len(encoded)} bytes, over the "
                    f"limit of {limit}",
                    extra={"limit": limit, "size": len(encoded),
                           "current_revision": row["current_revision"]})

            new_revision = row["next_revision"]
            c.execute(
                "INSERT INTO draft_revisions "
                "(draft_id, revision, text, size, ids, created_at) "
                "VALUES (?,?,?,?,?,?)",
                (did, new_revision, new_text, len(encoded),
                 ",".join(new_ids), _now()),
            )
            c.execute(
                "UPDATE drafts SET current_revision=?, next_revision=? WHERE id=?",
                (new_revision, new_revision + 1, did),
            )
            receipt = {
                "draft": did,
                "request_id": request_id,
                "revision": new_revision,
                "base_revision": base_revision,
                "start": start,
                "end": end,
                "size": len(encoded),
                "object_id": row["object_id"],
            }
            c.execute(
                "INSERT INTO draft_edits (draft_id, request_id, params_sha256, "
                "base_revision, start, end, length, new_size, new_revision, "
                "created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (did, request_id, params_sha, base_revision, start, end,
                 len(repl), len(encoded), new_revision, _now()),
            )
            row = self._row(did)
            self._trim_revisions(row)
        return receipt

    def _edit_receipt(self, draft_id: int, request_id: str,
                      params_sha: str) -> dict | None:
        row = self._store.q(
            "SELECT params_sha256, new_revision, base_revision, start, end, "
            "new_size FROM draft_edits WHERE draft_id=? AND request_id=?",
            (draft_id, request_id))
        if row is None:
            return None
        if row["params_sha256"] != params_sha:
            raise Conflict(
                "request id already used with different parameters",
                code="request_conflict",
                extra={"draft": draft_id, "request_id": request_id})
        draft = self._row(draft_id)
        return {
            "draft": draft_id,
            "request_id": request_id,
            "revision": row["new_revision"],
            "base_revision": row["base_revision"],
            "start": row["start"],
            "end": row["end"],
            "size": row["new_size"],
            "object_id": draft["object_id"],
        }

    @staticmethod
    def _merge(base_ids: list[str], start: int, end: int,
               repl: str, cur: sqlite3.Row) -> tuple[str, list[str]]:
        """The merge rule, as a pure function of the two revisions.

        ``cur`` holds the current revision's text and its parallel id list.
        Raises :class:`Conflict` when the base characters no longer survive.
        """
        cur_ids = cur["ids"].split(",") if cur["ids"] else []
        cur_text = cur["text"]
        pos = _Index(cur_ids)

        if start == end:
            # Insertion: both bounding characters of the original gap must
            # still be present by identity.  Absent left/right means the
            # original gap touched the start/end of the text, which is always
            # a valid boundary.
            left = base_ids[start - 1] if start > 0 else None
            right = base_ids[start] if start < len(base_ids) else None
            if left is not None and pos.get(left) is None:
                raise Conflict(
                    "the character before the insertion point has been changed",
                    code="merge_conflict", extra={"edge": "left"})
            if right is not None and pos.get(right) is None:
                raise Conflict(
                    "the character after the insertion point has been changed",
                    code="merge_conflict", extra={"edge": "right"})
            if right is not None:
                # Immediately before the original right boundary: anything
                # other editors already inserted into this same gap stays in
                # front of the new text (``abXYcd``).
                at = pos.get(right)
            elif left is not None:
                # The original gap touched the end of the text.  It stays a
                # valid boundary wherever the surviving suffix starts now,
                # i.e. right after the left character.
                at = pos.get(left) + 1
            else:  # empty base text: the single position is always valid
                at = len(cur_text)
            new_text = cur_text[:at] + repl + cur_text[at:]
            ids = (cur_ids[:at]
                   + [_fresh_id() for _ in range(len(repl))]
                   + cur_ids[at:])
            return new_text, ids

        # Replacement: every base character in the range must still be
        # present and adjacent in the current revision.
        want = base_ids[start:end]
        positions = [pos.get(i) for i in want]
        if any(p is None for p in positions):
            raise Conflict(
                "the range contains characters that have been changed",
                code="merge_conflict",
                extra={"edge": "range", "start": start, "end": end})
        at = positions[0]
        if positions[-1] != at + len(want) - 1:
            raise Conflict(
                "the range is no longer contiguous in the draft",
                code="merge_conflict", extra={"edge": "contiguity"})
        stop = positions[-1] + 1
        new_text = cur_text[:at] + repl + cur_text[stop:]
        ids = (cur_ids[:at]
               + [_fresh_id() for _ in range(len(repl))]
               + cur_ids[stop:])
        return new_text, ids

    # ----------------------------------------------------------- publish
    def publish_draft(self, draft_id: str, body: dict) -> dict:
        """Write the named (current) draft revision as a normal file version.

        The draft is bound to the file *object* it was opened on, so the file
        may have been renamed or gained hard links meanwhile, but:
          * at least one workspace path must still name that object, and
          * that object's committed version must still be the draft's base
            version (no ordinary write may have slipped in since).
        A new same-named file is a different object and never receives it.

        The version publish and the draft closing are *one* metadata
        transaction: at no commit boundary can the file hold the new bytes
        while the draft is still editable.
        """
        did = self._draft_id(draft_id)
        request_id = self._request_id(body.get("request_id"))
        revision = body.get("revision")
        if not isinstance(revision, int) or isinstance(revision, bool) \
                or revision < 0:
            raise InvalidRequest("revision must be a non-negative integer")
        params_sha = self._params_sha(self._params(body))

        store = self._store
        # ---- phase 1 (read-only): replay, validate and capture the bytes.
        with store.tx(immediate=False):
            row = self._row(did)
            receipt = self._receipt(did, request_id, "publish", params_sha)
            if receipt is not None:
                return receipt
            if row["state"] != "open":
                raise Conflict(
                    f"draft is closed ({row['state']})", code="draft_closed",
                    extra={"draft": did, "state": row["state"]})
            if revision != row["current_revision"]:
                raise Conflict(
                    f"revision {revision} is not the current draft revision "
                    f"({row['current_revision']})",
                    code="revision_not_current",
                    extra={"draft": did, "revision": revision,
                           "current_revision": row["current_revision"]})
            rev = self._revision_row(did, revision)
            if rev is None:
                raise RevisionExpired(
                    "draft revision is no longer available; re-read the draft",
                    extra={"draft": did})
            self._check_publish_target(row)
            limit = int(row["max_bytes"])
            data = rev["text"].encode("utf-8")
            if len(data) > limit:  # pragma: no cover - edits enforce this
                raise PayloadTooLarge(
                    f"draft revision is {len(data)} bytes, over the limit of "
                    f"{limit}", extra={"limit": limit, "size": len(data)})
            obj_id = row["object_id"]

        # ---- phase 2: stage the exact bytes, outside the write lock.
        tmp_abs = store.new_tmp_path()
        digest = hashlib.sha256(data).hexdigest()
        try:
            with open(tmp_abs, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
        except BaseException:
            store.remove_tmp(tmp_abs)
            raise

        # ---- phase 3: one transaction publishes the version, closes the
        #      draft and records the receipt. Any failure rolls all back and
        #      leaves the staged file to be removed below.
        gc: list[int] = []
        receipt: dict | None = None
        try:
            with store.tx() as c:
                row = self._row(did)
                replay = self._receipt(did, request_id, "publish", params_sha)
                if replay is not None:
                    receipt = replay
                else:
                    self._check_open_current(row, revision)
                    self._check_publish_target(row)
                    new_version, gc = store._publish_version_in_tx(
                        c,
                        obj_id=obj_id,
                        expected_version=row["base_version"],
                        tmp_abs=tmp_abs,
                        size=len(data),
                        sha256=digest,
                    )
                    receipt = {
                        "draft": did,
                        "request_id": request_id,
                        "action": "publish",
                        "revision": revision,
                        "object_id": obj_id,
                        "path": "/".join(self._alias_path(obj_id)),
                        "version": new_version,
                        "size": len(data),
                        "sha256": digest,
                        "state": "published",
                    }
                    c.execute(
                        "UPDATE drafts SET state='published', closed_at=? "
                        "WHERE id=?", (_now(), did))
                    self._close_receipt(c, did, request_id, "publish",
                                        params_sha, receipt)
                    self._purge_text(c, did)
        except BaseException:
            # The blob may or may not have been renamed into place; a
            # successful rename inside a rolled-back transaction is an orphan
            # that startup recovery reclaims, and the staged temp file is
            # removed here if it still exists.
            store.remove_tmp(tmp_abs)
            raise
        store._remove_blob_files(gc)
        return receipt

    def _check_open_current(self, row: sqlite3.Row, revision: int) -> None:
        if row["state"] != "open":
            raise Conflict(
                f"draft is closed ({row['state']})", code="draft_closed",
                extra={"draft": row["id"], "state": row["state"]})
        if revision != row["current_revision"]:
            raise Conflict(
                f"revision {revision} is not the current draft revision "
                f"({row['current_revision']})",
                code="revision_not_current",
                extra={"draft": row["id"], "revision": revision,
                       "current_revision": row["current_revision"]})

    def _check_publish_target(self, row: sqlite3.Row) -> None:
        """The object must still have a name and be at its draft base version."""
        store = self._store
        obj_id = row["object_id"]
        obj = store.q("SELECT * FROM objects WHERE id=?", (obj_id,))
        # An object exists only while some ``entries`` row names it, so a
        # reaped object and an unnamed object both mean the same thing: the
        # draft no longer has a workspace path to publish into. A new file
        # created at the old *name* is a different object and never matches.
        if obj is None or obj["type"] != FILE \
                or store.q("SELECT 1 FROM entries WHERE child_id=? LIMIT 1",
                           (obj_id,)) is None:
            raise Conflict(
                "the draft's file object no longer has any workspace path",
                code="path_gone", extra={"draft": row["id"]})
        cur = self._current_version_row_if_any(obj_id)
        if cur is None or cur["version"] != row["base_version"] \
                or cur["sha256"] != row["base_sha256"]:
            raise Conflict(
                "the file has been changed since the draft was opened",
                code="file_changed",
                extra={"draft": row["id"],
                       "base_version": row["base_version"],
                       "current_version": None if cur is None else cur["version"]})

    def _alias_path(self, obj_id: int) -> list[str]:
        return _first_alias_path(self._store, obj_id)

    # ----------------------------------------------------------- discard
    def discard_draft(self, draft_id: str, body: dict) -> dict:
        """Close a draft without touching the file. Idempotent by request id."""
        did = self._draft_id(draft_id)
        request_id = self._request_id(body.get("request_id"))
        params_sha = self._params_sha({})

        store = self._store
        with store.tx() as c:
            row = self._row(did)
            receipt = self._receipt(did, request_id, "discard", params_sha)
            if receipt is not None:
                return receipt
            if row["state"] != "open":
                raise Conflict(
                    f"draft is closed ({row['state']})", code="draft_closed",
                    extra={"draft": did, "state": row["state"]})
            receipt = {
                "draft": did,
                "request_id": request_id,
                "action": "discard",
                "state": "discarded",
                "revision": row["current_revision"],
                "object_id": row["object_id"],
            }
            c.execute(
                "UPDATE drafts SET state='discarded', closed_at=? WHERE id=?",
                (_now(), did),
            )
            self._close_receipt(c, did, request_id, "discard", params_sha, receipt)
            self._purge_text(c, did)
        return receipt

    # -------------------------------------------------- receipts & cleanup
    def _receipt(self, draft_id: int, request_id: str,
                 action: str, params_sha: str) -> dict | None:
        row = self._store.q(
            "SELECT action, params_sha256, receipt FROM draft_receipts "
            "WHERE draft_id=? AND request_id=?", (draft_id, request_id))
        if row is None:
            return None
        if row["action"] != action or row["params_sha256"] != params_sha:
            raise Conflict(
                "request id already used with different parameters",
                code="request_conflict",
                extra={"draft": draft_id, "request_id": request_id})
        return json.loads(row["receipt"])

    def _close_receipt(self, conn: sqlite3.Connection, draft_id: int,
                       request_id: str, action: str, params_sha: str,
                       receipt: dict) -> None:
        conn.execute(
            "INSERT INTO draft_receipts "
            "(draft_id, request_id, action, params_sha256, receipt, created_at) "
            "VALUES (?,?,?,?,?,?)",
            (draft_id, request_id, action, params_sha,
             json.dumps(receipt, sort_keys=True), _now()),
        )

    def _purge_text(self, conn: sqlite3.Connection, draft_id: int) -> None:
        """Reclaim draft text/revisions once the draft is closed.

        Edits of a closed draft replay from ``draft_edits`` (which only sizes,
        never text) and the final state/receipts remain, so nothing a client
        can still legitimately read depends on the revision rows.
        """
        conn.execute(
            "DELETE FROM draft_revisions WHERE draft_id=?", (draft_id,))

    # --------------------------------------------------------- recovery
    def sweep_on_startup(self) -> None:
        """Drop revision history a crash may have left outside the window.

        Drafts themselves are durable and stay editable across restarts; this
        only reclaims superseded revision rows whose base can no longer be
        named (and text of any draft a previous version left closed).
        """
        store = self._store
        with store.tx():
            for row in store.qall(
                    "SELECT id, current_revision, window, state FROM drafts"):
                if row["state"] != "open":
                    store.q(
                        "DELETE FROM draft_revisions WHERE draft_id=?",
                        (row["id"],))
                    continue
                floor = row["current_revision"] - row["window"] + 1
                if floor > 0:
                    store.q(
                        "DELETE FROM draft_revisions WHERE draft_id=? AND "
                        "revision < ?", (row["id"], floor))


def _alias_paths(store, obj_id: int) -> list[list[str]]:
    """Every logical path that currently names a file object.

    Used only for the publish receipt's informational ``path``; the draft
    itself never depends on a name.
    """
    rows = store.qall(
        """
        WITH RECURSIVE chain(entry_id, parent_obj, rel) AS (
            SELECT id, parent_id, name FROM entries WHERE child_id=?
            UNION ALL
            SELECT pe.id, pe.parent_id, pe.name || '/' || c.rel
            FROM entries pe JOIN chain c ON pe.child_id = c.parent_obj
        )
        SELECT rel FROM chain WHERE parent_obj=1
        """,
        (obj_id,),
    )
    return [r["rel"].split("/") for r in rows]


def _fresh_id() -> str:
    # Global (per process) uniqueness is what matters; ids only ever need to
    # distinguish characters inside one draft.
    return secrets.token_hex(8)


class _Index:
    """Reverse lookup: item id -> its single position in the current text."""

    def __init__(self, ids: list[str]):
        self._pos = {item: i for i, item in enumerate(ids)}

    def get(self, item: str) -> int | None:
        return self._pos.get(item)

