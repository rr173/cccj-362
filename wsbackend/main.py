"""HTTP API for the shared workspace file backend.

Clients reference files only by logical workspace paths and opaque handle
ids; absolute server paths never appear on the wire. Uploads are spooled to
a temporary real file in fixed-size chunks (whole bodies are never buffered
in memory), checked for length and SHA-256, and only then published as a
new object version inside one metadata transaction.
"""

from __future__ import annotations

import hashlib
import os
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel

from .errors import ChecksumMismatch, InvalidPath, WorkspaceError
from .store import Store

CHUNK = 8 * 1024 * 1024


class PathBody(BaseModel):
    path: str


class LinkBody(BaseModel):
    source: str
    destination: str


class MoveBody(BaseModel):
    source: str
    destination: str


class SwapBody(BaseModel):
    a: str
    b: str


class RestoreBody(BaseModel):
    request_id: str
    target: str


class SyncBody(BaseModel):
    path: str = ""
    page_size: int | None = None


class EditBody(BaseModel):
    request_id: str
    base_revision: int
    start: int
    end: int
    text: str = ""


class PublishBody(BaseModel):
    request_id: str
    revision: int


class DiscardBody(BaseModel):
    request_id: str


def create_app(workspace_root: str) -> FastAPI:
    app = FastAPI(title="Shared Workspace File Backend", version="1.0")
    store = Store(workspace_root)
    app.state.store = store

    @app.exception_handler(WorkspaceError)
    async def _workspace_error(_: Request, exc: WorkspaceError) -> JSONResponse:
        body = {"error": exc.code, "detail": str(exc)}
        # Merge-conflict and expiry responses carry the draft's current
        # revision so a client can retry or re-read without a second call.
        body.update(exc.extra)
        return JSONResponse(status_code=exc.status_code, content=body)

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {"status": "ok"}

    # -------------------------------------------------------- tree operations
    @app.post("/api/dirs")
    async def mkdir(body: PathBody) -> dict[str, Any]:
        return store.mkdir(body.path)

    @app.post("/api/files")
    async def create_file(body: PathBody) -> dict[str, Any]:
        return store.create_file(body.path)

    @app.post("/api/links")
    async def link(body: LinkBody) -> dict[str, Any]:
        return store.make_hardlink(body.source, body.destination)

    @app.post("/api/move")
    async def move(body: MoveBody) -> dict[str, Any]:
        return store.move(body.source, body.destination)

    @app.post("/api/swap")
    async def swap(body: SwapBody) -> dict[str, Any]:
        return store.swap(body.a, body.b)

    @app.post("/api/delete")
    async def delete(body: PathBody) -> dict[str, Any]:
        return store.delete(body.path)

    @app.get("/api/ls")
    async def ls(path: str = "") -> dict[str, Any]:
        return store.list_dir(path)

    @app.get("/api/stat")
    async def stat(path: str) -> dict[str, Any]:
        return store.stat(path)

    # --------------------------------------------------------- sync API
    #
    # POST /api/sync/snapshot  - begin (or continue a paged) initial sync
    # GET  /api/sync/page       - continue a snapshot or fetch a delta page
    #
    # Cursors are opaque signed tokens; they never embed real server paths
    # other than the caller's own logical scope. All durable state (frozen
    # snapshot rows, journal) is in SQLite, so any worker can serve any page.
    @app.post("/api/sync/snapshot")
    async def sync_snapshot(body: SyncBody) -> dict[str, Any]:
        return store.sync.start_snapshot(body.path, body.page_size)

    @app.get("/api/sync/page")
    async def sync_page(
        cursor: str,
        page_size: int | None = None,
        max_commits: int | None = None,
    ) -> dict[str, Any]:
        # httpx/Starlette parse a present "?page_size=0" into int 0; the
        # service validates the range and rejects it explicitly.
        return store.sync.read_page(cursor, page_size, max_commits)

    # ------------------------------------------------------- restore points
    @app.post("/api/restore-points")
    async def save_restore_point(body: PathBody) -> dict[str, Any]:
        return store.save_restore_point(body.path)

    @app.get("/api/restore-points")
    async def list_restore_points() -> dict[str, Any]:
        return store.list_restore_points()

    @app.delete("/api/restore-points/{point_id}")
    async def delete_restore_point(point_id: str) -> dict[str, Any]:
        return store.delete_restore_point(point_id)

    @app.post("/api/restore-points/{point_id}/restore")
    async def restore_restore_point(point_id: str, body: RestoreBody) -> dict[str, Any]:
        return store.restore_restore_point(point_id, body.target, body.request_id)

    # ---------------------------------------------------------- shared drafts
    #
    # A draft is a server-side text working copy of one committed file
    # version. Ordinary content/tree endpoints never observe it; only
    # publish turns it into a normal version. All state is in meta.db, so any
    # worker (and any restart) serves the same draft.
    @app.post("/api/drafts")
    async def open_draft(body: PathBody) -> dict[str, Any]:
        return store.drafts.open_draft(body.path)

    @app.get("/api/drafts/{draft_id}")
    async def read_draft(draft_id: str,
                         revision: int | None = None) -> dict[str, Any]:
        return store.drafts.read_draft(draft_id, revision)

    @app.put("/api/drafts/{draft_id}/edits")
    async def edit_draft(draft_id: str, body: EditBody) -> dict[str, Any]:
        return store.drafts.apply_edit(draft_id, body.model_dump())

    @app.post("/api/drafts/{draft_id}/publish")
    async def publish_draft(draft_id: str,
                            body: PublishBody) -> dict[str, Any]:
        return store.drafts.publish_draft(draft_id, body.model_dump())

    @app.post("/api/drafts/{draft_id}/discard")
    async def discard_draft(draft_id: str,
                            body: DiscardBody) -> dict[str, Any]:
        return store.drafts.discard_draft(draft_id, body.model_dump())

    # ------------------------------------------------------------- handles
    @app.post("/api/open")
    async def open_handle(body: PathBody) -> dict[str, Any]:
        return store.open_handle(body.path)

    @app.post("/api/handles/{handle_id}/close")
    async def close_handle(handle_id: str) -> dict[str, Any]:
        return store.close_handle(handle_id)

    @app.get("/api/handles/{handle_id}")
    async def stat_handle(handle_id: str) -> dict[str, Any]:
        return store.stat_handle(handle_id)

    # ------------------------------------------------------------- downloads
    def _stream_file(pin_id: int, blob_abs: str):
        try:
            with open(blob_abs, "rb") as fh:
                while True:
                    chunk = fh.read(CHUNK)
                    if not chunk:
                        break
                    yield chunk
        finally:
            # Releasing the pin works even if the client disconnects;
            # startup recovery would also clear stale pins after a crash.
            store.unpin(pin_id)

    @app.get("/api/content")
    async def read_content(path: str) -> StreamingResponse:
        pin_id, version, size, sha, blob_rel = store.pin_path(path)
        return StreamingResponse(
            _stream_file(pin_id, store.blob_abspath(blob_rel)),
            media_type="application/octet-stream",
            headers={
                "X-Version": str(version),
                "X-Content-SHA256": sha,
                "Content-Length": str(size),
            },
        )

    @app.get("/api/handles/{handle_id}/content")
    async def read_handle_content(handle_id: str) -> StreamingResponse:
        pin_id, version, size, sha, blob_rel = store.pin_handle(handle_id)
        return StreamingResponse(
            _stream_file(pin_id, store.blob_abspath(blob_rel)),
            media_type="application/octet-stream",
            headers={
                "X-Version": str(version),
                "X-Content-SHA256": sha,
                "Content-Length": str(size),
            },
        )

    # -------------------------------------------------------------- uploads
    async def _spool_upload(request: Request) -> tuple[str, int, str]:
        sha_header = request.headers.get("x-content-sha256", "").lower().strip()
        len_header = request.headers.get("content-length")
        if not sha_header:
            raise InvalidPath("missing X-Content-SHA256 header")
        if len(sha_header) != 64:
            raise InvalidPath("X-Content-SHA256 must be 64 hex chars")
        try:
            expected_len = int(len_header) if len_header is not None else None
        except ValueError:
            raise InvalidPath("invalid Content-Length header")
        tmp_abs = store.new_tmp_path()
        digest = hashlib.sha256()
        actual_len = 0
        try:
            with open(tmp_abs, "wb") as fh:
                async for chunk in request.stream():
                    if not chunk:
                        continue
                    actual_len += len(chunk)
                    if expected_len is not None and actual_len > expected_len:
                        raise ChecksumMismatch(
                            "upload longer than declared Content-Length")
                    digest.update(chunk)
                    fh.write(chunk)
                fh.flush()
                os.fsync(fh.fileno())
        except BaseException:
            # Any failure while spooling (bad length, client disconnect,
            # disk error) must not leave a temp file behind.
            store.remove_tmp(tmp_abs)
            raise
        actual_sha = digest.hexdigest()
        if expected_len is not None and actual_len != expected_len:
            store.remove_tmp(tmp_abs)
            raise ChecksumMismatch(
                f"length mismatch: got {actual_len}, expected {expected_len}")
        if actual_sha != sha_header:
            store.remove_tmp(tmp_abs)
            raise ChecksumMismatch(
                f"sha256 mismatch: got {actual_sha}, expected {sha_header}")
        return tmp_abs, actual_len, actual_sha

    @app.put("/api/content")
    async def write_content(request: Request, path: str) -> dict[str, Any]:
        expected_version = _expected_version(request)
        tmp_abs, size, sha = await _spool_upload(request)
        try:
            return store.publish_path(path, expected_version, tmp_abs, size, sha)
        except BaseException:
            store.remove_tmp(tmp_abs)
            raise

    @app.put("/api/handles/{handle_id}/content")
    async def write_handle_content(request: Request, handle_id: str) -> dict[str, Any]:
        expected_version = _expected_version(request)
        tmp_abs, size, sha = await _spool_upload(request)
        try:
            return store.publish_handle(
                handle_id, expected_version, tmp_abs, size, sha)
        except BaseException:
            store.remove_tmp(tmp_abs)
            raise

    return app


def _expected_version(request: Request) -> int:
    raw = request.headers.get("x-expected-version")
    if raw is None:
        raise InvalidPath("missing X-Expected-Version header")
    try:
        value = int(raw)
    except ValueError:
        raise InvalidPath("X-Expected-Version must be an integer")
    if value < 1:
        raise InvalidPath("X-Expected-Version must be >= 1")
    return value


def create_app_from_env() -> FastAPI:
    workspace = os.environ.get("WORKSPACE_ROOT", "./workspace-data")
    return create_app(workspace)


# No module-level app: constructing one would create a workspace directory as
# an import side effect. Run uvicorn with --factory on create_app_from_env,
# or call create_app(path) directly (tests do the latter).
