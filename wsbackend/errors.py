"""Domain errors mapped to HTTP responses by the API layer."""


class WorkspaceError(Exception):
    status_code = 400
    code = "workspace_error"

    def __init__(self, message: str, status_code: int | None = None, code: str | None = None):
        super().__init__(message)
        if status_code is not None:
            self.status_code = status_code
        if code is not None:
            self.code = code


class NotFound(WorkspaceError):
    status_code = 404
    code = "not_found"


class Conflict(WorkspaceError):
    status_code = 409
    code = "conflict"


class ChecksumMismatch(WorkspaceError):
    status_code = 422
    code = "checksum_mismatch"


class InvalidPath(WorkspaceError):
    status_code = 400
    code = "invalid_path"


class InvalidRequest(WorkspaceError):
    """Malformed or incomplete request body (not a path problem)."""

    status_code = 400
    code = "invalid_request"


class InvalidCursor(WorkspaceError):
    """Malformed, unsigned or wrong-kind sync cursor."""

    status_code = 400
    code = "invalid_cursor"


class CursorExpired(WorkspaceError):
    """The cursor references sync history older than the retention window.

    The client must restart the subscription with an initial sync.
    """

    status_code = 410
    code = "cursor_expired"
