"""Domain errors mapped to HTTP responses by the API layer."""


class WorkspaceError(Exception):
    status_code = 400
    code = "workspace_error"

    def __init__(self, message: str, status_code: int | None = None,
                 code: str | None = None, extra: dict | None = None):
        super().__init__(message)
        if status_code is not None:
            self.status_code = status_code
        if code is not None:
            self.code = code
        # Extra machine-readable fields merged into the JSON error response
        # (e.g. the draft's current revision for a merge conflict).
        self.extra = dict(extra or {})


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


class RevisionExpired(WorkspaceError):
    """The requested draft revision is no longer a usable edit base.

    The client must re-read the draft and retry from the current revision.
    """

    status_code = 410
    code = "revision_expired"


class PayloadTooLarge(WorkspaceError):
    """A draft (or the result of an edit) exceeds the configured byte limit."""

    status_code = 413
    code = "payload_too_large"


class InvalidEncoding(WorkspaceError):
    """The source file is not valid UTF-8 and cannot be opened as a draft."""

    status_code = 422
    code = "invalid_utf8"
