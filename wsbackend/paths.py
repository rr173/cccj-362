"""Logical client path handling.

Client paths are *logical* workspace-relative POSIX paths. Real server
filesystem paths are never accepted from or shown to clients.
"""

from .errors import InvalidPath

MAX_NAME_LEN = 255
MAX_PATH_DEPTH = 128


def split(path: str) -> list[str]:
    """Validate a client path and return its component list.

    Absolute and trailing-slash forms are normalised; "" and "." mean root.
    """
    if not isinstance(path, str):
        raise InvalidPath("path must be a string")
    if len(path) > 4096:
        raise InvalidPath("path too long")
    if "\x00" in path:
        raise InvalidPath("NUL byte in path")
    parts: list[str] = []
    for raw in path.split("/"):
        if raw in ("", "."):
            continue
        if raw == "..":
            raise InvalidPath("parent traversal '..' is not allowed")
        if len(raw) > MAX_NAME_LEN:
            raise InvalidPath(f"name too long: {raw[:32]!r}")
        parts.append(raw)
    if len(parts) > MAX_PATH_DEPTH:
        raise InvalidPath("path depth limit exceeded")
    return parts


def is_root(parts: list[str]) -> bool:
    return not parts
