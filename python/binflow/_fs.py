from __future__ import annotations

from contextlib import suppress
import errno
import os
from os import PathLike
from pathlib import Path
import tempfile

_IGNORED_DIR_OPEN_ERRNOS = frozenset(
    {
        errno.EACCES,
        errno.EINVAL,
        errno.EISDIR,
        errno.ENOTSUP,
        errno.EOPNOTSUPP,
        errno.EPERM,
    }
)

_IGNORED_DIR_FSYNC_ERRNOS = frozenset(
    {
        errno.EINVAL,
        errno.EBADF,
        errno.ENOTSUP,
        errno.EOPNOTSUPP,
    }
)


def coerce_non_empty_path(path: str | PathLike[str], *, label: str = "path") -> Path:
    raw = os.fspath(path)
    if not isinstance(raw, str):
        raise TypeError(f"{label} must be a str or PathLike[str]")
    if not raw:
        raise ValueError(f"{label} must not be empty")
    return Path(raw)


def fsync_file(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_dir(directory: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        dir_fd = os.open(directory, flags)
    except OSError as exc:
        if exc.errno in _IGNORED_DIR_OPEN_ERRNOS:
            return
        raise
    try:
        os.fsync(dir_fd)
    except OSError as exc:
        if exc.errno not in _IGNORED_DIR_FSYNC_ERRNOS:
            raise
    finally:
        os.close(dir_fd)


def mkdir_p_and_fsync(directory: Path) -> None:
    missing: list[Path] = []
    cur = directory
    while not cur.exists():
        missing.append(cur)
        parent = cur.parent
        if parent == cur:
            break
        cur = parent

    if not missing:
        return

    existing_ancestor = missing[-1].parent
    for target in reversed(missing):
        target.mkdir(exist_ok=True)
    if existing_ancestor.exists():
        fsync_dir(existing_ancestor)
    for target in reversed(missing[:-1]):
        fsync_dir(target)


def atomic_write_bytes(target: Path, payload: bytes) -> None:
    parent = target.parent
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=parent,
            prefix=f".{target.name[:64]}.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)
            tmp_file.write(payload)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_path, target)
        tmp_path = None
        fsync_dir(parent)
    finally:
        if tmp_path is not None:
            with suppress(OSError):
                os.unlink(tmp_path)
