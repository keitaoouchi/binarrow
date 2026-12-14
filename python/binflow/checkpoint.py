from __future__ import annotations

from contextlib import closing, suppress
import errno
import os
from os import PathLike
from pathlib import Path
import sqlite3
import stat
import struct
import tempfile
import zlib

from ._types import CheckpointError

_SQLITE_MAGIC = b"SQLite format 3\x00"
_SQLITE_HEADER_LEN = 100
_SQLITE_TABLE = "checkpoints"
_SQLITE_META_TABLE = "checkpoint_checksums"

_FILE_MAGIC = b"BFFS1"
_FILE_HEADER_STRUCT = struct.Struct(">5sI")
_FILE_CRC_STRUCT = struct.Struct(">I")
_MAX_U32 = 0xFFFFFFFF


def _coerce_path(path: str | PathLike[str]) -> Path:
    raw = os.fspath(path)
    if not isinstance(raw, str):
        raise TypeError("path must be a str or PathLike[str]")
    if not raw:
        raise ValueError("path must not be empty")
    return Path(raw)


def _validate_checkpoint_bytes(checkpoint: bytes) -> bytes:
    if not isinstance(checkpoint, bytes):
        raise TypeError("checkpoint must be bytes")
    if not checkpoint:
        raise CheckpointError("checkpoint must not be empty")
    return checkpoint


def _sqlite_crc32(key: str, token: bytes) -> int:
    key_bytes = key.encode("utf-8")
    crc = zlib.crc32(struct.pack(">I", len(key_bytes)))
    crc = zlib.crc32(key_bytes, crc)
    crc = zlib.crc32(struct.pack(">I", len(token)), crc)
    return zlib.crc32(token, crc) & _MAX_U32


def _decode_file_frame(raw: bytes, path: Path) -> bytes:
    min_size = _FILE_HEADER_STRUCT.size + 1 + _FILE_CRC_STRUCT.size
    if len(raw) < min_size:
        raise CheckpointError(f"checkpoint file is empty or truncated: {path}")

    magic, length = _FILE_HEADER_STRUCT.unpack_from(raw, 0)
    if magic != _FILE_MAGIC:
        raise CheckpointError(f"invalid checkpoint file magic in {path}")
    if length == 0:
        raise CheckpointError(f"checkpoint payload length must be positive in {path}")

    payload_end = _FILE_HEADER_STRUCT.size + length
    expected_total = payload_end + _FILE_CRC_STRUCT.size
    if len(raw) != expected_total:
        raise CheckpointError(
            f"checkpoint length mismatch in {path}: expected {expected_total} bytes, got {len(raw)}"
        )

    (stored_crc,) = _FILE_CRC_STRUCT.unpack_from(raw, payload_end)
    actual_crc = zlib.crc32(memoryview(raw)[:payload_end]) & _MAX_U32
    if stored_crc != actual_crc:
        raise CheckpointError(f"checkpoint CRC32 mismatch in {path}")

    return raw[_FILE_HEADER_STRUCT.size : payload_end]


def _fsync_directory(directory: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        dir_fd = os.open(directory, flags)
    except OSError as exc:
        if exc.errno in (
            errno.EACCES,
            errno.EINVAL,
            errno.EISDIR,
            errno.ENOTSUP,
            errno.EOPNOTSUPP,
            errno.EPERM,
        ):
            return
        raise
    try:
        os.fsync(dir_fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.EBADF, errno.ENOTSUP, errno.EOPNOTSUPP):
            raise
    finally:
        os.close(dir_fd)


class SQLiteStore:
    """SQLite-backed checkpoint store keyed by subscription name.

    Single-writer contract: callers must ensure at most one writer instance or
    process updates a given ``(path, key)`` checkpoint at a time. Concurrent
    multi-writer coordination (such as leases or fencing tokens) is the
    caller's responsibility.
    """

    def __init__(self, path: str | PathLike[str], *, key: str) -> None:
        self._path = _coerce_path(path)
        if not isinstance(key, str):
            raise TypeError("key must be a str")
        if not key:
            raise ValueError("key must not be empty")
        self._key = key

    def load(self) -> bytes | None:
        try:
            st = os.stat(self._path)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise CheckpointError(f"cannot stat checkpoint database {self._path}: {exc}") from exc

        if not stat.S_ISREG(st.st_mode):
            raise CheckpointError(f"checkpoint database path is not a regular file: {self._path}")

        if st.st_size == 0:
            # Allow recovery only when a rollback hot journal remains from an
            # interrupted initial database creation.
            if not Path(f"{self._path}-journal").exists():
                raise CheckpointError(f"checkpoint database file is empty: {self._path}")
        else:
            try:
                with open(self._path, "rb") as fh:
                    header = fh.read(_SQLITE_HEADER_LEN)
            except OSError as exc:
                raise CheckpointError(
                    f"cannot read checkpoint database {self._path}: {exc}"
                ) from exc
            if len(header) < _SQLITE_HEADER_LEN or not header.startswith(_SQLITE_MAGIC):
                raise CheckpointError(f"invalid SQLite checkpoint database header: {self._path}")

        try:
            with closing(sqlite3.connect(self._path, timeout=5.0, isolation_level=None)) as conn:
                qc_rows = conn.execute("PRAGMA quick_check").fetchall()
                if qc_rows != [("ok",)]:
                    raise CheckpointError(
                        f"SQLite integrity check failed for {self._path}: {qc_rows!r}"
                    )

                tables = {
                    row[0]
                    for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'table'"
                    ).fetchall()
                }
                if _SQLITE_TABLE not in tables:
                    if not tables:
                        return None
                    raise CheckpointError(
                        f"SQLite database {self._path} is missing {_SQLITE_TABLE!r} table"
                    )
                if _SQLITE_META_TABLE not in tables:
                    raise CheckpointError(
                        f"SQLite database {self._path} is missing {_SQLITE_META_TABLE!r} table"
                    )

                row = conn.execute(
                    f"SELECT token FROM {_SQLITE_TABLE} WHERE key = ?",
                    (self._key,),
                ).fetchone()
                crc_row = conn.execute(
                    f"SELECT crc32 FROM {_SQLITE_META_TABLE} WHERE key = ?",
                    (self._key,),
                ).fetchone()
        except CheckpointError:
            raise
        except sqlite3.Error as exc:
            raise CheckpointError(f"failed to load checkpoint from {self._path}: {exc}") from exc

        if row is None:
            if crc_row is not None:
                raise CheckpointError(
                    f"corrupt checkpoint metadata: orphaned checksum for key {self._key!r}"
                )
            return None

        token = row[0]
        if not isinstance(token, bytes) or not token:
            raise CheckpointError(
                f"stored checkpoint for key {self._key!r} must be non-empty bytes"
            )
        if crc_row is None:
            raise CheckpointError(
                f"corrupt checkpoint metadata: missing checksum for key {self._key!r}"
            )
        stored_crc = crc_row[0]
        if not isinstance(stored_crc, int) or isinstance(stored_crc, bool):
            raise CheckpointError(
                f"corrupt checkpoint checksum type for key {self._key!r}"
            )
        if stored_crc != _sqlite_crc32(self._key, token):
            raise CheckpointError(
                f"checkpoint checksum mismatch for key {self._key!r} in {self._path}"
            )
        return token

    def save(self, checkpoint: bytes, /) -> None:
        token = _validate_checkpoint_bytes(checkpoint)
        crc = _sqlite_crc32(self._key, token)
        conn: sqlite3.Connection | None = None
        in_tx = False
        try:
            conn = sqlite3.connect(self._path, timeout=5.0, isolation_level=None)
            conn.execute("PRAGMA journal_mode = DELETE")
            conn.execute("PRAGMA synchronous = FULL")
            conn.execute(
                f"CREATE TABLE IF NOT EXISTS {_SQLITE_TABLE} "
                "(key TEXT PRIMARY KEY, token BLOB NOT NULL)"
            )
            conn.execute(
                f"CREATE TABLE IF NOT EXISTS {_SQLITE_META_TABLE} "
                "(key TEXT PRIMARY KEY, crc32 INTEGER NOT NULL)"
            )
            conn.execute("BEGIN IMMEDIATE")
            in_tx = True
            conn.execute(
                f"INSERT INTO {_SQLITE_TABLE} (key, token) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET token = excluded.token",
                (self._key, token),
            )
            conn.execute(
                f"INSERT INTO {_SQLITE_META_TABLE} (key, crc32) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET crc32 = excluded.crc32",
                (self._key, crc),
            )
            conn.execute("COMMIT")
            in_tx = False
        except sqlite3.Error as exc:
            if conn is not None and in_tx:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
            raise CheckpointError(f"failed to save checkpoint to {self._path}: {exc}") from exc
        finally:
            if conn is not None:
                with suppress(sqlite3.Error):
                    conn.close()


class FileStore:
    """Atomic file-backed checkpoint store for a single subscription.

    Single-writer contract: callers must ensure at most one writer instance or
    process updates ``path`` at a time. Updates are written to a sibling
    temporary file, flushed and fsynced, atomically moved into place via
    ``os.replace``, and followed by fsyncing the parent directory.
    """

    def __init__(self, path: str | PathLike[str]) -> None:
        self._path = _coerce_path(path)

    def load(self) -> bytes | None:
        try:
            st = os.stat(self._path)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise CheckpointError(f"cannot stat checkpoint file {self._path}: {exc}") from exc

        if not stat.S_ISREG(st.st_mode):
            raise CheckpointError(f"checkpoint path is not a regular file: {self._path}")

        try:
            with open(self._path, "rb") as fh:
                raw = fh.read()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise CheckpointError(f"cannot read checkpoint file {self._path}: {exc}") from exc

        return _decode_file_frame(raw, self._path)

    def save(self, checkpoint: bytes, /) -> None:
        token = _validate_checkpoint_bytes(checkpoint)
        if len(token) > _MAX_U32:
            raise CheckpointError("checkpoint exceeds maximum u32 frame length")

        header = _FILE_HEADER_STRUCT.pack(_FILE_MAGIC, len(token))
        crc_val = zlib.crc32(token, zlib.crc32(header)) & _MAX_U32
        frame = header + token + _FILE_CRC_STRUCT.pack(crc_val)

        parent = self._path.parent
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb",
                dir=parent,
                prefix=f".{self._path.name[:64]}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                tmp_file.write(frame)
                tmp_file.flush()
                os.fsync(tmp_file.fileno())
            os.replace(tmp_path, self._path)
            tmp_path = None
            _fsync_directory(parent)
        except CheckpointError:
            raise
        except OSError as exc:
            raise CheckpointError(f"failed to save checkpoint file {self._path}: {exc}") from exc
        finally:
            if tmp_path is not None:
                with suppress(OSError):
                    os.unlink(tmp_path)


__all__ = ["FileStore", "SQLiteStore"]
