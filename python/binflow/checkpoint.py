from __future__ import annotations

from os import PathLike


class SQLiteStore:
    def __init__(self, path: str | PathLike[str], *, key: str) -> None:
        self._path = path
        self._key = key

    def load(self) -> bytes | None:
        raise NotImplementedError("SQLiteStore is implemented in M4 (B13)")

    def save(self, checkpoint: bytes, /) -> None:
        raise NotImplementedError("SQLiteStore is implemented in M4 (B13)")


class FileStore:
    def __init__(self, path: str | PathLike[str]) -> None:
        self._path = path

    def load(self) -> bytes | None:
        raise NotImplementedError("FileStore is implemented in M4 (B13)")

    def save(self, checkpoint: bytes, /) -> None:
        raise NotImplementedError("FileStore is implemented in M4 (B13)")


__all__ = ["FileStore", "SQLiteStore"]
