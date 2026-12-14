from __future__ import annotations

from os import PathLike

from ._types import ChangeSet


class ParquetSink:
    def __init__(self, directory: str | PathLike[str]) -> None:
        self._directory = directory

    def write(self, changes: ChangeSet, /) -> None:
        raise NotImplementedError("ParquetSink is implemented in M4 (B14)")


__all__ = ["ParquetSink"]
