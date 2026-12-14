from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal, Protocol, TypeAlias

from pyarrow import RecordBatch


class BinarrowError(Exception):
    """Base error for all binarrow failures."""


class SourceError(BinarrowError):
    """MySQL connection, replication protocol, or log availability failure."""


class CheckpointError(BinarrowError):
    """Corrupt, incompatible, expired, or unreadable checkpoint."""


class SchemaMismatch(BinarrowError):
    """Subscription projection or schema incompatibility with TableMap."""


class UnsupportedEvent(BinarrowError):
    """Unsupported binlog event, compression, row image, type, or oversized event."""


class InvalidEvent(BinarrowError):
    """Malformed binlog header, CRC mismatch, truncation, or protocol violation."""


class TransactionTooLarge(BinarrowError):
    """A single transaction exceeds max_builder_bytes."""


class BatchBudgetExceeded(BinarrowError):
    """Accumulating another transaction would exceed max_builder_bytes."""


@dataclass(frozen=True, slots=True)
class FilePosition:
    filename: str
    position: Literal[4] = 4

    def __post_init__(self) -> None:
        if not isinstance(self.filename, str) or not self.filename or "/" in self.filename or "\\" in self.filename:
            raise ValueError("FilePosition.filename must be a non-empty binlog file basename")
        if self.position != 4:
            raise ValueError("FilePosition.position must be 4")


Start: TypeAlias = FilePosition | bytes


@dataclass(frozen=True, slots=True, kw_only=True)
class BatchPolicy:
    target_rows: int = 8192
    target_bytes: int = 8388608
    target_transactions: int = 1024
    linger_ms: int = 100
    max_event_bytes: int = 67108864
    max_builder_bytes: int = 268435456

    def __post_init__(self) -> None:
        if self.target_rows < 1:
            raise ValueError("target_rows must be >= 1")
        if self.target_bytes < 1:
            raise ValueError("target_bytes must be >= 1")
        if self.target_transactions < 1:
            raise ValueError("target_transactions must be >= 1")
        if self.linger_ms < 0:
            raise ValueError("linger_ms must be >= 0")
        if self.max_event_bytes < 19:
            raise ValueError("max_event_bytes must be >= 19")
        if self.max_builder_bytes < 1:
            raise ValueError("max_builder_bytes must be >= 1")


class Subscription:
    __slots__ = ("_tables",)

    def __init__(self, *, tables: Mapping[str, list[str] | tuple[str, ...] | None]) -> None:
        if not isinstance(tables, Mapping) or not tables:
            raise ValueError("Subscription.tables must be a non-empty mapping")
        copied: dict[str, tuple[str, ...] | None] = {}
        for raw_name, raw_cols in tables.items():
            if not isinstance(raw_name, str):
                raise TypeError("table key must be a str")
            parts = raw_name.split(".")
            if len(parts) != 2 or not parts[0] or not parts[1]:
                raise ValueError(f"table key must be 'database.table' without extra dots: {raw_name!r}")
            if raw_cols is None:
                copied[raw_name] = None
            elif isinstance(raw_cols, (list, tuple)):
                if len(raw_cols) == 0:
                    raise ValueError(f"projected column list for {raw_name!r} must not be empty")
                cols_tuple: list[str] = []
                seen: set[str] = set()
                for col in raw_cols:
                    if not isinstance(col, str):
                        raise TypeError(f"column name in {raw_name!r} must be str")
                    if not col:
                        raise ValueError(f"column name in {raw_name!r} must not be empty")
                    if col in seen:
                        raise ValueError(f"duplicate column {col!r} in {raw_name!r}")
                    seen.add(col)
                    cols_tuple.append(col)
                copied[raw_name] = tuple(cols_tuple)
            else:
                raise TypeError(f"columns for {raw_name!r} must be list[str], tuple[str, ...], or None")
        self._tables: dict[str, tuple[str, ...] | None] = copied

    @property
    def tables(self) -> dict[str, tuple[str, ...] | None]:
        return dict(self._tables)


@dataclass(frozen=True, slots=True)
class TableBatch:
    database: str
    table: str
    schema_id: bytes
    primary_key: tuple[str, ...]
    data: RecordBatch


@dataclass(frozen=True, slots=True)
class DDL:
    database: str | None
    sql: bytes
    charset_id: int
    filename: str
    end_position: int


@dataclass(frozen=True, slots=True)
class ChangeSet:
    batches: tuple[TableBatch, ...]
    transactions: RecordBatch
    spans: RecordBatch
    ddl: DDL | None
    next_checkpoint: bytes


class Sink(Protocol):
    def write(self, changes: ChangeSet, /) -> None: ...


class CheckpointStore(Protocol):
    def load(self) -> bytes | None: ...
    def save(self, checkpoint: bytes, /) -> None: ...
