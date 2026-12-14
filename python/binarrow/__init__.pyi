from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from types import TracebackType
from typing import Literal, Protocol, TypeAlias
from pyarrow import RecordBatch

@dataclass(frozen=True, slots=True)
class FilePosition:
    filename: str
    position: Literal[4] = 4

Start: TypeAlias = FilePosition | bytes

@dataclass(frozen=True, slots=True, kw_only=True)
class BatchPolicy:
    target_rows: int = 8192
    target_bytes: int = 8388608
    target_transactions: int = 1024
    linger_ms: int = 100
    max_event_bytes: int = 67108864
    max_builder_bytes: int = 268435456

class Subscription:
    def __init__(self, *, tables: Mapping[str, list[str] | tuple[str, ...] | None]) -> None: ...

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

class Stream(Iterator[ChangeSet]):
    def __enter__(self) -> Stream: ...
    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None) -> None: ...
    def __iter__(self) -> Stream: ...
    def __next__(self) -> ChangeSet: ...
    def close(self) -> None: ...

class MySQL:
    def __init__(self, *, dsn: str, server_id: int, log_epoch: str, tls_ca: str | None = None) -> None: ...
    def open(self, subscription: Subscription, *, start: Start, policy: BatchPolicy = ...) -> Stream: ...

class Pipeline:
    def __init__(self, *, source: MySQL, subscription: Subscription, initial_start: Start, sink: Sink, checkpoint: CheckpointStore, policy: BatchPolicy = ...) -> None: ...
    def run(self) -> None: ...
    def stop(self) -> None: ...

class BinarrowError(Exception): ...
class SourceError(BinarrowError): ...
class CheckpointError(BinarrowError): ...
class SchemaMismatch(BinarrowError): ...
class UnsupportedEvent(BinarrowError): ...
class InvalidEvent(BinarrowError): ...
class TransactionTooLarge(BinarrowError): ...
class BatchBudgetExceeded(BinarrowError): ...
