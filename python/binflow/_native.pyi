from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from ._types import BatchPolicy, ChangeSet

class _NativeStream:
    def next_changeset(self) -> ChangeSet | None: ...
    def close(self) -> None: ...

def _native_version() -> str: ...

def _open_mysql_stream(
    dsn: str,
    server_id: int,
    log_epoch: str,
    tls_ca: str | None,
    tables: Mapping[str, Sequence[str] | None],
    start_filename: str | None,
    start_position: int | None,
    start_token: bytes | None,
    policy: BatchPolicy | None = None,
) -> _NativeStream: ...

def _test_read_file(*args: Any, **kwargs: Any) -> Any: ...
def _test_read_file_with_addrs(*args: Any, **kwargs: Any) -> Any: ...
def _test_read_files_tracker(*args: Any, **kwargs: Any) -> Any: ...
