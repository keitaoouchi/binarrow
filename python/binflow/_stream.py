from __future__ import annotations

from collections.abc import Iterator
from types import TracebackType

from . import _native
from ._types import BatchPolicy, ChangeSet, FilePosition, Start, Subscription


class Stream(Iterator[ChangeSet]):
    """Synchronous single-consumer stream of committed MySQL binlog `ChangeSet`s."""

    __slots__ = ("_inner",)

    def __init__(self, inner: _native._NativeStream) -> None:
        self._inner = inner

    def __enter__(self) -> Stream:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def __iter__(self) -> Stream:
        return self

    def __next__(self) -> ChangeSet:
        item = self._inner.next_changeset()
        if item is None:
            raise StopIteration
        return item

    def close(self) -> None:
        self._inner.close()


class MySQL:
    """MySQL 8.0 / 8.4 replication source factory."""

    def __init__(
        self,
        *,
        dsn: str,
        server_id: int,
        log_epoch: str,
        tls_ca: str | None = None,
    ) -> None:
        if not isinstance(dsn, str) or not dsn:
            raise ValueError("dsn must be a non-empty string")
        if (
            not isinstance(server_id, int)
            or isinstance(server_id, bool)
            or not (1 <= server_id <= 0xFFFFFFFF)
        ):
            raise ValueError("server_id must be a positive 32-bit integer")
        if not isinstance(log_epoch, str) or not log_epoch:
            raise ValueError("log_epoch must be a non-empty string")
        if tls_ca is not None and (not isinstance(tls_ca, str) or not tls_ca):
            raise ValueError("tls_ca must be a non-empty file path string or None")
        self._dsn = dsn
        self._server_id = server_id
        self._log_epoch = log_epoch
        self._tls_ca = tls_ca

    def open(
        self,
        subscription: Subscription,
        *,
        start: Start,
        policy: BatchPolicy = BatchPolicy(),
    ) -> Stream:
        if not isinstance(subscription, Subscription):
            raise TypeError("subscription must be a binflow.Subscription")
        if not isinstance(policy, BatchPolicy):
            raise TypeError("policy must be a binflow.BatchPolicy")
        if isinstance(start, FilePosition):
            inner = _native._open_mysql_stream(
                self._dsn,
                self._server_id,
                self._log_epoch,
                self._tls_ca,
                subscription.tables,
                start.filename,
                start.position,
                None,
                policy,
            )
        elif isinstance(start, bytes):
            inner = _native._open_mysql_stream(
                self._dsn,
                self._server_id,
                self._log_epoch,
                self._tls_ca,
                subscription.tables,
                None,
                None,
                start,
                policy,
            )
        else:
            raise TypeError("start must be a FilePosition or checkpoint bytes")
        return Stream(inner)
