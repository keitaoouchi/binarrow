from __future__ import annotations

from collections.abc import Iterator
from types import TracebackType

from ._types import BatchPolicy, ChangeSet, Start, Subscription


class Stream(Iterator[ChangeSet]):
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
        raise NotImplementedError("Stream is implemented in M3 (B12)")

    def close(self) -> None:
        pass


class MySQL:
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
        if not isinstance(server_id, int) or isinstance(server_id, bool) or not (1 <= server_id <= 0xFFFFFFFF):
            raise ValueError("server_id must be a positive 32-bit integer")
        if not isinstance(log_epoch, str) or not log_epoch:
            raise ValueError("log_epoch must be a non-empty string")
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
        raise NotImplementedError("MySQL.open is implemented in M3 (B12)")
