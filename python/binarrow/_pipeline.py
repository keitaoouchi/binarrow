from __future__ import annotations

import threading
from types import TracebackType
from typing import Protocol

from ._types import BatchPolicy, ChangeSet, CheckpointError, CheckpointStore, FilePosition, Sink, Start, Subscription


class _Stream(Protocol):
    def __enter__(self) -> _Stream: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...
    def __next__(self) -> ChangeSet: ...
    def close(self) -> None: ...


class _Source(Protocol):
    def open(
        self,
        subscription: Subscription,
        *,
        start: Start,
        policy: BatchPolicy = ...,
    ) -> _Stream: ...


class Pipeline:
    """Single-use serial runner connecting MySQL CDC `Stream` -> `Sink.write` -> `CheckpointStore.save`."""

    def __init__(
        self,
        *,
        source: _Source,
        subscription: Subscription,
        initial_start: Start,
        sink: Sink,
        checkpoint: CheckpointStore,
        policy: BatchPolicy = BatchPolicy(),
    ) -> None:
        if not callable(getattr(source, "open", None)):
            raise TypeError("source must provide an open() method")
        if not isinstance(subscription, Subscription):
            raise TypeError("subscription must be a binarrow.Subscription")
        if isinstance(initial_start, bytes):
            if not initial_start:
                raise CheckpointError("initial_start checkpoint token must not be empty")
        elif not isinstance(initial_start, FilePosition):
            raise TypeError("initial_start must be a FilePosition or checkpoint bytes")
        if not callable(getattr(sink, "write", None)):
            raise TypeError("sink must provide a write(changes) method")
        if not callable(getattr(checkpoint, "load", None)) or not callable(
            getattr(checkpoint, "save", None)
        ):
            raise TypeError("checkpoint must provide load() and save(token) methods")
        if not isinstance(policy, BatchPolicy):
            raise TypeError("policy must be a binarrow.BatchPolicy")

        self._source = source
        self._subscription = subscription
        self._initial_start = initial_start
        self._sink = sink
        self._checkpoint = checkpoint
        self._policy = policy

        self._lock = threading.Lock()
        self._started = False
        self._stop_requested = False
        self._in_next = False
        self._active_stream: _Stream | None = None

    def run(self) -> None:
        with self._lock:
            if self._started:
                raise RuntimeError("Pipeline.run() cannot be called more than once per instance")
            self._started = True
            if self._stop_requested:
                return

        saved = self._checkpoint.load()
        if saved is not None:
            if not isinstance(saved, bytes) or len(saved) == 0:
                raise CheckpointError(
                    "CheckpointStore.load() must return None or non-empty checkpoint bytes"
                )
            start: Start = saved
        else:
            start = self._initial_start

        with self._lock:
            if self._stop_requested:
                return

        with self._source.open(self._subscription, start=start, policy=self._policy) as stream:
            with self._lock:
                self._active_stream = stream
                should_stop_now = self._stop_requested
            if should_stop_now:
                stream.close()
                return

            try:
                while True:
                    with self._lock:
                        if self._stop_requested:
                            break
                        self._in_next = True
                    try:
                        changes = next(stream)
                    except StopIteration:
                        with self._lock:
                            self._in_next = False
                        break
                    except BaseException:
                        with self._lock:
                            self._in_next = False
                        raise

                    with self._lock:
                        self._in_next = False
                        if self._stop_requested:
                            break

                    # Strict serial write -> save; positional arguments only.
                    self._sink.write(changes)
                    self._checkpoint.save(changes.next_checkpoint)
            finally:
                with self._lock:
                    self._active_stream = None

    def stop(self) -> None:
        stream_to_close: _Stream | None = None
        with self._lock:
            self._stop_requested = True
            if self._in_next and self._active_stream is not None:
                stream_to_close = self._active_stream
        if stream_to_close is not None:
            stream_to_close.close()
