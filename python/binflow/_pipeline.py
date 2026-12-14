from __future__ import annotations

from ._stream import MySQL
from ._types import BatchPolicy, CheckpointStore, Sink, Start, Subscription


class Pipeline:
    def __init__(
        self,
        *,
        source: MySQL,
        subscription: Subscription,
        initial_start: Start,
        sink: Sink,
        checkpoint: CheckpointStore,
        policy: BatchPolicy = BatchPolicy(),
    ) -> None:
        self._source = source
        self._subscription = subscription
        self._initial_start = initial_start
        self._sink = sink
        self._checkpoint = checkpoint
        self._policy = policy

    def run(self) -> None:
        raise NotImplementedError("Pipeline.run is implemented in M4 (B15)")

    def stop(self) -> None:
        raise NotImplementedError("Pipeline.stop is implemented in M4 (B15)")
