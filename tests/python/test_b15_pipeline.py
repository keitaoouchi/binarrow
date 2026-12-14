from __future__ import annotations

import threading
from collections.abc import Callable
from types import TracebackType
from typing import Any

import binarrow as bf
import pyarrow as pa
import pytest


def _make_cs(seq: int) -> bf.ChangeSet:
    tx = pa.RecordBatch.from_pydict(
        {
            "tx_key": pa.array([f"tx-{seq}".encode()], type=pa.binary()),
            "first_span": pa.array([0], type=pa.uint64()),
            "span_count": pa.array([0], type=pa.uint64()),
        }
    )
    sp = pa.RecordBatch.from_pydict(
        {
            "tx_index": pa.array([], type=pa.uint64()),
            "batch_id": pa.array([], type=pa.uint32()),
            "offset": pa.array([], type=pa.uint64()),
            "length": pa.array([], type=pa.uint64()),
        }
    )
    return bf.ChangeSet(
        batches=(),
        transactions=tx,
        spans=sp,
        ddl=None,
        next_checkpoint=f"tok-{seq}".encode(),
    )


class FakeStream:
    def __init__(
        self,
        trace: list[str],
        items: list[bf.ChangeSet | BaseException],
        *,
        block_forever_at_end: bool = False,
    ) -> None:
        self.trace = trace
        self.items = list(items)
        self.block_forever_at_end = block_forever_at_end
        self.closed = False
        self._close_event = threading.Event()
        self.next_entered = threading.Event()

    def __enter__(self) -> FakeStream:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def __iter__(self) -> FakeStream:
        return self

    def __next__(self) -> bf.ChangeSet:
        self.trace.append("next")
        if self.closed:
            raise StopIteration
        if self.items:
            nxt = self.items.pop(0)
            if isinstance(nxt, BaseException):
                raise nxt
            return nxt
        if self.block_forever_at_end:
            self.next_entered.set()
            self._close_event.wait(timeout=5.0)
            raise StopIteration
        raise StopIteration

    def close(self) -> None:
        self.closed = True
        self._close_event.set()
        if not self.trace or self.trace[-1] != "close":
            self.trace.append("close")


class FakeSource:
    def __init__(
        self,
        trace: list[str],
        stream_factory: Callable[[], FakeStream],
        open_exc: BaseException | None = None,
    ) -> None:
        self.trace = trace
        self.stream_factory = stream_factory
        self.open_exc = open_exc
        self.opened_with_starts: list[bf.Start] = []

    def open(
        self,
        subscription: bf.Subscription,
        *,
        start: bf.Start,
        policy: bf.BatchPolicy = bf.BatchPolicy(),
    ) -> FakeStream:
        self.trace.append("open")
        self.opened_with_starts.append(start)
        if self.open_exc is not None:
            raise self.open_exc
        return self.stream_factory()


class PositionalSink:
    def __init__(self, trace: list[str], *, fail_on_seq: int | None = None, on_write: Any = None) -> None:
        self.trace = trace
        self.fail_on_seq = fail_on_seq
        self.on_write = on_write
        self.written: list[bytes] = []

    def write(self, payload: bf.ChangeSet, /) -> None:
        self.trace.append("write")
        assert len(self.written) == len(
            [t for t in self.trace if t == "save"]
        ), "Pipeline must never prefetch or run a second write before save() finishes!"
        if self.on_write is not None:
            self.on_write(payload)
        if self.fail_on_seq is not None and payload.next_checkpoint == f"tok-{self.fail_on_seq}".encode():
            raise RuntimeError("boom in sink.write")
        self.written.append(payload.next_checkpoint)


class PositionalCheckpointStore:
    def __init__(
        self,
        trace: list[str],
        initial: bytes | None = None,
        *,
        load_exc: BaseException | None = None,
        fail_save_on: bytes | None = None,
    ) -> None:
        self.trace = trace
        self.saved_tokens: list[bytes] = [] if initial is None else [initial]
        self.load_exc = load_exc
        self.fail_save_on = fail_save_on

    def load(self) -> bytes | None:
        self.trace.append("load")
        if self.load_exc is not None:
            raise self.load_exc
        return self.saved_tokens[-1] if self.saved_tokens else None

    def save(self, tok: bytes, /) -> None:
        self.trace.append("save")
        if self.fail_save_on is not None and tok == self.fail_save_on:
            raise bf.CheckpointError("boom in checkpoint.save")
        self.saved_tokens.append(tok)


def test_b15_serial_order_initial_vs_resume_and_positional_args() -> None:
    sub = bf.Subscription(tables={"shop.orders": None})
    init_start = bf.FilePosition("mysql-bin.000001", 4)

    # 1. Store returns None -> uses initial_start, strict trace load -> open -> (next -> write -> save)* -> close.
    trace: list[str] = []
    cs1, cs2 = _make_cs(1), _make_cs(2)
    stream = FakeStream(trace, [cs1, cs2])
    src = FakeSource(trace, lambda: stream)
    sink = PositionalSink(trace)
    cp = PositionalCheckpointStore(trace, None)

    pipe = bf.Pipeline(
        source=src,  # type: ignore[arg-type]
        subscription=sub,
        initial_start=init_start,
        sink=sink,
        checkpoint=cp,
    )
    pipe.run()
    assert src.opened_with_starts == [init_start]
    assert trace == ["load", "open", "next", "write", "save", "next", "write", "save", "next", "close"]
    assert sink.written == [b"tok-1", b"tok-2"]
    assert cp.saved_tokens == [b"tok-1", b"tok-2"]

    # Calling run() twice on the same instance raises RuntimeError.
    with pytest.raises(RuntimeError):
        pipe.run()

    # 2. Store returns saved token -> resumes from token instead of initial_start.
    trace2: list[str] = []
    src2 = FakeSource(trace2, lambda: FakeStream(trace2, [_make_cs(3)]))
    cp2 = PositionalCheckpointStore(trace2, b"tok-2")
    bf.Pipeline(
        source=src2,  # type: ignore[arg-type]
        subscription=sub,
        initial_start=init_start,
        sink=PositionalSink(trace2),
        checkpoint=cp2,
    ).run()
    assert src2.opened_with_starts == [b"tok-2"]
    assert cp2.saved_tokens == [b"tok-2", b"tok-3"]


def test_b15_fault_injection_at_every_stage_no_prefetch_or_auto_save() -> None:
    sub = bf.Subscription(tables={"shop.orders": None})
    init_start = bf.FilePosition("mysql-bin.000001", 4)

    # 1. load() failure -> open never called.
    t1: list[str] = []
    src1 = FakeSource(t1, lambda: FakeStream(t1, [_make_cs(1)]))
    with pytest.raises(bf.CheckpointError, match="corrupt"):
        bf.Pipeline(
            source=src1,  # type: ignore[arg-type]
            subscription=sub,
            initial_start=init_start,
            sink=PositionalSink(t1),
            checkpoint=PositionalCheckpointStore(t1, load_exc=bf.CheckpointError("corrupt")),
        ).run()
    assert t1 == ["load"]

    # 2. open() failure -> next/write/save never called.
    t2: list[str] = []
    src2 = FakeSource(t2, lambda: FakeStream(t2, []), open_exc=bf.SourceError("down"))
    with pytest.raises(bf.SourceError, match="down"):
        bf.Pipeline(
            source=src2,  # type: ignore[arg-type]
            subscription=sub,
            initial_start=init_start,
            sink=PositionalSink(t2),
            checkpoint=PositionalCheckpointStore(t2),
        ).run()
    assert t2 == ["load", "open"]

    # 3. next() failure -> write/save not called, stream closed cleanly.
    t3: list[str] = []
    stream3 = FakeStream(t3, [_make_cs(1), bf.InvalidEvent("crc")])
    cp3 = PositionalCheckpointStore(t3)
    with pytest.raises(bf.InvalidEvent, match="crc"):
        bf.Pipeline(
            source=FakeSource(t3, lambda: stream3),  # type: ignore[arg-type]
            subscription=sub,
            initial_start=init_start,
            sink=PositionalSink(t3),
            checkpoint=cp3,
        ).run()
    assert t3 == ["load", "open", "next", "write", "save", "next", "close"]
    assert cp3.saved_tokens == [b"tok-1"]

    # 4. write() failure -> save NEVER called on failed item, no further next().
    t4: list[str] = []
    stream4 = FakeStream(t4, [_make_cs(1), _make_cs(2), _make_cs(3)])
    cp4 = PositionalCheckpointStore(t4)
    with pytest.raises(RuntimeError, match=r"boom in sink\.write"):
        bf.Pipeline(
            source=FakeSource(t4, lambda: stream4),  # type: ignore[arg-type]
            subscription=sub,
            initial_start=init_start,
            sink=PositionalSink(t4, fail_on_seq=2),
            checkpoint=cp4,
        ).run()
    assert t4 == ["load", "open", "next", "write", "save", "next", "write", "close"]
    assert cp4.saved_tokens == [b"tok-1"]

    # 5. save() failure -> next() never called again, exception propagates.
    t5: list[str] = []
    stream5 = FakeStream(t5, [_make_cs(1), _make_cs(2)])
    cp5 = PositionalCheckpointStore(t5, fail_save_on=b"tok-1")
    with pytest.raises(bf.CheckpointError, match=r"boom in checkpoint\.save"):
        bf.Pipeline(
            source=FakeSource(t5, lambda: stream5),  # type: ignore[arg-type]
            subscription=sub,
            initial_start=init_start,
            sink=PositionalSink(t5),
            checkpoint=cp5,
        ).run()
    assert t5 == ["load", "open", "next", "write", "save", "close"]
    assert cp5.saved_tokens == []


def test_b15_stop_semantics_idle_next_and_inflight_write() -> None:
    sub = bf.Subscription(tables={"shop.orders": None})
    init_start = bf.FilePosition("mysql-bin.000001", 4)

    # 1. stop() while blocked in next(stream) wakes stream and exits run() cleanly.
    t1: list[str] = []
    stream1 = FakeStream(t1, [_make_cs(1)], block_forever_at_end=True)
    cp1 = PositionalCheckpointStore(t1)
    pipe1 = bf.Pipeline(
        source=FakeSource(t1, lambda: stream1),  # type: ignore[arg-type]
        subscription=sub,
        initial_start=init_start,
        sink=PositionalSink(t1),
        checkpoint=cp1,
    )
    run_thread = threading.Thread(target=pipe1.run, daemon=True)
    run_thread.start()
    assert stream1.next_entered.wait(timeout=2.0)
    pipe1.stop()
    pipe1.stop()  # idempotent
    run_thread.join(timeout=2.0)
    assert not run_thread.is_alive()
    assert cp1.saved_tokens == [b"tok-1"]
    assert stream1.closed

    # 2. stop() called DURING sink.write(changes): save() MUST finish before run() returns!
    t2: list[str] = []
    stream2 = FakeStream(t2, [_make_cs(1), _make_cs(2)])
    cp2 = PositionalCheckpointStore(t2)
    holder: dict[str, bf.Pipeline] = {}

    def _stop_during_write(cs: bf.ChangeSet) -> None:
        if cs.next_checkpoint == b"tok-1":
            holder["p"].stop()

    pipe2 = bf.Pipeline(
        source=FakeSource(t2, lambda: stream2),  # type: ignore[arg-type]
        subscription=sub,
        initial_start=init_start,
        sink=PositionalSink(t2, on_write=_stop_during_write),
        checkpoint=cp2,
    )
    holder["p"] = pipe2
    pipe2.run()
    assert t2 == ["load", "open", "next", "write", "save", "close"]
    assert cp2.saved_tokens == [b"tok-1"]

    # 3. stop() DURING sink.write() when write() FAILS: save() NOT called and exception propagates!
    t3: list[str] = []
    stream3 = FakeStream(t3, [_make_cs(1), _make_cs(2)])
    cp3 = PositionalCheckpointStore(t3)
    holder3: dict[str, bf.Pipeline] = {}

    def _stop_then_fail_write(_cs: bf.ChangeSet) -> None:
        holder3["p"].stop()

    pipe3 = bf.Pipeline(
        source=FakeSource(t3, lambda: stream3),  # type: ignore[arg-type]
        subscription=sub,
        initial_start=init_start,
        sink=PositionalSink(t3, fail_on_seq=1, on_write=_stop_then_fail_write),
        checkpoint=cp3,
    )
    holder3["p"] = pipe3
    with pytest.raises(RuntimeError, match=r"boom in sink\.write"):
        pipe3.run()
    assert cp3.saved_tokens == []

    # 4. stop() before run() -> no-op, run() cannot be reused.
    t4: list[str] = []
    pipe4 = bf.Pipeline(
        source=FakeSource(t4, lambda: FakeStream(t4, [_make_cs(1)])),  # type: ignore[arg-type]
        subscription=sub,
        initial_start=init_start,
        sink=PositionalSink(t4),
        checkpoint=PositionalCheckpointStore(t4),
    )
    pipe4.stop()
    pipe4.run()
    assert t4 == []
    with pytest.raises(RuntimeError):
        pipe4.run()


def test_b15_rejects_empty_initial_start_bytes() -> None:
    sub = bf.Subscription(tables={"shop.orders": None})
    trace: list[str] = []
    with pytest.raises(bf.CheckpointError, match="empty"):
        bf.Pipeline(
            source=FakeSource(trace, lambda: FakeStream(trace, [])),  # type: ignore[arg-type]
            subscription=sub,
            initial_start=b"",
            sink=PositionalSink(trace),
            checkpoint=PositionalCheckpointStore(trace),
        )
