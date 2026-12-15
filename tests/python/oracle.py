"""Reference validator that unpacks public ChangeSet objects into logical commit sequences."""

from __future__ import annotations

from typing import Any, Protocol

import pyarrow as pa


class _DdlShape(Protocol):
    @property
    def database(self) -> str | None: ...
    @property
    def sql(self) -> bytes: ...
    @property
    def charset_id(self) -> int: ...
    @property
    def filename(self) -> str: ...
    @property
    def end_position(self) -> int: ...


class _TableBatchShape(Protocol):
    @property
    def database(self) -> str: ...
    @property
    def table(self) -> str: ...
    @property
    def data(self) -> pa.RecordBatch: ...


class _ChangeSetShape(Protocol):
    @property
    def batches(self) -> tuple[_TableBatchShape, ...]: ...
    @property
    def transactions(self) -> pa.RecordBatch: ...
    @property
    def spans(self) -> pa.RecordBatch: ...
    @property
    def ddl(self) -> _DdlShape | None: ...
    @property
    def next_checkpoint(self) -> bytes: ...


TX = pa.schema(
    [
        pa.field(name, dtype, nullable=False)
        for name, dtype in [
            ("tx_key", pa.binary()),
            ("first_span", pa.uint64()),
            ("span_count", pa.uint64()),
        ]
    ]
)

SP = pa.schema(
    [
        pa.field(name, dtype, nullable=False)
        for name, dtype in [
            ("tx_index", pa.uint64()),
            ("batch_id", pa.uint32()),
            ("offset", pa.uint64()),
            ("length", pa.uint64()),
        ]
    ]
)


def require(ok: bool, reason: str) -> None:
    if not ok:
        raise AssertionError(reason)


def unpack(c: _ChangeSetShape) -> list[Any]:
    require(isinstance(c.next_checkpoint, bytes) and bool(c.next_checkpoint), "checkpoint")
    for data, schema in ((c.transactions, TX), (c.spans, SP)):
        data.validate(full=True)
        require(data.schema.equals(schema) and not any(col.null_count for col in data.columns), "index schema")

    tx: list[dict[str, Any]] = c.transactions.to_pylist()
    spans: list[dict[str, Any]] = c.spans.to_pylist()
    if c.ddl is not None:
        require(not tx and not spans and not c.batches, "mixed DDL")
        return [("ddl", c.ddl.database, c.ddl.sql, c.ddl.charset_id, c.ddl.filename, c.ddl.end_position)]

    require(bool(tx) and len({t["tx_key"] for t in tx}) == len(tx), "missing or duplicate tx")
    seen: set[tuple[int, int]] = set()
    rows: list[list[dict[str, Any]]] = []
    for batch in c.batches:
        d = batch.data
        d.validate(full=True)
        require(d.num_rows > 0 and d.schema.names == ["op", "before", "after"], "empty batch or columns")
        op, before_field, after_field = d.schema
        require(op.type == pa.uint8() and not op.nullable and not d.column(0).null_count, "op")
        require(
            before_field.nullable
            and after_field.nullable
            and bool(pa.types.is_struct(before_field.type))
            and before_field.type == after_field.type,
            "image type",
        )
        rows.append(d.to_pylist())

    answer: list[Any] = []
    cur = 0
    for i, t in enumerate(tx):
        require(bool(t["tx_key"]) and t["first_span"] == cur, "tx index")
        end = cur + int(t["span_count"])
        require(end <= len(spans), "span bounds")
        values: list[tuple[str, str, int, dict[str, Any] | None, dict[str, Any] | None]] = []
        for s in spans[cur:end]:
            j = int(s["batch_id"])
            o = int(s["offset"])
            n = int(s["length"])
            require(s["tx_index"] == i and j < len(rows) and n > 0 and o + n <= len(rows[j]), "invalid span")
            batch = c.batches[j]
            for k in range(o, o + n):
                require((j, k) not in seen, "overlapping span")
                seen.add((j, k))
                row = rows[j][k]
                op_val: int = row["op"]
                b: dict[str, Any] | None = row["before"]
                a: dict[str, Any] | None = row["after"]
                expected_images = (b is not None, a is not None)
                require(
                    {1: (False, True), 2: (True, True), 3: (True, False)}.get(op_val) == expected_images,
                    "image validity",
                )
                values.append((batch.database, batch.table, op_val, b, a))
        answer.append((t["tx_key"], values))
        cur = end

    require(cur == len(spans) and len(seen) == sum(map(len, rows)), "orphan data")
    return answer
