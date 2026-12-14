from __future__ import annotations

import base64
import glob
import importlib
import importlib.util
import json
import os
import pathlib
from collections.abc import Callable
from os import PathLike
from typing import Any, Protocol, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import binflow.sinks as _sinks_mod
from binflow._types import DDL, ChangeSet, TableBatch
from binflow.sinks import ParquetSink

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
ORACLE_PATH = REPO_ROOT / "docs" / "binflow-handoff" / "validation" / "oracle.py"

_TX_FIELDS: list[pa.Field[Any]] = [
    pa.field("tx_key", pa.binary(), nullable=False),
    pa.field("first_span", pa.uint64(), nullable=False),
    pa.field("span_count", pa.uint64(), nullable=False),
]
_TX_SCHEMA = pa.schema(_TX_FIELDS)

_SP_FIELDS: list[pa.Field[Any]] = [
    pa.field("tx_index", pa.uint64(), nullable=False),
    pa.field("batch_id", pa.uint32(), nullable=False),
    pa.field("offset", pa.uint64(), nullable=False),
    pa.field("length", pa.uint64(), nullable=False),
]
_SP_SCHEMA = pa.schema(_SP_FIELDS)


class _OracleModule(Protocol):
    def unpack(self, c: ChangeSet) -> list[Any]: ...


class _NativeModule(Protocol):
    def _test_read_file(
        self,
        path: str,
        filename: str,
        start_position: int,
        source_uuid: bytes,
        log_epoch: str,
        tables: dict[str, list[str] | tuple[str, ...] | None],
        max_event_bytes: int = ...,
    ) -> ChangeSet | None: ...


class _LogicalRowLike(Protocol):
    tx_key: bytes
    tx_row_ordinal: int
    database: str
    table: str
    op: int
    before: dict[str, Any] | None
    after: dict[str, Any] | None


class _LogicalDDLLike(Protocol):
    database: str | None
    sql: bytes
    charset_id: int
    filename: str
    end_position: int


def _load_oracle() -> _OracleModule:
    spec = importlib.util.spec_from_file_location("binflow_test_oracle", ORACLE_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return cast(_OracleModule, module)


ORACLE = _load_oracle()
NATIVE = cast(_NativeModule, importlib.import_module("binflow._native"))
READ_MANIFEST_HISTORY = cast(
    Callable[[str | PathLike[str]], list[dict[str, Any]]],
    getattr(_sinks_mod, "read_manifest_history"),
)
ITER_COMMITTED_CHANGESETS = cast(
    Callable[[str | PathLike[str]], list[ChangeSet]],
    getattr(_sinks_mod, "iter_committed_changesets"),
)
RECONSTRUCT_LOGICAL_STREAM = cast(
    Callable[..., list[_LogicalRowLike | _LogicalDDLLike]],
    getattr(_sinks_mod, "reconstruct_logical_stream"),
)
EXPAND_LOGICAL_STREAM = cast(
    Callable[..., list[_LogicalRowLike | _LogicalDDLLike]],
    getattr(_sinks_mod, "expand_logical_stream"),
)
LOGICAL_ROW_CLS = cast(type[Any], getattr(_sinks_mod, "LogicalRow"))
LOGICAL_DDL_CLS = cast(type[Any], getattr(_sinks_mod, "LogicalDDL"))


def _make_record_batch(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.RecordBatch:
    if not rows:
        return pa.RecordBatch.from_arrays([pa.array([], type=f.type) for f in schema], schema=schema)
    return pa.RecordBatch.from_pylist(rows, schema=schema)


def _orders_schema() -> pa.Schema:
    img = pa.struct(
        [
            pa.field("id", pa.uint64(), nullable=False),
            pa.field("i8", pa.int8(), nullable=True),
            pa.field("u8", pa.uint8(), nullable=False),
            pa.field("i64", pa.int64(), nullable=True),
            pa.field("bin", pa.binary(), nullable=True),
            pa.field("status", pa.string(), nullable=True),
        ]
    )
    fields: list[pa.Field[Any]] = [
        pa.field("op", pa.uint8(), nullable=False),
        pa.field("before", img, nullable=True),
        pa.field("after", img, nullable=True),
    ]
    return pa.schema(fields)


def _items_schema() -> pa.Schema:
    img = pa.struct(
        [
            pa.field("order_id", pa.uint32(), nullable=False),
            pa.field("line_no", pa.uint16(), nullable=False),
            pa.field("note", pa.string(), nullable=True),
        ]
    )
    fields: list[pa.Field[Any]] = [
        pa.field("op", pa.uint8(), nullable=False),
        pa.field("before", img, nullable=True),
        pa.field("after", img, nullable=True),
    ]
    return pa.schema(fields)


def _build_multitable_changeset(*, cp_suffix: bytes = b"1") -> ChangeSet:
    orders_schema = _orders_schema()
    items_schema = _items_schema()

    orders_rows: list[dict[str, Any]] = [
        {
            "op": 1,
            "before": None,
            "after": {
                "id": 2**64 - 1,
                "i8": -128,
                "u8": 255,
                "i64": -(2**63),
                "bin": b"\x00\x01\xff",
                "status": "東京🍣",
            },
        },
        {
            "op": 2,
            "before": {
                "id": 7,
                "i8": None,
                "u8": 1,
                "i64": 100,
                "bin": b"",
                "status": "pending",
            },
            "after": {
                "id": 8,
                "i8": 127,
                "u8": 2,
                "i64": None,
                "bin": None,
                "status": None,
            },
        },
        {
            "op": 3,
            "before": {
                "id": 9,
                "i8": 0,
                "u8": 0,
                "i64": 0,
                "bin": b"del",
                "status": "",
            },
            "after": None,
        },
    ]
    items_rows: list[dict[str, Any]] = [
        {
            "op": 1,
            "before": None,
            "after": {"order_id": 7, "line_no": 1, "note": "first item"},
        }
    ]

    batches = (
        TableBatch(
            database="shop",
            table="orders",
            schema_id=b"\x11" * 32,
            primary_key=("id",),
            data=_make_record_batch(orders_rows, orders_schema),
        ),
        TableBatch(
            database="shop",
            table="order_items",
            schema_id=b"\x22" * 32,
            primary_key=("order_id", "line_no"),
            data=_make_record_batch(items_rows, items_schema),
        ),
    )

    # T1 interleaves orders[0] -> order_items[0] -> orders[1]; T2 emits orders[2].
    tx_rb = _make_record_batch(
        [
            {"tx_key": b"tx-001", "first_span": 0, "span_count": 3},
            {"tx_key": b"tx-002", "first_span": 3, "span_count": 1},
        ],
        _TX_SCHEMA,
    )
    sp_rb = _make_record_batch(
        [
            {"tx_index": 0, "batch_id": 0, "offset": 0, "length": 1},
            {"tx_index": 0, "batch_id": 1, "offset": 0, "length": 1},
            {"tx_index": 0, "batch_id": 0, "offset": 1, "length": 1},
            {"tx_index": 1, "batch_id": 0, "offset": 2, "length": 1},
        ],
        _SP_SCHEMA,
    )
    return ChangeSet(
        batches=batches,
        transactions=tx_rb,
        spans=sp_rb,
        ddl=None,
        next_checkpoint=b"cp-multi-" + cp_suffix,
    )


def _build_empty_progress_changeset(*, tx_key: bytes = b"tx-empty-1", cp: bytes = b"cp-empty") -> ChangeSet:
    return ChangeSet(
        batches=(),
        transactions=_make_record_batch(
            [{"tx_key": tx_key, "first_span": 0, "span_count": 0}],
            _TX_SCHEMA,
        ),
        spans=_make_record_batch([], _SP_SCHEMA),
        ddl=None,
        next_checkpoint=cp,
    )


def _build_ddl_changeset(*, database: str | None = "shop", end_position: int = 420) -> ChangeSet:
    return ChangeSet(
        batches=(),
        transactions=_make_record_batch([], _TX_SCHEMA),
        spans=_make_record_batch([], _SP_SCHEMA),
        ddl=DDL(
            database=database,
            sql=b"ALTER TABLE shop.orders ADD COLUMN note VARCHAR(64)",
            charset_id=255,
            filename="mysql-bin.000003",
            end_position=end_position,
        ),
        next_checkpoint=b"cp-ddl-" + str(end_position).encode("ascii"),
    )


def _assert_changeset_equivalent(actual: ChangeSet, expected: ChangeSet) -> None:
    assert actual.next_checkpoint == expected.next_checkpoint
    assert actual.ddl == expected.ddl
    assert actual.transactions.schema.equals(expected.transactions.schema, check_metadata=True)
    assert actual.spans.schema.equals(expected.spans.schema, check_metadata=True)
    assert actual.transactions.equals(expected.transactions)
    assert actual.spans.equals(expected.spans)
    assert len(actual.batches) == len(expected.batches)
    for act_b, exp_b in zip(actual.batches, expected.batches, strict=True):
        assert act_b.database == exp_b.database
        assert act_b.table == exp_b.table
        assert act_b.schema_id == exp_b.schema_id
        assert act_b.primary_key == exp_b.primary_key
        assert act_b.data.schema.equals(exp_b.data.schema, check_metadata=True)
        assert act_b.data.equals(exp_b.data)
    assert ORACLE.unpack(actual) == ORACLE.unpack(expected)


def test_real_binlog_changeset_roundtrip_and_oracle_unpack(tmp_path: pathlib.Path) -> None:
    binlog_path = REPO_ROOT / "tests" / "fixtures" / "mysql80" / "binlogs" / "mysql-bin.000002"
    cs = NATIVE._test_read_file(
        str(binlog_path),
        "mysql-bin.000002",
        4,
        b"5ea1f352-f78c-11f1-9303-d26318ae1bcb",
        "b14-real",
        {"shop.items_basic": None},
    )
    assert cs is not None
    expected_unpacked = ORACLE.unpack(cs)

    sink_dir = tmp_path / "parquet-history"
    sink = ParquetSink(sink_dir)
    sink.write(cs)

    manifest = json.loads((sink_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["schema_version"] == 1
    assert base64.b64decode(manifest["next_checkpoint_base64"]) == cs.next_checkpoint

    history = READ_MANIFEST_HISTORY(sink_dir)
    assert len(history) == 1
    entry = history[0]
    assert entry["seq"] == 1
    assert entry["kind"] == "data"
    assert len(entry["batches"]) == 1
    assert entry["batches"][0]["database"] == "shop"
    assert entry["batches"][0]["table"] == "items_basic"
    assert entry["batches"][0]["schema_id"] == cs.batches[0].schema_id.hex()
    assert entry["batches"][0]["primary_key"] == ["id"]

    batch_parquet = pq.read_table(sink_dir / entry["batches"][0]["path"])
    assert batch_parquet.schema.equals(cs.batches[0].data.schema, check_metadata=True)

    reconstructed = ITER_COMMITTED_CHANGESETS(sink_dir)
    assert len(reconstructed) == 1
    _assert_changeset_equivalent(reconstructed[0], cs)
    assert ORACLE.unpack(reconstructed[0]) == expected_unpacked


def test_multitable_empty_progress_ddl_and_resume_sequence(tmp_path: pathlib.Path) -> None:
    sink_dir = tmp_path / "stream-history"
    cs_data = _build_multitable_changeset()
    cs_empty = _build_empty_progress_changeset()
    cs_ddl_db = _build_ddl_changeset(database="shop", end_position=420)
    cs_ddl_none = _build_ddl_changeset(database=None, end_position=500)

    sink1 = ParquetSink(sink_dir)
    sink1.write(cs_data)
    sink1.write(cs_empty)

    # Resume into existing directory with a new ParquetSink instance.
    sink2 = ParquetSink(sink_dir)
    sink2.write(cs_ddl_db)
    sink2.write(cs_ddl_none)

    history = READ_MANIFEST_HISTORY(sink_dir)
    assert [h["seq"] for h in history] == [1, 2, 3, 4]
    assert history[1]["batches"] == []
    assert history[1]["transaction_count"] == 1
    assert history[1]["span_count"] == 0
    assert (sink_dir / history[1]["transactions_path"]).is_file()
    assert (sink_dir / history[1]["spans_path"]).is_file()
    assert not (sink_dir / history[1]["dir"] / "batches").exists()

    assert cs_ddl_db.ddl is not None
    assert cs_ddl_none.ddl is not None
    ddl_json = json.loads((sink_dir / history[2]["ddl_path"]).read_text(encoding="utf-8"))
    assert ddl_json == {
        "database": "shop",
        "sql_base64": base64.b64encode(cs_ddl_db.ddl.sql).decode("ascii"),
        "charset_id": 255,
        "filename": "mysql-bin.000003",
        "end_position": 420,
    }
    # Manifest itself must not contain raw SQL text.
    manifest_raw = (sink_dir / "manifest.json").read_text(encoding="utf-8")
    assert "ALTER TABLE" not in manifest_raw

    reconstructed = ITER_COMMITTED_CHANGESETS(sink_dir)
    assert len(reconstructed) == 4
    for actual, expected in zip(reconstructed, [cs_data, cs_empty, cs_ddl_db, cs_ddl_none], strict=True):
        _assert_changeset_equivalent(actual, expected)

    logical = RECONSTRUCT_LOGICAL_STREAM(sink_dir)
    rows = [item for item in logical if isinstance(item, LOGICAL_ROW_CLS)]
    ddls = [item for item in logical if isinstance(item, LOGICAL_DDL_CLS)]
    assert [(r.tx_key, r.tx_row_ordinal, r.database, r.table, r.op) for r in rows] == [
        (b"tx-001", 0, "shop", "orders", 1),
        (b"tx-001", 1, "shop", "order_items", 1),
        (b"tx-001", 2, "shop", "orders", 2),
        (b"tx-002", 0, "shop", "orders", 3),
    ]
    assert ddls == [
        LOGICAL_DDL_CLS("shop", cs_ddl_db.ddl.sql, 255, "mysql-bin.000003", 420),
        LOGICAL_DDL_CLS(None, cs_ddl_none.ddl.sql, 255, "mysql-bin.000003", 500),
    ]


def test_p02_crash_mid_write_ignores_unpublished_and_forbids_glob(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sink_dir = tmp_path / "p02-crash"

    # Case 1: Crash before any manifest.json has ever been published.
    orphan_dir = sink_dir / "attempts" / "99999999_orphan"
    (orphan_dir / "batches").mkdir(parents=True)
    (orphan_dir / "transactions.parquet").write_bytes(b"BOGUS_PARTIAL_PARQUET")
    (orphan_dir / "batches" / "0000.parquet").write_bytes(b"BOGUS_BATCH")
    (sink_dir / ".manifest.json.tmp").write_bytes(b"{truncated")

    assert READ_MANIFEST_HISTORY(sink_dir) == []
    assert ITER_COMMITTED_CHANGESETS(sink_dir) == []
    assert RECONSTRUCT_LOGICAL_STREAM(sink_dir) == []

    # Case 2: Commit two ChangeSets, then leave unpublished corrupt attempt + temp manifest.
    cs1 = _build_multitable_changeset(cp_suffix=b"1")
    cs2 = _build_ddl_changeset(database="shop", end_position=600)
    sink = ParquetSink(sink_dir)
    sink.write(cs1)
    sink.write(cs2)

    # Add an extra partial attempt dir simulating a crashed write #3.
    crashed_dir = sink_dir / "attempts" / "00000003_crashed"
    crashed_dir.mkdir(parents=True)
    (crashed_dir / "ddl.json").write_text("{corrupt", encoding="utf-8")
    (sink_dir / ".manifest.json.deadbeef.tmp").write_bytes(b"{corrupt")

    # Enforce P02: readers must never call glob/rglob/walk/scandir/listdir.
    def _forbid_scan(*_args: object, **_kwargs: object) -> Any:
        raise AssertionError("directory scan / recursive glob is forbidden by P02")

    monkeypatch.setattr(pathlib.Path, "glob", _forbid_scan)
    monkeypatch.setattr(pathlib.Path, "rglob", _forbid_scan)
    monkeypatch.setattr(glob, "glob", _forbid_scan)
    monkeypatch.setattr(os, "walk", _forbid_scan)
    monkeypatch.setattr(os, "scandir", _forbid_scan)
    monkeypatch.setattr(os, "listdir", _forbid_scan)

    history = READ_MANIFEST_HISTORY(sink_dir)
    assert len(history) == 2
    assert [h["seq"] for h in history] == [1, 2]

    committed = ITER_COMMITTED_CHANGESETS(sink_dir)
    assert len(committed) == 2
    _assert_changeset_equivalent(committed[0], cs1)
    _assert_changeset_equivalent(committed[1], cs2)

    logical = RECONSTRUCT_LOGICAL_STREAM(sink_dir)
    assert len(logical) == 5  # 4 data rows + 1 DDL


def test_p02_failed_publish_leaves_prior_manifest_intact_and_resumes_cleanly(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sink_dir = tmp_path / "p02-replace-fail"
    cs1 = _build_multitable_changeset(cp_suffix=b"1")
    cs2 = _build_empty_progress_changeset(tx_key=b"tx-empty-2", cp=b"cp-2")

    sink = ParquetSink(sink_dir)
    sink.write(cs1)

    orig_replace = os.replace

    def _boom_replace(_src: object, _dst: object) -> None:
        raise OSError("simulated power loss during os.replace")

    monkeypatch.setattr(os, "replace", _boom_replace)
    with pytest.raises(OSError, match="simulated power loss"):
        sink.write(cs2)

    monkeypatch.setattr(os, "replace", orig_replace)

    # Prior manifest remains untouched and temp file was cleaned up.
    assert not list(sink_dir.glob(".manifest.json*.tmp"))
    history = READ_MANIFEST_HISTORY(sink_dir)
    assert [h["seq"] for h in history] == [1]

    # Resuming with a new ParquetSink instance succeeds without colliding with the crashed attempt dir.
    resumed = ParquetSink(sink_dir)
    resumed.write(cs2)
    history_after = READ_MANIFEST_HISTORY(sink_dir)
    assert [h["seq"] for h in history_after] == [1, 2]
    committed = ITER_COMMITTED_CHANGESETS(sink_dir)
    assert len(committed) == 2
    _assert_changeset_equivalent(committed[0], cs1)
    _assert_changeset_equivalent(committed[1], cs2)


def test_duplicate_delivery_and_rebatching_deduplicates_by_tx_key_and_ordinal(
    tmp_path: pathlib.Path,
) -> None:
    sink_dir = tmp_path / "dedup"
    cs1 = _build_multitable_changeset(cp_suffix=b"1")
    cs_empty = _build_empty_progress_changeset(tx_key=b"tx-empty", cp=b"cp-empty")
    cs_ddl = _build_ddl_changeset(database="shop", end_position=777)

    # Re-batched copy of cs1: split orders rows into separate batches to prove batch_id/offset independence.
    orders_schema = _orders_schema()
    items_schema = _items_schema()
    orders_rows = cs1.batches[0].data.to_pylist()
    items_rows = cs1.batches[1].data.to_pylist()
    cs1_rebatched = ChangeSet(
        batches=(
            TableBatch("shop", "orders", b"\x11" * 32, ("id",), _make_record_batch(orders_rows[:1], orders_schema)),
            TableBatch("shop", "order_items", b"\x22" * 32, ("order_id", "line_no"), _make_record_batch(items_rows, items_schema)),
            TableBatch("shop", "orders", b"\x11" * 32, ("id",), _make_record_batch(orders_rows[1:], orders_schema)),
        ),
        transactions=cs1.transactions,
        spans=_make_record_batch(
            [
                {"tx_index": 0, "batch_id": 0, "offset": 0, "length": 1},
                {"tx_index": 0, "batch_id": 1, "offset": 0, "length": 1},
                {"tx_index": 0, "batch_id": 2, "offset": 0, "length": 1},
                {"tx_index": 1, "batch_id": 2, "offset": 1, "length": 1},
            ],
            _SP_SCHEMA,
        ),
        ddl=None,
        next_checkpoint=cs1.next_checkpoint,
    )
    assert ORACLE.unpack(cs1_rebatched) == ORACLE.unpack(cs1)

    sink = ParquetSink(sink_dir)
    sink.write(cs1)
    sink.write(cs1)  # Exact duplicate delivery after manifest publish
    sink.write(cs1_rebatched)  # Re-batched duplicate delivery
    sink.write(cs_empty)
    sink.write(cs_empty)
    sink.write(cs_ddl)
    sink.write(cs_ddl)

    raw_history = READ_MANIFEST_HISTORY(sink_dir)
    assert len(raw_history) == 7

    dedup_stream = RECONSTRUCT_LOGICAL_STREAM(sink_dir, deduplicate=True)
    expected_single = EXPAND_LOGICAL_STREAM([cs1, cs_empty, cs_ddl], deduplicate=True)
    assert dedup_stream == expected_single

    undup_stream = RECONSTRUCT_LOGICAL_STREAM(sink_dir, deduplicate=False)
    assert len(undup_stream) == 3 * 4 + 2  # 3 deliveries of 4 data rows + 2 DDL deliveries


def test_conflicting_duplicate_raises_value_error(tmp_path: pathlib.Path) -> None:
    sink_dir = tmp_path / "conflict"
    cs1 = _build_multitable_changeset(cp_suffix=b"1")

    # Mutate row value under same tx_key -> must fail deduplication.
    orders_rows = cs1.batches[0].data.to_pylist()
    orders_rows[0]["after"]["status"] = "TAMPERED"
    cs_conflict = ChangeSet(
        batches=(
            TableBatch(
                "shop",
                "orders",
                b"\x11" * 32,
                ("id",),
                _make_record_batch(orders_rows, cs1.batches[0].data.schema),
            ),
            cs1.batches[1],
        ),
        transactions=cs1.transactions,
        spans=cs1.spans,
        ddl=None,
        next_checkpoint=b"cp-conflict",
    )

    sink = ParquetSink(sink_dir)
    sink.write(cs1)
    sink.write(cs_conflict)

    with pytest.raises(ValueError, match="conflicting duplicate"):
        RECONSTRUCT_LOGICAL_STREAM(sink_dir, deduplicate=True)


def test_fsync_ordering_and_corrupt_manifest_validation(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sink_dir = tmp_path / "fsync-check"
    events: list[tuple[str, str]] = []
    real_fsync = os.fsync
    real_replace = os.replace

    def _spy_fsync(fd: int) -> None:
        events.append(("fsync", str(fd)))
        real_fsync(fd)

    def _spy_replace(src: Any, dst: Any) -> None:
        events.append(("replace", str(dst)))
        real_replace(src, dst)

    monkeypatch.setattr(os, "fsync", _spy_fsync)
    monkeypatch.setattr(os, "replace", _spy_replace)

    sink = ParquetSink(sink_dir)
    sink.write(_build_multitable_changeset())

    replace_indices = [i for i, (kind, _val) in enumerate(events) if kind == "replace"]
    assert len(replace_indices) == 1
    replace_idx = replace_indices[0]
    fsyncs_before = [e for e in events[:replace_idx] if e[0] == "fsync"]
    fsyncs_after = [e for e in events[replace_idx + 1 :] if e[0] == "fsync"]
    # Written data files + batches dir + attempt dir + attempts parent + temp manifest >= 6 fsyncs before replace.
    assert len(fsyncs_before) >= 6
    # Parent directory fsync after os.replace.
    assert len(fsyncs_after) >= 1

    # Positional-only parameter enforcement matching sinks.pyi.
    with pytest.raises(TypeError):
        sink.write(changes=_build_empty_progress_changeset())  # type: ignore[call-arg]

    # Corrupt manifest.json rejected on both sink initialization and history read.
    bad_dir = tmp_path / "corrupt-manifest"
    bad_dir.mkdir()
    (bad_dir / "manifest.json").write_text("{corrupt", encoding="utf-8")
    with pytest.raises(ValueError):
        ParquetSink(bad_dir)
    with pytest.raises(ValueError):
        READ_MANIFEST_HISTORY(bad_dir)


def test_str_directory_and_keyless_table_roundtrip(tmp_path: pathlib.Path) -> None:
    sink_dir = tmp_path / "str-dir"
    schema = _items_schema()
    cs_keyless = ChangeSet(
        batches=(
            TableBatch(
                database="shop",
                table="audit_log",
                schema_id=b"\x33" * 32,
                primary_key=(),
                data=_make_record_batch(
                    [{"op": 1, "before": None, "after": {"order_id": 10, "line_no": 2, "note": None}}],
                    schema,
                ),
            ),
        ),
        transactions=_make_record_batch([{"tx_key": b"tx-keyless", "first_span": 0, "span_count": 1}], _TX_SCHEMA),
        spans=_make_record_batch([{"tx_index": 0, "batch_id": 0, "offset": 0, "length": 1}], _SP_SCHEMA),
        ddl=None,
        next_checkpoint=b"cp-keyless",
    )

    sink = ParquetSink(str(sink_dir))
    sink.write(cs_keyless)

    history = READ_MANIFEST_HISTORY(str(sink_dir))
    assert history[0]["batches"][0]["primary_key"] == []
    reconstructed = ITER_COMMITTED_CHANGESETS(str(sink_dir))
    assert len(reconstructed) == 1
    _assert_changeset_equivalent(reconstructed[0], cs_keyless)

