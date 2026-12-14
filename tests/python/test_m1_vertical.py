from __future__ import annotations

import gc
import json
import pathlib
import tempfile

import binarrow as bf
import oracle
import pyarrow as pa
import pytest
from binarrow import _native

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]


def _fixture_dir(series: str) -> pathlib.Path:
    return REPO_ROOT / "tests" / "fixtures" / series


@pytest.mark.parametrize("series", ["mysql80", "mysql84"])
def test_m1_vertical_slice_oracle_zero_copy_and_gc_lifetime(series: str) -> None:
    fdir = _fixture_dir(series)
    binlog_path = fdir / "binlogs" / "mysql-bin.000002"
    expected_doc = json.loads((fdir / "expected.json").read_text())
    expected_rows = expected_doc["scenarios"]["01_basic_insert"]["stream"][0]["rows"]

    cs, rust_addrs = _native._test_read_file_with_addrs(
        str(binlog_path),
        "mysql-bin.000002",
        4,
        b"5ea1f352-f78c-11f1-9303-d26318ae1bcb",
        f"m1-{series}",
        {"shop.items_basic": None},
    )

    assert not hasattr(bf, "_test_read_file")
    assert isinstance(cs, bf.ChangeSet)
    assert cs.ddl is None
    assert len(cs.batches) == 1

    # 1. Verify full ChangeSet invariants and logical output with oracle.unpack().
    unpacked = oracle.unpack(cs)
    assert len(unpacked) == 1
    _tx_key, decoded_rows = unpacked[0]
    assert len(decoded_rows) == len(expected_rows) == 16

    for idx, (actual, exp) in enumerate(zip(decoded_rows, expected_rows, strict=True)):
        db, table, op, before, after = actual
        assert (db, table, op, before) == (exp["database"], exp["table"], exp["op"], None)
        exp_payload = (
            None
            if exp["after"]["payload"] is None
            else bytes.fromhex(exp["after"]["payload"]["bytes_hex"])
        )
        assert after == {
            "id": exp["after"]["id"],
            "payload": exp_payload,
            "status": exp["after"]["status"],
        }, f"{series} row {idx} mismatch"

    # 2. Verify zero-copy Arrow C Data Interface buffer sharing with Rust addresses.
    batch_data = cs.batches[0].data
    after_struct = batch_data.column("after")
    assert isinstance(after_struct, pa.StructArray)
    rust_after_addrs = set(rust_addrs[0][2])

    # Inspect child buffers: id (0), payload (1), status (2).
    def _addr(buf: pa.Buffer | None) -> int:
        assert buf is not None
        return buf.address

    id_buf_addr = _addr(after_struct.field(0).buffers()[1])
    payload_offsets_addr = _addr(after_struct.field(1).buffers()[1])
    payload_data_addr = _addr(after_struct.field(1).buffers()[2])
    status_buf_addr = _addr(after_struct.field(2).buffers()[1])

    assert id_buf_addr in rust_after_addrs
    assert payload_offsets_addr in rust_after_addrs
    assert payload_data_addr in rust_after_addrs
    assert status_buf_addr in rust_after_addrs

    # 3. Verify slice + drop original ChangeSet + gc.collect() lifetime safety (F01).
    sliced = batch_data.slice(5, 7)  # rows id=6..12 (includes id=11 payload=None)
    del batch_data
    del cs
    gc.collect()
    gc.collect()

    sliced.validate(full=True)
    py_rows = sliced.to_pylist()
    assert len(py_rows) == 7
    for offset, row in enumerate(py_rows):
        row_id = 6 + offset
        exp_after = expected_rows[row_id - 1]["after"]
        exp_payload = (
            None
            if exp_after["payload"] is None
            else bytes.fromhex(exp_after["payload"]["bytes_hex"])
        )
        assert row["op"] == 1
        assert row["before"] is None
        assert row["after"] == {
            "id": row_id,
            "payload": exp_payload,
            "status": exp_after["status"],
        }


def test_m1_native_error_mapping_preserves_binarrow_exception_types() -> None:
    fdir = _fixture_dir("mysql80")

    # Compressed event -> UnsupportedEvent.
    with pytest.raises(bf.UnsupportedEvent):
        _native._test_read_file(
            str(fdir / "binlogs" / "mysql-bin.000006"),
            "mysql-bin.000006",
            4,
            b"uuid",
            "epoch",
            {"shop.items_basic": None},
        )

    # Oversized event -> UnsupportedEvent.
    with pytest.raises(bf.UnsupportedEvent):
        _native._test_read_file(
            str(fdir / "binlogs" / "mysql-bin.000002"),
            "mysql-bin.000002",
            4,
            b"uuid",
            "epoch",
            {"shop.items_basic": None},
            max_event_bytes=120,
        )

    # Missing XID truncation -> InvalidEvent.
    raw = (fdir / "binlogs" / "mysql-bin.000002").read_bytes()
    with tempfile.TemporaryDirectory() as td:
        trunc = pathlib.Path(td) / "no_xid.bin"
        trunc.write_bytes(raw[:812])
        with pytest.raises(bf.InvalidEvent):
            _native._test_read_file(
                str(trunc),
                "mysql-bin.000002",
                4,
                b"uuid",
                "epoch",
                {"shop.items_basic": None},
            )
