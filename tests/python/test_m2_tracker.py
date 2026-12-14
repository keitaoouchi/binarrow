from __future__ import annotations

import json
import pathlib
import sys

import pytest

import binflow as bf
from binflow import _native

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "docs" / "binflow-handoff" / "validation"))
import oracle  # noqa: E402

FIXTURE_UUID = b"5ea1f352-f78c-11f1-9303-d26318ae1bcb"


def _fixture_dir(series: str) -> pathlib.Path:
    return REPO_ROOT / "tests" / "fixtures" / series


def _flatten_unpacked(css: list[bf.ChangeSet]) -> list[object]:
    flat: list[object] = []
    for cs in css:
        flat.extend(oracle.unpack(cs))
    return flat


def _is_ddl_entry(entry: object) -> tuple[str | None, bytes, int, str, int] | None:
    if isinstance(entry, tuple) and len(entry) == 6 and entry[0] == "ddl":
        _, database, sql, charset_id, filename, end_pos = entry
        return (database, sql, charset_id, filename, end_pos)
    return None


@pytest.mark.parametrize("series", ["mysql80", "mysql84"])
def test_m2_oracle_unpack_multitable_ddl_rotate_and_rebatching(series: str) -> None:
    fdir = _fixture_dir(series)
    files = [
        ("mysql-bin.000004", str(fdir / "binlogs" / "mysql-bin.000004")),
        ("mysql-bin.000005", str(fdir / "binlogs" / "mysql-bin.000005")),
    ]
    tables = {
        "shop.orders": None,
        "shop.order_items": None,
        "shop.temp_reuse": None,
    }

    css_default = _native._test_read_files_tracker(
        files,
        "mysql-bin.000004",
        4,
        FIXTURE_UUID,
        f"py-m2-{series}",
        tables,
    )
    css_single = _native._test_read_files_tracker(
        files,
        "mysql-bin.000004",
        4,
        FIXTURE_UUID,
        f"py-m2-{series}",
        tables,
        bf.BatchPolicy(target_rows=1, target_bytes=64, target_transactions=1),
    )

    assert not hasattr(bf, "_test_read_files_tracker")
    assert len(css_single) == 9
    assert len(css_default) == 6

    flat_default = _flatten_unpacked(css_default)
    flat_single = _flatten_unpacked(css_single)
    assert flat_default == flat_single

    expected_doc = json.loads((fdir / "expected.json").read_text())
    expected_stream = expected_doc["scenarios"]["03_multitable_ddl_rotate"]["stream"]
    assert len(flat_single) == len(expected_stream)

    for actual, exp in zip(flat_single, expected_stream, strict=True):
        ddl_info = _is_ddl_entry(actual)
        if ddl_info is not None:
            database, sql, _charset_id, _filename, _end_pos = ddl_info
            assert exp["kind"] == "ddl"
            assert database == exp["ddl"]["database"]
            assert sql.decode("utf-8") == exp["ddl"]["sql"]
        else:
            assert isinstance(actual, tuple) and len(actual) == 2
            tx_key, rows = actual
            assert isinstance(tx_key, bytes)
            assert exp["kind"] == "transaction"
            if exp["rows"][0]["table"] == "excluded_audit":
                assert rows == []
            else:
                assert len(rows) == len(exp["rows"])
                for (db, tbl, op, before, after), exp_r in zip(rows, exp["rows"], strict=True):
                    assert (db, tbl, op) == (exp_r["database"], exp_r["table"], exp_r["op"])
                    assert before == exp_r["before"]
                    assert after == exp_r["after"]


def _norm_img(img: dict[str, object] | None) -> dict[str, object] | None:
    if img is None:
        return None
    return {
        k: (bytes.fromhex(v["bytes_hex"]) if isinstance(v, dict) and "bytes_hex" in v else v)
        for k, v in img.items()
    }


@pytest.mark.parametrize("series", ["mysql80", "mysql84"])
def test_m2_oracle_unpack_types_and_mutations(series: str) -> None:
    fdir = _fixture_dir(series)
    files = [("mysql-bin.000003", str(fdir / "binlogs" / "mysql-bin.000003"))]
    expected_doc = json.loads((fdir / "expected.json").read_text())
    expected_stream = expected_doc["scenarios"]["02_types_and_mutations"]["stream"]

    css = _native._test_read_files_tracker(
        files,
        "mysql-bin.000003",
        4,
        FIXTURE_UUID,
        f"py-m2-types-{series}",
        {"shop.all_types": None},
        bf.BatchPolicy(target_rows=2, target_transactions=2),
    )
    flat = _flatten_unpacked(css)
    assert len(flat) == len(expected_stream) == 6
    for entry, exp in zip(flat, expected_stream, strict=True):
        assert isinstance(entry, tuple) and len(entry) == 2
        _tx_key, rows = entry
        assert len(rows) == len(exp["rows"])
        for (db, tbl, op, before, after), exp_r in zip(rows, exp["rows"], strict=True):
            assert (db, tbl, op) == (exp_r["database"], exp_r["table"], exp_r["op"])
            assert before == _norm_img(exp_r["before"])
            assert after == _norm_img(exp_r["after"])


def test_m2_python_error_mapping_schema_mismatch_and_budgets() -> None:
    fdir = _fixture_dir("mysql80")

    # 1. SchemaMismatch across pre-ALTER projection
    with pytest.raises(bf.SchemaMismatch):
        _native._test_read_files_tracker(
            [("mysql-bin.000004", str(fdir / "binlogs" / "mysql-bin.000004"))],
            "mysql-bin.000004",
            4,
            FIXTURE_UUID,
            "py-err-schema",
            {"shop.orders": ["id", "note"]},
        )

    # 2. TransactionTooLarge when single tx exceeds max_builder_bytes
    with pytest.raises(bf.TransactionTooLarge):
        _native._test_read_files_tracker(
            [("mysql-bin.000002", str(fdir / "binlogs" / "mysql-bin.000002"))],
            "mysql-bin.000002",
            4,
            FIXTURE_UUID,
            "py-err-tx-large",
            {"shop.items_basic": None},
            bf.BatchPolicy(max_builder_bytes=200),
        )

    # 3. BatchBudgetExceeded on multi-tx overflow, then recovery with target_transactions=1
    files02 = [("mysql-bin.000003", str(fdir / "binlogs" / "mysql-bin.000003"))]
    with pytest.raises(bf.BatchBudgetExceeded):
        _native._test_read_files_tracker(
            files02,
            "mysql-bin.000003",
            4,
            FIXTURE_UUID,
            "py-err-budget",
            {"shop.all_types": None},
            bf.BatchPolicy(target_transactions=6, max_builder_bytes=4300),
        )
    recovered = _native._test_read_files_tracker(
        files02,
        "mysql-bin.000003",
        4,
        FIXTURE_UUID,
        "py-err-budget",
        {"shop.all_types": None},
        bf.BatchPolicy(target_transactions=1, max_builder_bytes=4300),
    )
    assert len(recovered) == 6
