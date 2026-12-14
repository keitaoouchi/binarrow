from __future__ import annotations

import pathlib
import re
import subprocess
import sys
import tempfile

import binarrow as bf
import pytest
from binarrow import _native
from binarrow.checkpoint import FileStore, SQLiteStore
from binarrow.sinks import ParquetSink


def test_native_extension_loaded_from_product_package() -> None:
    assert "docs/binflow-handoff" not in str(bf.__file__)
    assert _native._native_version() == "0.1.0"


def test_public_exports_and_exception_hierarchy() -> None:
    for exc_cls in (
        bf.SourceError,
        bf.CheckpointError,
        bf.SchemaMismatch,
        bf.UnsupportedEvent,
        bf.InvalidEvent,
        bf.TransactionTooLarge,
        bf.BatchBudgetExceeded,
    ):
        assert issubclass(exc_cls, bf.BinarrowError)
    assert callable(SQLiteStore)
    assert callable(FileStore)
    assert callable(ParquetSink)


def test_subscription_validation_and_defensive_copy() -> None:
    cols = ["id", "status"]
    tables: dict[str, list[str] | None] = {"shop.orders": cols}
    sub = bf.Subscription(tables=tables)
    cols.append("extra")
    tables["shop.other"] = None
    assert sub.tables == {"shop.orders": ("id", "status")}  # type: ignore[attr-defined]

    with pytest.raises(TypeError):
        bf.Subscription(tables={"shop.orders": "id"})  # type: ignore[dict-item]
    with pytest.raises(ValueError, match="non-empty mapping"):
        bf.Subscription(tables={})
    with pytest.raises(ValueError, match=r"database\.table"):
        bf.Subscription(tables={"orders": ["id"]})
    with pytest.raises(ValueError, match=r"database\.table"):
        bf.Subscription(tables={"a.b.c": ["id"]})
    with pytest.raises(ValueError, match="must not be empty"):
        bf.Subscription(tables={"shop.orders": []})
    with pytest.raises(ValueError, match="duplicate column"):
        bf.Subscription(tables={"shop.orders": ["id", "id"]})


def test_file_position_and_batch_policy_validation() -> None:
    pos = bf.FilePosition("bin.000042", 4)
    assert pos.filename == "bin.000042"
    assert pos.position == 4

    with pytest.raises(ValueError, match="must be 4"):
        bf.FilePosition("bin.000042", 120)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="non-empty binlog file basename"):
        bf.FilePosition("", 4)

    policy = bf.BatchPolicy()
    assert policy.target_rows == 8192
    assert policy.max_event_bytes == 67108864
    with pytest.raises(TypeError):
        bf.BatchPolicy(8192)  # type: ignore[call-arg]
    with pytest.raises(ValueError, match="max_event_bytes must be >= 19"):
        bf.BatchPolicy(max_event_bytes=10)


def test_product_package_mypy_strict_contract() -> None:
    repo_root = pathlib.Path(__file__).resolve().parents[2]
    handoff_readme = repo_root / "docs" / "binflow-handoff" / "api" / "README.md"
    code = (
        "\n".join(re.findall(r"```python\n(.*?)```", handoff_readme.read_text(), re.DOTALL))
        .replace("import binflow as bf", "import binarrow as bf")
        .replace("from binflow.", "from binarrow.")
    )
    bad = [
        "source.open(orders)",
        'source.open(orders, start="latest")',
        'bf.FilePosition("bin.000042", 999)',
        'bf.Subscription(tables={"shop.orders": "id"})',
        'bf.MySQL(dsn="dummy", server_id=1)',
        (
            'pipeline = bf.Pipeline(source=source, subscription=orders, '
            'initial_start=first, sink=object(), checkpoint=SQLiteStore("x", key="k"))'
        ),
        'SQLiteStore("x", key="k").save(None)',
        'def mutate(c: bf.ChangeSet) -> None: c.next_checkpoint = b"bad"',
    ]

    with tempfile.TemporaryDirectory() as td:
        ex = pathlib.Path(td) / "examples.py"
        ex.write_text(code)
        res_ok = subprocess.run(
            [sys.executable, "-m", "mypy", "--strict", "--no-pretty", str(ex)],
            check=False,
            capture_output=True,
            text=True,
            cwd=td,
        )
        assert res_ok.returncode == 0, res_ok.stdout + res_ok.stderr

        ex.write_text(code + "\n" + "\n".join(bad))
        res_bad = subprocess.run(
            [sys.executable, "-m", "mypy", "--strict", "--no-pretty", str(ex)],
            check=False,
            capture_output=True,
            text=True,
            cwd=td,
        )
        lines = [int(x) for x in re.findall(r"examples\.py:(\d+): error:", res_bad.stdout)]
        expected_lines = set(range(code.count("\n") + 2, code.count("\n") + 2 + len(bad)))
        assert res_bad.returncode == 1
        assert set(lines) == expected_lines, res_bad.stdout
