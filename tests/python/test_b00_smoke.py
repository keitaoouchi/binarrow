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
    assert bf.__file__ is not None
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
    code = '''from __future__ import annotations

import os
from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Protocol

import binarrow as bf
from binarrow.checkpoint import FileStore, SQLiteStore
from binarrow.sinks import ParquetSink

source = bf.MySQL(
    dsn=os.environ["MYSQL_DSN"],
    server_id=431,
    log_epoch="shop-prod-01",
    tls_ca=None,
)
orders = bf.Subscription(tables={
    "shop.orders": ["id", "status"],
    "shop.items": None,
})
first = bf.FilePosition("bin.000042", 4)
policy = bf.BatchPolicy(target_rows=4096, linger_ms=50)

pipeline = bf.Pipeline(
    source=source,
    subscription=orders,
    initial_start=first,
    sink=ParquetSink("./history/orders-v1"),
    checkpoint=SQLiteStore("./state.db", key="orders-v1"),
    policy=policy,
)
pipeline.stop()

class ExistingWriter:
    def __init__(self, persist: Callable[[bf.ChangeSet], None]) -> None:
        self.persist = persist

    def write(self, batch: bf.ChangeSet) -> None:
        self.persist(batch)

def run_custom(writer: ExistingWriter, store: bf.CheckpointStore) -> None:
    bf.Pipeline(
        source=source,
        subscription=orders,
        initial_start=first,
        sink=writer,
        checkpoint=store,
    ).run()

class Transaction(Protocol):
    def apply(self, changes: bf.ChangeSet) -> None: ...
    def save_position(self, token: bytes) -> None: ...

class Repository(Protocol):
    def load_position(self) -> bytes | None: ...
    def transaction(self) -> AbstractContextManager[Transaction]: ...

def consume(repo: Repository) -> None:
    saved = repo.load_position()
    start: bf.Start = first if saved is None else saved
    with source.open(orders, start=start, policy=policy) as stream:
        for changes in stream:
            if changes.ddl is not None:
                _ddl_pos: tuple[str, int] = (changes.ddl.filename, changes.ddl.end_position)
                _ = _ddl_pos
            else:
                _tx_rows: int = changes.transactions.num_rows
                _ = _tx_rows
                for batch in changes.batches:
                    _pk: tuple[str, ...] = batch.primary_key
                    _ = _pk
            with repo.transaction() as tx:
                tx.apply(changes)
                tx.save_position(changes.next_checkpoint)

file_store = FileStore("./orders.cp")
_saved_tok: bytes | None = file_store.load()
if _saved_tok is not None:
    file_store.save(_saved_tok)

try:
    pipeline.run()
except (
    bf.SourceError,
    bf.CheckpointError,
    bf.SchemaMismatch,
    bf.UnsupportedEvent,
    bf.InvalidEvent,
    bf.TransactionTooLarge,
    bf.BatchBudgetExceeded,
) as exc:
    _err: bf.BinarrowError = exc
    _ = _err
'''
    bad = [
        "source.open(orders)",
        'source.open(orders, start="latest")',
        'bf.FilePosition("bin.000042", 999)',
        'bf.Subscription(tables={"shop.orders": "id"})',
        'bf.MySQL(dsn="dummy", server_id=1)',
        (
            'bad_pipe = bf.Pipeline(source=source, subscription=orders, '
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


def test_documentation_python_snippets_mypy_strict() -> None:
    repo_root = pathlib.Path(__file__).resolve().parents[2]
    doc_paths = [
        repo_root / "README.md",
        repo_root / "docs" / "types-and-schema.md",
        repo_root / "docs" / "api-and-operations.md",
    ]
    checked = 0
    with tempfile.TemporaryDirectory() as td:
        for doc_path in doc_paths:
            snippets = re.findall(r"```python\n(.*?)```", doc_path.read_text(encoding="utf-8"), re.DOTALL)
            for idx, snippet in enumerate(snippets):
                target = pathlib.Path(td) / f"{doc_path.stem}_{idx}.py"
                target.write_text(snippet, encoding="utf-8")
                res = subprocess.run(
                    [sys.executable, "-m", "mypy", "--strict", "--no-pretty", str(target)],
                    check=False,
                    capture_output=True,
                    text=True,
                    cwd=td,
                )
                assert res.returncode == 0, f"{doc_path.name} snippet {idx}:\n{res.stdout}{res.stderr}"
                checked += 1
    assert checked >= 4
