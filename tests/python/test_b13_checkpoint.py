from __future__ import annotations

import os
import sqlite3
import struct
import subprocess
import sys
import zlib
from pathlib import Path

import binarrow as bf
import pytest
from binarrow.checkpoint import FileStore, SQLiteStore


class _CustomPath:
    def __init__(self, target: Path) -> None:
        self._target = target

    def __fspath__(self) -> str:
        return str(self._target)


def _subprocess_env() -> dict[str, str]:
    pkg_parent = str(Path(bf.__file__).resolve().parents[1])
    env = os.environ.copy()
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{pkg_parent}{os.pathsep}{existing}" if existing else pkg_parent
    return env


def _run_crash_script(code: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", code, *args],
        check=False,
        capture_output=True,
        text=True,
        env=_subprocess_env(),
    )


def test_checkpoint_stores_satisfy_protocol_and_docstrings() -> None:
    assert "Single-writer" in (SQLiteStore.__doc__ or "")
    assert "Single-writer" in (FileStore.__doc__ or "")

    def _accept_store(store: bf.CheckpointStore) -> bf.CheckpointStore:
        return store

    s_db = _accept_store(SQLiteStore("state.db", key="orders-v1"))
    s_file = _accept_store(FileStore("state.cp"))
    assert callable(s_db.load)
    assert callable(s_db.save)
    assert callable(s_file.load)
    assert callable(s_file.save)


def test_sqlite_store_lifecycle_idempotency_and_key_isolation(tmp_path: Path) -> None:
    db_path = tmp_path / "checkpoints.db"
    store_a = SQLiteStore(str(db_path), key="sub-a")
    store_b = SQLiteStore(_CustomPath(db_path), key="sub-b")

    # Unsaved store returns None without creating a file.
    assert store_a.load() is None
    assert not db_path.exists()

    tok_a1 = b"\x01\x00token-a1\xff\xfe"
    store_a.save(tok_a1)
    assert store_a.load() == tok_a1
    assert SQLiteStore(db_path, key="sub-a").load() == tok_a1

    # Different key in same DB remains isolated and unsaved -> None.
    assert store_b.load() is None

    # Idempotent re-save of identical bytes succeeds and preserves value.
    store_a.save(tok_a1)
    assert store_a.load() == tok_a1

    # Save second key and verify isolation across overwrites.
    tok_b1 = b"token-b1"
    store_b.save(tok_b1)
    assert store_a.load() == tok_a1
    assert store_b.load() == tok_b1

    tok_a2 = bytes(range(256)) * 256  # 64 KiB binary token
    store_a.save(tok_a2)
    assert SQLiteStore(db_path, key="sub-a").load() == tok_a2
    assert SQLiteStore(db_path, key="sub-b").load() == tok_b1


def test_file_store_lifecycle_idempotency_and_wire_framing(tmp_path: Path) -> None:
    cp_path = tmp_path / "orders.cp"
    store = FileStore(cp_path)

    assert store.load() is None
    assert not cp_path.exists()

    tok1 = b"\x00binarrow-v1\x01\x02\xff"
    store.save(tok1)
    assert store.load() == tok1
    assert FileStore(_CustomPath(cp_path)).load() == tok1

    # Verify exact deterministic wire framing: BAFS1 + u32 BE len + payload + u32 BE crc32.
    raw = cp_path.read_bytes()
    expected_header = b"BAFS1" + struct.pack(">I", len(tok1))
    expected_crc = struct.pack(">I", zlib.crc32(expected_header + tok1) & 0xFFFFFFFF)
    assert raw == expected_header + tok1 + expected_crc

    # Idempotent re-save of identical bytes succeeds and preserves token.
    store.save(tok1)
    assert store.load() == tok1

    # Overwrite with a new token atomically replaces previous token.
    tok2 = b"next-checkpoint-" + bytes(range(64))
    store.save(tok2)
    assert FileStore(str(cp_path)).load() == tok2
    assert list(tmp_path.iterdir()) == [cp_path]


def test_input_validation_errors(tmp_path: Path) -> None:
    with pytest.raises((ValueError, bf.CheckpointError)):
        SQLiteStore(tmp_path / "a.db", key="")
    with pytest.raises(TypeError):
        SQLiteStore(tmp_path / "a.db", key=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="path must not be empty"):
        SQLiteStore("", key="k")
    with pytest.raises(TypeError):
        SQLiteStore(b"a.db", key="k")  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="path must not be empty"):
        FileStore("")
    with pytest.raises(TypeError):
        FileStore(b"a.cp")  # type: ignore[arg-type]

    for store in (
        SQLiteStore(tmp_path / "s.db", key="k"),
        FileStore(tmp_path / "f.cp"),
    ):
        with pytest.raises(bf.CheckpointError):
            store.save(b"")
        with pytest.raises(TypeError):
            store.save(None)  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            store.save("not-bytes")  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            store.save(bytearray(b"abc"))  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            store.save(memoryview(b"abc"))  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            store.save(checkpoint=b"abc")  # type: ignore[call-arg]


def test_file_store_corruption_detection(tmp_path: Path) -> None:
    cp_path = tmp_path / "corrupt.cp"
    store = FileStore(cp_path)
    tok = b"valid-checkpoint-payload"
    store.save(tok)
    valid_raw = cp_path.read_bytes()

    # Empty 0-byte file -> CheckpointError (never None).
    cp_path.write_bytes(b"")
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Every truncated prefix from 1..len-1 -> CheckpointError.
    for cut in range(1, len(valid_raw)):
        cp_path.write_bytes(valid_raw[:cut])
        with pytest.raises(bf.CheckpointError):
            store.load()

    # Bad magic -> CheckpointError.
    cp_path.write_bytes(b"BADMG" + valid_raw[5:])
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Zero-length header with matching CRC -> CheckpointError.
    zero_hdr = b"BAFS1" + struct.pack(">I", 0)
    cp_path.write_bytes(zero_hdr + struct.pack(">I", zlib.crc32(zero_hdr) & 0xFFFFFFFF))
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Trailing bytes appended -> CheckpointError.
    cp_path.write_bytes(valid_raw + b"\x00")
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Random garbage -> CheckpointError.
    cp_path.write_bytes(b"random garbage bytes")
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Bit flip in magic, length, payload, and CRC trailer -> CheckpointError.
    for offset in (0, 8, 9, len(valid_raw) // 2, len(valid_raw) - 1):
        mutated = bytearray(valid_raw)
        mutated[offset] ^= 0x01
        cp_path.write_bytes(bytes(mutated))
        with pytest.raises(bf.CheckpointError):
            store.load()

    # Directory path instead of file -> CheckpointError.
    dir_path = tmp_path / "subdir"
    dir_path.mkdir()
    with pytest.raises(bf.CheckpointError):
        FileStore(dir_path).load()

    # Unreadable file -> CheckpointError (when not running as root).
    if os.geteuid() != 0:
        cp_path.write_bytes(valid_raw)
        os.chmod(cp_path, 0o000)
        try:
            with pytest.raises(bf.CheckpointError):
                store.load()
        finally:
            os.chmod(cp_path, 0o644)


def test_sqlite_store_corruption_and_invalid_row_detection(tmp_path: Path) -> None:
    db_path = tmp_path / "corrupt.db"
    store = SQLiteStore(db_path, key="k")
    tok = b"sqlite-checkpoint-payload-0123456789"
    store.save(tok)
    valid_raw = db_path.read_bytes()

    # Empty 0-byte file -> CheckpointError (never None).
    db_path.write_bytes(b"")
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Truncated DB -> CheckpointError.
    for cut in (32, 100, len(valid_raw) // 2):
        db_path.write_bytes(valid_raw[:cut])
        with pytest.raises(bf.CheckpointError):
            store.load()

    # Garbage bytes -> CheckpointError.
    db_path.write_bytes(b"not a sqlite file" * 20)
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Bit-flipped SQLite magic header -> CheckpointError.
    bad_hdr = bytearray(valid_raw)
    bad_hdr[0] ^= 0x01
    db_path.write_bytes(bytes(bad_hdr))
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Bit-flipped stored token payload inside SQLite page -> CheckpointError.
    tok_offset = valid_raw.find(tok)
    assert tok_offset != -1
    bad_payload = bytearray(valid_raw)
    bad_payload[tok_offset + 5] ^= 0x01
    db_path.write_bytes(bytes(bad_payload))
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Restore valid DB, then verify invalid stored values in checkpoints table -> CheckpointError.
    db_path.write_bytes(valid_raw)
    assert store.load() == tok
    for bad_sql_val in (b"", "text-token", 42):
        db_path.write_bytes(valid_raw)
        conn = sqlite3.connect(db_path)
        conn.execute("UPDATE checkpoints SET token = ? WHERE key = ?", (bad_sql_val, "k"))
        conn.commit()
        conn.close()
        with pytest.raises(bf.CheckpointError):
            store.load()

    # Checksum mismatch, missing checksum, orphaned checksum, missing metadata table -> CheckpointError.
    db_path.write_bytes(valid_raw)
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE checkpoint_checksums SET crc32 = crc32 + 1 WHERE key = ?", ("k",))
    conn.commit()
    conn.close()
    with pytest.raises(bf.CheckpointError):
        store.load()

    db_path.write_bytes(valid_raw)
    conn = sqlite3.connect(db_path)
    conn.execute("DELETE FROM checkpoint_checksums WHERE key = ?", ("k",))
    conn.commit()
    conn.close()
    with pytest.raises(bf.CheckpointError):
        store.load()

    db_path.write_bytes(valid_raw)
    conn = sqlite3.connect(db_path)
    conn.execute("DELETE FROM checkpoints WHERE key = ?", ("k",))
    conn.commit()
    conn.close()
    with pytest.raises(bf.CheckpointError):
        store.load()

    db_path.write_bytes(valid_raw)
    conn = sqlite3.connect(db_path)
    conn.execute("DROP TABLE checkpoint_checksums")
    conn.commit()
    conn.close()
    with pytest.raises(bf.CheckpointError):
        store.load()

    # Unrelated SQLite database without checkpoints schema -> CheckpointError.
    other_db = tmp_path / "other.db"
    conn = sqlite3.connect(other_db)
    conn.execute("CREATE TABLE other (id INTEGER PRIMARY KEY)")
    conn.commit()
    conn.close()
    with pytest.raises(bf.CheckpointError):
        SQLiteStore(other_db, key="k").load()

    # Directory path instead of file -> CheckpointError.
    dir_path = tmp_path / "db_dir"
    dir_path.mkdir()
    with pytest.raises(bf.CheckpointError):
        SQLiteStore(dir_path, key="k").load()

    # Unreadable file -> CheckpointError (when not running as root).
    if os.geteuid() != 0:
        db_path.write_bytes(valid_raw)
        os.chmod(db_path, 0o000)
        try:
            with pytest.raises(bf.CheckpointError):
                store.load()
        finally:
            os.chmod(db_path, 0o644)


def test_store_save_failures_and_readonly_directories(tmp_path: Path) -> None:
    # Missing parent directory and directory targets fail save with CheckpointError and no leftovers.
    missing_dir = tmp_path / "does_not_exist"
    with pytest.raises(bf.CheckpointError):
        FileStore(missing_dir / "cp.bin").save(b"tok")
    with pytest.raises(bf.CheckpointError):
        SQLiteStore(missing_dir / "state.db", key="k").save(b"tok")

    target_dir = tmp_path / "is_a_dir"
    target_dir.mkdir()
    with pytest.raises(bf.CheckpointError):
        FileStore(target_dir).save(b"tok")
    assert [p for p in tmp_path.iterdir() if p.suffix == ".tmp"] == []
    with pytest.raises(bf.CheckpointError):
        SQLiteStore(target_dir, key="k").save(b"tok")

    # Read-only directory permits load() cleanly, rejects save() with CheckpointError,
    # and unreadable (0o000) directory raises CheckpointError on load() rather than None.
    if os.geteuid() != 0:
        ro_dir = tmp_path / "ro_dir"
        ro_dir.mkdir()
        f_store = FileStore(ro_dir / "cp.bin")
        s_store = SQLiteStore(ro_dir / "state.db", key="k")
        f_store.save(b"f-tok")
        s_store.save(b"s-tok")

        os.chmod(ro_dir, 0o555)
        try:
            assert f_store.load() == b"f-tok"
            assert s_store.load() == b"s-tok"
            with pytest.raises(bf.CheckpointError):
                f_store.save(b"f-tok2")
            with pytest.raises(bf.CheckpointError):
                s_store.save(b"s-tok2")
        finally:
            os.chmod(ro_dir, 0o755)

        locked_dir = tmp_path / "locked_dir"
        locked_dir.mkdir()
        os.chmod(locked_dir, 0o000)
        try:
            with pytest.raises(bf.CheckpointError):
                FileStore(locked_dir / "cp.bin").load()
            with pytest.raises(bf.CheckpointError):
                SQLiteStore(locked_dir / "state.db", key="k").load()
        finally:
            os.chmod(locked_dir, 0o755)


def test_file_store_crash_before_replace_preserves_checkpoint_p02(tmp_path: Path) -> None:
    cp_path = tmp_path / "state.cp"
    store = FileStore(cp_path)
    tok1 = b"committed-token-1"
    tok2 = b"interrupted-token-2"

    # Case 1: Crash during initial save (no prior checkpoint) before os.replace.
    crash_script = """
import os
import sys
import binarrow.checkpoint as cp_mod
from binarrow.checkpoint import FileStore

def crash_replace(src: object, dst: object) -> None:
    os._exit(77)

cp_mod.os.replace = crash_replace
FileStore(sys.argv[1]).save(sys.argv[2].encode("ascii"))
"""
    res1 = _run_crash_script(crash_script, str(cp_path), tok1.decode("ascii"))
    assert res1.returncode == 77, res1.stderr
    assert not cp_path.exists()
    leftovers1 = [p for p in tmp_path.iterdir() if p.suffix == ".tmp"]
    assert len(leftovers1) == 1
    assert store.load() is None

    # Clean save succeeds, then crash while overwriting with tok2.
    store.save(tok1)
    assert store.load() == tok1

    res2 = _run_crash_script(crash_script, str(cp_path), tok2.decode("ascii"))
    assert res2.returncode == 77, res2.stderr
    leftovers2 = [p for p in tmp_path.iterdir() if p.suffix == ".tmp"]
    assert len(leftovers2) == 2

    # Old intact checkpoint is returned cleanly even with leftover .tmp files in dir.
    assert FileStore(cp_path).load() == tok1

    # Partial truncated .tmp file alongside valid file is also ignored cleanly.
    (tmp_path / ".state.cp.truncated.tmp").write_bytes(b"BAFS1\x00\x00")
    assert FileStore(cp_path).load() == tok1

    # Subsequent save succeeds and updates checkpoint atomically.
    store.save(tok2)
    assert FileStore(cp_path).load() == tok2


def test_sqlite_store_crash_uncommitted_write_preserves_checkpoint_p01_p02(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "state.db"
    store_main = SQLiteStore(db_path, key="orders-v1")
    store_other = SQLiteStore(db_path, key="payments-v1")

    tok1 = b"sqlite-committed-1"
    tok2 = b"sqlite-uncommitted-2"
    tok_other = b"other-sub-committed"

    crash_script = """
import os
import sqlite3
import sys
from binarrow.checkpoint import SQLiteStore

orig_connect = sqlite3.connect

class CrashOnCommitConn:
    def __init__(self, inner: sqlite3.Connection) -> None:
        self._inner = inner

    def execute(self, sql: str, params: object = ()) -> sqlite3.Cursor:
        if sql.strip().upper() == "COMMIT":
            os._exit(77)
        return self._inner.execute(sql, params)  # type: ignore[arg-type]

    def close(self) -> None:
        self._inner.close()

def patched_connect(*args: object, **kwargs: object) -> CrashOnCommitConn:
    return CrashOnCommitConn(orig_connect(*args, **kwargs))  # type: ignore[arg-type]

sqlite3.connect = patched_connect  # type: ignore[assignment]
SQLiteStore(sys.argv[1], key=sys.argv[2]).save(sys.argv[3].encode("ascii"))
"""

    # Case 1: Crash during initial uncommitted transaction -> load() returns None cleanly.
    res1 = _run_crash_script(crash_script, str(db_path), "orders-v1", tok1.decode("ascii"))
    assert res1.returncode == 77, res1.stderr
    assert store_main.load() is None

    # Case 2: Commit tok1 and tok_other, then crash mid-transaction writing tok2 -> tok1 intact.
    store_main.save(tok1)
    store_other.save(tok_other)
    assert store_main.load() == tok1
    assert store_other.load() == tok_other

    res2 = _run_crash_script(crash_script, str(db_path), "orders-v1", tok2.decode("ascii"))
    assert res2.returncode == 77, res2.stderr

    # Re-open from fresh instances and verify old intact checkpoints cleanly recover.
    assert SQLiteStore(db_path, key="orders-v1").load() == tok1
    assert SQLiteStore(db_path, key="payments-v1").load() == tok_other

    # Subsequent save succeeds cleanly.
    store_main.save(tok2)
    assert SQLiteStore(db_path, key="orders-v1").load() == tok2


def test_sqlite_store_atomic_initial_schema_and_key_errors(tmp_path: Path) -> None:
    db_path = tmp_path / "atomic-init.db"
    crash_on_second_create = """
import os
import sqlite3
import sys
from binarrow.checkpoint import SQLiteStore

orig_connect = sqlite3.connect

class CrashBeforeSecondTableConn:
    def __init__(self, inner: sqlite3.Connection) -> None:
        self._inner = inner
        self._creates = 0

    def execute(self, sql: str, params: object = ()) -> sqlite3.Cursor:
        if "CREATE TABLE IF NOT EXISTS" in sql:
            self._creates += 1
            if self._creates == 2:
                os._exit(77)
        return self._inner.execute(sql, params)  # type: ignore[arg-type]

    def close(self) -> None:
        self._inner.close()

sqlite3.connect = lambda *a, **kw: CrashBeforeSecondTableConn(orig_connect(*a, **kw))  # type: ignore[assignment]
SQLiteStore(sys.argv[1], key="k").save(b"initial-token")
"""
    res = _run_crash_script(crash_on_second_create, str(db_path))
    assert res.returncode == 77, res.stderr
    # Initial DDL was inside BEGIN IMMEDIATE, so load() recovers cleanly to None (not wedged).
    store = SQLiteStore(db_path, key="k")
    assert store.load() is None
    store.save(b"initial-token")
    assert store.load() == b"initial-token"

    with pytest.raises(ValueError, match="UTF-8"):
        SQLiteStore(db_path, key="\ud800").save(b"tok")
