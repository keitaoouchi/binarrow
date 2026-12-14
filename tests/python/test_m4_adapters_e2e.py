from __future__ import annotations

import json
import pathlib
import sqlite3
import subprocess
import sys
import tempfile
import threading
from typing import Any

import pytest

import binflow as bf
from binflow.checkpoint import FileStore, SQLiteStore
from binflow.sinks import (
    LogicalDDL,
    LogicalRecord,
    LogicalRow,
    ParquetSink,
    expand_logical_stream,
    reconstruct_logical_stream,
)
from mysql_harness import DockerMySQL

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
CRASH_WORKER = pathlib.Path(__file__).resolve().parent / "_b16_crash_worker.py"
sys.path.insert(0, str(REPO_ROOT / "docs" / "binflow-handoff" / "validation"))
import oracle  # noqa: E402


def _setup_e2e_tables_and_workload(db: DockerMySQL) -> str:
    db.exec_sql(
        """
        CREATE TABLE shop.orders (
            id INT UNSIGNED PRIMARY KEY,
            customer_id INT UNSIGNED NOT NULL,
            status VARCHAR(32) CHARACTER SET utf8mb4 NOT NULL
        ) ENGINE=InnoDB;
        CREATE TABLE shop.order_items (
            id INT UNSIGNED PRIMARY KEY,
            order_id INT UNSIGNED NOT NULL,
            sku VARCHAR(32) CHARACTER SET utf8mb4 NOT NULL,
            qty INT UNSIGNED NOT NULL
        ) ENGINE=InnoDB;
        CREATE TABLE shop.excluded_audit (
            id INT UNSIGNED PRIMARY KEY,
            msg VARCHAR(64) CHARACTER SET utf8mb4 NOT NULL
        ) ENGINE=InnoDB;
        FLUSH BINARY LOGS;
        """
    )
    start_file = db.binary_logs()[-1][0]

    # Multi-table A->B->A tx + excluded-only tx + DDL + rotation + UPDATE(PK change) + DELETE + sentinel.
    db.exec_sql(
        """
        BEGIN;
        INSERT INTO shop.orders (id, customer_id, status) VALUES (1, 100, 'created');
        INSERT INTO shop.order_items (id, order_id, sku, qty) VALUES (10, 1, 'SKU-A', 2);
        UPDATE shop.orders SET status = 'confirmed' WHERE id = 1;
        COMMIT;

        BEGIN;
        INSERT INTO shop.excluded_audit (id, msg) VALUES (1, 'ignore-me');
        COMMIT;

        ALTER TABLE shop.orders ADD COLUMN note VARCHAR(32) NULL;

        FLUSH BINARY LOGS;

        BEGIN;
        INSERT INTO shop.orders (id, customer_id, status, note) VALUES (2, 101, 'new', 'rush');
        COMMIT;

        BEGIN;
        UPDATE shop.orders SET id = 90, status = 'moved', note = 'pk-change' WHERE id = 2;
        DELETE FROM shop.order_items WHERE id = 10;
        COMMIT;

        BEGIN;
        INSERT INTO shop.orders (id, customer_id, status, note) VALUES (9999, 102, 'sentinel', NULL);
        COMMIT;
        """
    )
    return start_file


def _run_pipeline_until_marker(
    *,
    source: bf.MySQL,
    subscription: bf.Subscription,
    initial_start: bf.Start,
    sink: ParquetSink,
    checkpoint: SQLiteStore | FileStore,
    policy: bf.BatchPolicy,
    marker_id: int = 9999,
) -> None:
    holder: dict[str, bf.Pipeline] = {}

    class StoppingSink:
        def write(self, changes: bf.ChangeSet, /) -> None:
            sink.write(changes)
            for b in changes.batches:
                if b.table == "orders":
                    for row in b.data.to_pylist():
                        after = row["after"]
                        if after is not None and after["id"] == marker_id:
                            threading.Thread(target=holder["p"].stop, daemon=True).start()
                            return

    pipe = bf.Pipeline(
        source=source,
        subscription=subscription,
        initial_start=initial_start,
        sink=StoppingSink(),
        checkpoint=checkpoint,
        policy=policy,
    )
    holder["p"] = pipe
    pipe.run()


def _run_manual_sqlite_repo(
    *,
    source: bf.MySQL,
    subscription: bf.Subscription,
    initial_start: bf.Start,
    db_path: pathlib.Path,
    policy: bf.BatchPolicy,
    marker_id: int = 9999,
) -> list[LogicalRecord]:
    conn = sqlite3.connect(db_path, isolation_level=None)
    conn.execute("PRAGMA journal_mode = DELETE;")
    conn.execute("PRAGMA synchronous = FULL;")
    conn.execute("CREATE TABLE IF NOT EXISTS pos (k TEXT PRIMARY KEY, tok BLOB NOT NULL);")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ledger (
            sub_id TEXT NOT NULL,
            tx_key BLOB NOT NULL,
            ordinal INTEGER NOT NULL,
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            payload_json TEXT NOT NULL,
            UNIQUE(sub_id, tx_key, ordinal)
        );
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ddl_log (
            filename TEXT NOT NULL,
            end_position INTEGER NOT NULL,
            payload_json TEXT NOT NULL,
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            UNIQUE(filename, end_position)
        );
        """
    )

    row = conn.execute("SELECT tok FROM pos WHERE k = 'main'").fetchone()
    start: bf.Start = bytes(row[0]) if row is not None else initial_start

    records: list[LogicalRecord] = []
    with source.open(subscription, start=start, policy=policy) as stream:
        for changes in stream:
            unpacked = oracle.unpack(changes)
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if changes.ddl is not None:
                    d = changes.ddl
                    ddl_rec = LogicalDDL(
                        database=d.database,
                        sql=d.sql,
                        charset_id=d.charset_id,
                        filename=d.filename,
                        end_position=d.end_position,
                    )
                    conn.execute(
                        "INSERT OR IGNORE INTO ddl_log (filename, end_position, payload_json) VALUES (?, ?, ?)",
                        (
                            d.filename,
                            d.end_position,
                            json.dumps(
                                {
                                    "database": d.database,
                                    "sql_hex": d.sql.hex(),
                                    "charset_id": d.charset_id,
                                    "filename": d.filename,
                                    "end_position": d.end_position,
                                }
                            ),
                        ),
                    )
                    records.append(ddl_rec)
                else:
                    records.extend(expand_logical_stream([changes], deduplicate=False))
                    for tx_key, tx_rows in unpacked:
                        for ord_idx, (db_name, tbl_name, op, before, after) in enumerate(tx_rows):
                            conn.execute(
                                "INSERT OR IGNORE INTO ledger (sub_id, tx_key, ordinal, payload_json) VALUES (?, ?, ?, ?)",
                                (
                                    "main",
                                    tx_key,
                                    ord_idx,
                                    json.dumps(
                                        {
                                            "database": db_name,
                                            "table": tbl_name,
                                            "op": op,
                                            "before": before,
                                            "after": after,
                                        }
                                    ),
                                ),
                            )
                conn.execute(
                    "INSERT INTO pos (k, tok) VALUES ('main', ?) ON CONFLICT(k) DO UPDATE SET tok=excluded.tok",
                    (changes.next_checkpoint,),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

            if any(isinstance(r, LogicalRow) and r.after is not None and r.after["id"] == marker_id for r in records):
                break
    conn.close()
    return records


def _normalize_records(recs: list[LogicalRecord]) -> list[tuple[Any, ...]]:
    norm: list[tuple[Any, ...]] = []
    for r in recs:
        if isinstance(r, LogicalDDL):
            norm.append(("ddl", r.database, r.sql, r.charset_id))
        else:
            norm.append(("row", r.database, r.table, r.op, r.before, r.after))
    return norm


@pytest.mark.parametrize("image", ["mysql:8.0", "mysql:8.4"])
def test_m4_e2e_pipeline_parity_and_5_point_crash_matrix(image: str) -> None:
    sub = bf.Subscription(tables={"shop.orders": None, "shop.order_items": None})
    policy_default = bf.BatchPolicy(target_rows=8, target_transactions=4, linger_ms=50)
    policy_single = bf.BatchPolicy(target_rows=1, target_transactions=1, linger_ms=50)

    with DockerMySQL(image, suffix="m4") as db:
        start_file = _setup_e2e_tables_and_workload(db)
        src = bf.MySQL(
            dsn=db.dsn("localhost"),
            server_id=601,
            log_epoch="m4-e2e",
            tls_ca=str(db.ca_pem),
        )

        with tempfile.TemporaryDirectory(prefix="binflow-m4-e2e-") as td:
            root = pathlib.Path(td)

            # Mode A: Pipeline + ParquetSink + SQLiteStore
            dir_a = root / "parquet_a"
            _run_pipeline_until_marker(
                source=src,
                subscription=sub,
                initial_start=bf.FilePosition(start_file, 4),
                sink=ParquetSink(dir_a),
                checkpoint=SQLiteStore(root / "cp_a.db", key="orders"),
                policy=policy_default,
            )
            recs_a = reconstruct_logical_stream(dir_a, deduplicate=True)

            # Mode B: Pipeline + ParquetSink + FileStore under different BatchPolicy
            dir_b = root / "parquet_b"
            _run_pipeline_until_marker(
                source=src,
                subscription=sub,
                initial_start=bf.FilePosition(start_file, 4),
                sink=ParquetSink(dir_b),
                checkpoint=FileStore(root / "cp_b.tok"),
                policy=policy_single,
            )
            recs_b = reconstruct_logical_stream(dir_b, deduplicate=True)

            # Mode C: Manual transactional SQLite repository loop
            recs_c = _run_manual_sqlite_repo(
                source=bf.MySQL(
                    dsn=db.dsn("localhost"),
                    server_id=602,
                    log_epoch="m4-e2e",
                    tls_ca=str(db.ca_pem),
                ),
                subscription=sub,
                initial_start=bf.FilePosition(start_file, 4),
                db_path=root / "manual_c.db",
                policy=policy_default,
            )

            expected_norm = _normalize_records(recs_a)
            assert len(expected_norm) == 8  # 3 rows tx1 + 1 ALTER DDL + 1 row tx3 + 2 rows tx4 + 1 sentinel row
            assert _normalize_records(recs_b) == expected_norm
            assert _normalize_records(recs_c) == expected_norm

            # 5-point os._exit(77) crash matrix + lost-save-ack + re-batching!
            crash_cases = [
                ("before_write", "sqlite", 1, 1, 1),
                ("mid_staging", "sqlite", 2, 1, 1),
                ("after_write_before_save", "sqlite", 2, 1, 1),
                ("lost_save_ack", "file", 2, 1, 1),
                ("after_rotate_save", "sqlite", 4, 1, 1),
            ]
            for idx, (mode, cp_kind, crash_after_n, tr, tt) in enumerate(crash_cases):
                case_dir = root / f"crash_{mode}_{idx}"
                case_dir.mkdir()
                sink_dir = case_dir / "parquet"
                cp_path = case_dir / ("state.db" if cp_kind == "sqlite" else "state.tok")

                crash_cfg = {
                    "dsn": db.dsn("localhost"),
                    "tls_ca": str(db.ca_pem),
                    "log_epoch": "m4-e2e",
                    "server_id": 610 + idx,
                    "start_filename": start_file,
                    "sink_dir": str(sink_dir),
                    "cp_kind": cp_kind,
                    "cp_path": str(cp_path),
                    "target_rows": tr,
                    "target_transactions": tt,
                    "crash_mode": mode,
                    "crash_after_writes": crash_after_n,
                    "stop_marker_id": 9999,
                }
                res_crash = subprocess.run(
                    [sys.executable, str(CRASH_WORKER), json.dumps(crash_cfg)],
                    capture_output=True,
                )
                assert res_crash.returncode == 77, (
                    f"{mode} exited with {res_crash.returncode}: {res_crash.stderr.decode()}"
                )

                if mode == "mid_staging" and (sink_dir / "manifest.json").exists():
                    # Before recovery runs, any unpublished attempt files must never corrupt manifest reads.
                    partial_recs = reconstruct_logical_stream(sink_dir, deduplicate=True)
                    assert len(partial_recs) < len(recs_a)

                # Resume in fresh subprocess with CHANGED BatchPolicy (re-batching!).
                resume_cfg = dict(
                    crash_cfg,
                    server_id=620 + idx,
                    target_rows=32,
                    target_transactions=16,
                    crash_mode="none",
                )
                res_resume = subprocess.run(
                    [sys.executable, str(CRASH_WORKER), json.dumps(resume_cfg)],
                    capture_output=True,
                )
                assert res_resume.returncode == 0, (
                    f"{mode} resume failed: {res_resume.stderr.decode()}"
                )

                recovered = reconstruct_logical_stream(sink_dir, deduplicate=True)
                assert _normalize_records(recovered) == expected_norm, (
                    f"crash recovery mismatch for {mode} on {image}"
                )

            # Custom idempotent SQLite Sink convergence under duplicate delivery + re-batching:
            applied: set[tuple[bytes, int]] = set()
            final_rows: dict[int, tuple[int, str, str | None]] = {}

            class IdempotentMemorySink:
                def write(self, changes: bf.ChangeSet, /) -> None:
                    if changes.ddl is not None:
                        return
                    for tx_key, tx_rows in oracle.unpack(changes):
                        for ordinal, (_db, tbl, op, before, after) in enumerate(tx_rows):
                            key = (tx_key, ordinal)
                            if key in applied:
                                continue
                            applied.add(key)
                            if tbl == "orders":
                                if op in (1, 2) and after is not None:
                                    if op == 2 and before is not None and before["id"] != after["id"]:
                                        final_rows.pop(before["id"], None)
                                    final_rows[after["id"]] = (
                                        after["customer_id"],
                                        after["status"],
                                        after.get("note"),
                                    )
                                elif op == 3 and before is not None:
                                    final_rows.pop(before["id"], None)

            with src.open(sub, start=bf.FilePosition(start_file, 4), policy=policy_single) as s1:
                batch_list1 = []
                for cs in s1:
                    batch_list1.append(cs)
                    if any(
                        b.table == "orders" and any(r["after"] and r["after"]["id"] == 9999 for r in b.data.to_pylist())
                        for b in cs.batches
                    ):
                        break
            with src.open(sub, start=bf.FilePosition(start_file, 4), policy=policy_default) as s2:
                batch_list2 = []
                for cs in s2:
                    batch_list2.append(cs)
                    if any(
                        b.table == "orders" and any(r["after"] and r["after"]["id"] == 9999 for r in b.data.to_pylist())
                        for b in cs.batches
                    ):
                        break

            sink_idem = IdempotentMemorySink()
            for cs in batch_list1[:3] + batch_list2:
                sink_idem.write(cs)

            assert final_rows == {
                1: (100, "confirmed", None),
                90: (101, "moved", "pk-change"),
                9999: (102, "sentinel", None),
            }
