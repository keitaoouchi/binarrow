from __future__ import annotations

import gc
import pathlib
import tempfile
import threading

import binarrow as bf
import pytest
from binarrow._sinks_reader import LogicalDDL, reconstruct_logical_stream
from binarrow.checkpoint import SQLiteStore
from binarrow.sinks import ParquetSink
from mysql_harness import (
    LIVE_MYSQL_IMAGES,
    DockerMySQL,
    apply_logical_rows_to_state,
    current_rss_bytes,
    run_pipeline_until_marker,
)


@pytest.mark.live
@pytest.mark.parametrize("image", LIVE_MYSQL_IMAGES)
def test_b19_sustained_load_l01_tls_rotations_resume_and_bounded_rss(
    image: str,
) -> None:
    """L01: Sustained concurrent load over TLS with log rotations, stop/resume, parity, and RSS check."""
    with DockerMySQL(image, suffix="b19-l01") as db:
        dsn = db.dsn("localhost")
        ca = str(db.ca_pem)
        db.exec_sql(
            """
            SET GLOBAL innodb_flush_log_at_trx_commit = 2;
            SET GLOBAL sync_binlog = 0;
            CREATE DATABASE IF NOT EXISTS shop;
            CREATE TABLE shop.sustained_orders (
                id INT UNSIGNED PRIMARY KEY,
                qty INT UNSIGNED NOT NULL,
                status VARCHAR(32) CHARACTER SET utf8mb4 NOT NULL,
                note VARCHAR(64) CHARACTER SET utf8mb4 NULL
            ) ENGINE=InnoDB;
            FLUSH BINARY LOGS;
            """
        )
        start_file = db.binary_logs()[-1][0]
        sub = bf.Subscription(tables={"shop.sustained_orders": None})
        policy = bf.BatchPolicy(target_rows=128, target_transactions=32, linger_ms=25)

        total_rows = 2_400
        mid_marker = 1_200
        end_marker = 9_999_999
        writer_errors: list[BaseException] = []

        def _continuous_writer() -> None:
            try:
                batch_sqls: list[str] = []
                for idx in range(1, total_rows + 1):
                    note_sql = "NULL" if idx % 7 == 0 else f"'note-{idx}'"
                    batch_sqls.append(
                        f"INSERT INTO shop.sustained_orders (id, qty, status, note) "
                        f"VALUES ({idx}, {idx % 10}, 'new', {note_sql})"
                    )
                    if idx % 20 == 0:
                        batch_sqls.append(
                            f"UPDATE shop.sustained_orders SET qty = {idx % 5 + 1}, status = 'upd' WHERE id = {idx - 1}"
                        )
                    if idx % 50 == 0:
                        batch_sqls.append(
                            f"DELETE FROM shop.sustained_orders WHERE id = {idx - 2}"
                        )
                    if len(batch_sqls) >= 250:
                        db.exec_sql(";\n".join(batch_sqls) + ";\n")
                        batch_sqls.clear()
                    if idx in (600, 1200, 1800):
                        db.exec_sql("FLUSH BINARY LOGS;")
                if batch_sqls:
                    db.exec_sql(";\n".join(batch_sqls) + ";\n")
                # Periodic schema evolution + final sentinel commit.
                db.exec_sql(
                    "ALTER TABLE shop.sustained_orders MODIFY COLUMN note VARCHAR(96) CHARACTER SET utf8mb4 NULL;\n"
                    "INSERT INTO shop.sustained_orders (id, qty, status, note) "
                    f"VALUES ({end_marker}, 1, 'done', 'sentinel');"
                )
            except BaseException as exc:
                writer_errors.append(exc)

        with tempfile.TemporaryDirectory(prefix="binarrow-l01-") as td:
            root = pathlib.Path(td)
            sink_dir = root / "parquet"
            cp_db = root / "cp.db"
            sink = ParquetSink(sink_dir)
            cp = SQLiteStore(cp_db, key="l01")

            writer_thread = threading.Thread(target=_continuous_writer, daemon=True)
            writer_thread.start()

            # Phase 1: consume through mid_marker then stop cleanly while writer & rotations continue.
            run_pipeline_until_marker(
                source=bf.MySQL(dsn=dsn, server_id=710, log_epoch="l01", tls_ca=ca),
                subscription=sub,
                initial_start=bf.FilePosition(start_file, 4),
                sink=sink,
                checkpoint=cp,
                policy=policy,
                table="sustained_orders",
                marker_id=mid_marker,
            )
            gc.collect()
            rss_phase1 = current_rss_bytes()

            # Phase 2: resume from saved SQLite checkpoint through end_marker.
            run_pipeline_until_marker(
                source=bf.MySQL(dsn=dsn, server_id=711, log_epoch="l01", tls_ca=ca),
                subscription=sub,
                initial_start=bf.FilePosition(start_file, 4),
                sink=sink,
                checkpoint=cp,
                policy=policy,
                table="sustained_orders",
                marker_id=end_marker,
            )
            writer_thread.join(timeout=30.0)
            assert not writer_thread.is_alive()
            assert not writer_errors, f"writer error: {writer_errors}"

            gc.collect()
            rss_phase2 = current_rss_bytes()
            # Sustained streaming current RSS must stay bounded (well under 32 MiB delta across phases).
            assert rss_phase2 - rss_phase1 < 32 * 1024 * 1024, (
                f"unbounded RSS growth: phase1={rss_phase1}, phase2={rss_phase2}"
            )

            records = reconstruct_logical_stream(sink_dir, deduplicate=True)
            assert any(isinstance(r, LogicalDDL) for r in records)
            reconstructed_state: dict[int, tuple[int, str, str | None]] = {}
            apply_logical_rows_to_state(
                records,
                "sustained_orders",
                reconstructed_state,
                lambda row: (
                    int(row["qty"]),
                    str(row["status"]),
                    None if row.get("note") is None else str(row["note"]),
                ),
            )

            db_rows = db.exec_sql(
                "SELECT id, qty, status, COALESCE(note, '__NULL__') FROM shop.sustained_orders ORDER BY id;"
            )
            expected_state: dict[int, tuple[int, str, str | None]] = {}
            for line in db_rows.strip().splitlines():
                rid_s, qty_s, st, note = line.split("\t")
                expected_state[int(rid_s)] = (
                    int(qty_s),
                    st,
                    None if note == "__NULL__" else note,
                )

            assert reconstructed_state == expected_state
