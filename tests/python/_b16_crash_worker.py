from __future__ import annotations

import json
import os
import pathlib
import sys
import threading

import binarrow as bf
from binarrow._sinks_reader import MANIFEST_FILENAME
from binarrow.checkpoint import FileStore, SQLiteStore
from binarrow.sinks import ParquetSink
from mysql_harness import has_marker_row


def main() -> None:
    cfg = json.loads(sys.argv[1])
    dsn: str = cfg["dsn"]
    tls_ca: str = cfg["tls_ca"]
    log_epoch: str = cfg["log_epoch"]
    start_filename: str = cfg["start_filename"]
    sink_dir = pathlib.Path(cfg["sink_dir"])
    cp_kind: str = cfg["cp_kind"]
    cp_path = pathlib.Path(cfg["cp_path"])
    cp_key: str = cfg.get("cp_key", "e2e")
    target_rows: int = cfg["target_rows"]
    target_transactions: int = cfg["target_transactions"]
    crash_mode: str = cfg["crash_mode"]  # none | before_write | mid_staging | after_write_before_save | lost_save_ack
    crash_after_writes: int = cfg.get("crash_after_writes", 1)
    stop_marker_id: int = cfg["stop_marker_id"]

    sub = bf.Subscription(tables={"shop.orders": None, "shop.order_items": None})
    source = bf.MySQL(dsn=dsn, server_id=int(cfg["server_id"]), log_epoch=log_epoch, tls_ca=tls_ca)
    policy = bf.BatchPolicy(
        target_rows=target_rows,
        target_transactions=target_transactions,
        linger_ms=50,
    )

    real_cp: SQLiteStore | FileStore = SQLiteStore(cp_path, key=cp_key) if cp_kind == "sqlite" else FileStore(cp_path)

    real_sink = ParquetSink(sink_dir)
    pipe_holder: dict[str, bf.Pipeline] = {}
    write_counter = 0

    if crash_mode == "mid_staging":
        orig_replace = os.replace

        def _crashing_replace(
            src: str | os.PathLike[str],
            dst: str | os.PathLike[str],
            *,
            src_dir_fd: int | None = None,
            dst_dir_fd: int | None = None,
        ) -> None:
            if pathlib.Path(dst).name == MANIFEST_FILENAME and write_counter + 1 >= crash_after_writes:
                os._exit(77)
            orig_replace(src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

        os.replace = _crashing_replace  # type: ignore[assignment]

    class CrashSink:
        def write(self, changes: bf.ChangeSet, /) -> None:
            nonlocal write_counter
            if crash_mode == "before_write" and write_counter + 1 >= crash_after_writes:
                os._exit(77)
            real_sink.write(changes)
            write_counter += 1
            if crash_mode == "none" and has_marker_row(changes, "orders", stop_marker_id):
                # Schedule stop from another thread or right after returning from write -> save still runs!
                threading.Thread(target=pipe_holder["pipe"].stop, daemon=True).start()

    class CrashCheckpoint:
        def load(self) -> bytes | None:
            return real_cp.load()

        def save(self, token: bytes, /) -> None:
            if crash_mode == "after_write_before_save" and write_counter >= crash_after_writes:
                os._exit(77)
            real_cp.save(token)
            if crash_mode == "lost_save_ack" and write_counter >= crash_after_writes:
                os._exit(77)

    pipe = bf.Pipeline(
        source=source,
        subscription=sub,
        initial_start=bf.FilePosition(start_filename, 4),
        sink=CrashSink(),
        checkpoint=CrashCheckpoint(),
        policy=policy,
    )
    pipe_holder["pipe"] = pipe
    pipe.run()


if __name__ == "__main__":
    main()
