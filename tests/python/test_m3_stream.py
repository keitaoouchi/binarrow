from __future__ import annotations

import gc
import pathlib
import sys
import threading
import time

import pytest

import binflow as bf
from mysql_harness import DockerMySQL

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "docs" / "binflow-handoff" / "validation"))
import oracle  # noqa: E402


@pytest.mark.parametrize("image", ["mysql:8.0", "mysql:8.4"])
def test_m3_stream_live_tls_rotation_resume_17mib_and_concurrency(image: str) -> None:
    sub = bf.Subscription(tables={"shop.events": None})

    with DockerMySQL(image, suffix="m3") as db:
        start_file = db.binary_logs()[-1][0]
        start = bf.FilePosition(start_file, 4)

        # 1. Wrong CA -> SourceError without leaking password.
        bad_ca = bf.MySQL(
            dsn=db.dsn("localhost"),
            server_id=501,
            log_epoch="m3-epoch",
            tls_ca=str(db.wrong_ca_pem),
        )
        with pytest.raises(bf.SourceError) as exc_ca:
            bad_ca.open(sub, start=start)
        assert "secret_pw_99" not in str(exc_ca.value)

        # 2. Wrong hostname -> SourceError.
        bad_host = bf.MySQL(
            dsn=db.dsn("127.0.0.1"),
            server_id=502,
            log_epoch="m3-epoch",
            tls_ca=str(db.ca_pem),
        )
        with pytest.raises(bf.SourceError) as exc_host:
            bad_host.open(sub, start=start)
        assert "secret_pw_99" not in str(exc_host.value)

        # 3. Missing binlog file -> CheckpointError.
        src = bf.MySQL(
            dsn=db.dsn("localhost"),
            server_id=503,
            log_epoch="m3-epoch",
            tls_ca=str(db.ca_pem),
        )
        with pytest.raises(bf.CheckpointError):
            src.open(sub, start=bf.FilePosition("mysql-bin.999999", 4))

        # 4. Valid stream + linger_ms flush + FLUSH BINARY LOGS rotation + stop/resume.
        policy_linger = bf.BatchPolicy(
            target_rows=10_000,
            target_transactions=10_000,
            linger_ms=200,
        )
        db.exec_sql("INSERT INTO shop.events (id, tag, data) VALUES (1, 'first', NULL);")
        t0 = time.monotonic()
        with src.open(sub, start=start, policy=policy_linger) as stream:
            cs1 = next(stream)
            elapsed1 = time.monotonic() - t0
            assert elapsed1 < 3.0
            rows1 = oracle.unpack(cs1)
            assert len(rows1) == 1
            assert rows1[0][1][0][4] == {"id": 1, "tag": "first", "data": None}

            # Rotate while stream stays open, insert row 2, verify delivery via linger_ms.
            db.exec_sql("FLUSH BINARY LOGS;")
            db.exec_sql("INSERT INTO shop.events (id, tag, data) VALUES (2, 'rotated', X'CAFEBABE');")
            cs2 = next(stream)
            rows2 = oracle.unpack(cs2)
            assert len(rows2) == 1
            assert rows2[0][1][0][4] == {"id": 2, "tag": "rotated", "data": b"\xca\xfe\xba\xbe"}
            cp_after_2 = cs2.next_checkpoint

            # Verify idempotent close after exiting context manager happens cleanly.
            stream.close()
            stream.close()
            with pytest.raises(StopIteration):
                next(stream)

        # 5. Resume from checkpoint, test 17 MiB LONGBLOB + zero-copy GC lifetime (F01).
        blob_17m = bytes((i * 31) & 0xFF for i in range(17 * 1024 * 1024))
        blob_hex = blob_17m.hex()
        db.exec_sql(
            f"INSERT INTO shop.events (id, tag, data) VALUES (3, 'blob17m', UNHEX('{blob_hex}'));"
        )

        with src.open(sub, start=cp_after_2, policy=policy_linger) as stream_resumed:
            cs3 = next(stream_resumed)
            unpacked3 = oracle.unpack(cs3)
            assert len(unpacked3) == 1
            assert unpacked3[0][1][0][4] == {"id": 3, "tag": "blob17m", "data": blob_17m}

            # Zero-copy slice + drop ChangeSet + gc.collect()
            sliced = cs3.batches[0].data.slice(0, 1)
            del cs3
            gc.collect()
            sliced.validate(full=True)
            assert sliced.to_pylist()[0]["after"]["data"] == blob_17m

        # 6. GIL release, concurrent next() -> RuntimeError, and close() waking blocked next() (F02).
        threads_before = threading.active_count()
        with src.open(sub, start=start, policy=policy_linger) as idle_stream:
            # Consume initial 3 rows so idle_stream blocks waiting on live MySQL.
            seen_ids: list[int] = []
            while len(seen_ids) < 3:
                cs = next(idle_stream)
                for _txk, rlist in oracle.unpack(cs):
                    seen_ids.extend(r[4]["id"] for r in rlist if r[4] is not None)
            assert seen_ids == [1, 2, 3]

            blocked_exc: list[BaseException] = []
            blocker_started = threading.Event()

            def _blocking_consumer() -> None:
                blocker_started.set()
                try:
                    next(idle_stream)
                except BaseException as exc:
                    blocked_exc.append(exc)

            t = threading.Thread(target=_blocking_consumer, daemon=True)
            t.start()
            assert blocker_started.wait(timeout=2.0)

            # Give consumer brief moment to enter native py.detach wait, while verifying GIL is free.
            spins = 0
            gil_deadline = time.monotonic() + 0.15
            while time.monotonic() < gil_deadline:
                spins += 1
            assert spins > 1000

            # Concurrent next() from another thread must fail immediately with RuntimeError.
            with pytest.raises(RuntimeError):
                next(idle_stream)

            # Calling close() from main thread wakes blocked consumer cleanly with StopIteration!
            close_t0 = time.monotonic()
            idle_stream.close()
            t.join(timeout=3.0)
            assert not t.is_alive()
            assert time.monotonic() - close_t0 < 2.0
            assert len(blocked_exc) == 1 and isinstance(blocked_exc[0], StopIteration)

        assert threading.active_count() <= threads_before
