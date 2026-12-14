# binarrow `v0.1rc1` Release Notes

**Date**: `2026-12-14`
**Status**: Technical Preview Candidate (`B00`–`B19`, `M0`–`M5`)

## Highlights & Verified Guarantees

- **Zero-DTO Direct Arrow Decode (`binarrow-core`)**: Compiles `TABLE_MAP_EVENT` (`FULL` metadata) directly into `TableAction`/`DecodePlan` instructions appending into `RecordBatch` buffers (`op: uint8`, `before: nullable struct`, `after: nullable struct`) without per-row DTO structs or decoding unsubscribed projected columns. Rejects NULL row-bitmap entries on `NOT NULL` columns cleanly with `InvalidEvent` rather than panicking in Arrow `StructArray::try_new`.
- **Pre-Allocation & Pre-Decompression Safety (`binarrow-mysql`)**: Custom cancel-safe `FrameDecoder` / `AsyncBinlogTransport` inspects 24-byte wire+binlog headers before payload allocation, enforces `max_event_bytes` (default 64 MiB; tested with 17 MiB `LONGBLOB`) and `max_builder_bytes`, and rejects compressed `TRANSACTION_PAYLOAD_EVENT` payloads before decompression.
- **Live TLS Replication & Clean Shutdown (`MySQL`, `Stream`, `Pipeline`)**: Uses `tokio-rustls` (`ring` provider) + SAN validation + `caching_sha2_password` + global server preflight verification (`ROW`, `FULL`, `CRC32`, `SHOW BINARY LOGS`) and a GIL-free Tokio pull worker with anchored `linger_ms`, concurrent-`next()` `RuntimeError` guard, idempotent `close()`, and safe `Drop` teardown.
- **Crash-Safe Adapters & Dual-MySQL E2E**: Includes `SQLiteStore`, `FileStore`, `ParquetSink` (isolated per-attempt staging + atomic `manifest.json`), and serial single-use `Pipeline`, verified across 5 `os._exit(77)` failure boundaries on both `mysql:8.0` and `mysql:8.4` with exact logical parity against a manual SQLite transactional loop.
- **Property Tests, Fuzzing & Saved Regressions (`B17`)**: Splits regression (`reg01`–`reg10`), proptest (all v0.1 integer/string/blob widths, multi-file disk resume invariance, and `T04` unsupported checks), and 5-target offline mutation fuzzing (`b17_offline_mutation_fuzz_all_targets` 2s CI default + `#[ignore]` 900s nightly soak; `5,810,904` mutated/state-machine inputs `[3809456, 3609, 433298, 886089, 678452]` in a 30s run with 0 panics).

## Performance Baseline Summary (`B18`, Apple M4 Pro `--release`)

See [benchmarks/results/README.md](../benchmarks/results/README.md) and [benchmarks/results/baseline.json](../benchmarks/results/baseline.json) for full environment, tuning, SHA-256 parity checks, and raw 15-pair CSV samples (`perf_gate.py` exit `0` across all comparisons):

- **Layer 1 In-Memory Decode (`W1`: 32,768 rows, <=32B BLOB, NULL every 11th)**: `0.908 ms` median wall / `0.910 ms` CPU (`36,076,504 rows/s`, `1,101.9 MiB/s` output) vs `12.704 ms` for `mysql_common` Row API DTOs (`perf_gate.py` ratio `0.0724`, `[0.0722, 0.0730]`).
- **Layer 1 Column Projection (`W4` 100 cols -> 2 cols)**: Direct projection saves ~48% on 100-col integers (`perf_gate.py` ratio `0.5173`, `[0.5085, 0.5564]`) and ~56% on 100-col `VARCHAR`/int/NULL (`ratio 0.4357`, `[0.4282, 0.4399]`).
- **Layer 2 Python Arrow C-Data Boundary**: `0.011–0.015 ms` for single 2–32k-row `ChangeSet`s with narrow schemas (`W1`/`W3`/`W5`), scaling with column count (`0.063 ms` for `W4_int_100cols`) and `ChangeSet` count (`0.571 ms` for `W3_64_changesets_1024`).
- **Layer 4 Live Continuous Delivery (10,000 committed txs on Docker `mysql:8.0` over TLS, `BatchPolicy(tx=64, linger=5ms)`, single `MONO_EPOCH` clock)**: `8,884 tx/s` (`Pipeline`), `Commit -> Deliver` `p50 3.37 ms / p99 7.11 ms`, `Commit -> Save` `p50 4.97 ms / p99 8.91 ms`, `0` errors.

## Known Limitations & Pre-Public-Release Owner Checklist

`v0.1rc1` satisfies the Technical Preview Candidate scope (`IMPLEMENTATION_PLAN.md` §5) and has been verified from a clean default release wheel (excluding `bench` feature hooks) in an isolated external Python 3.12 virtual environment (`dist/` build only — **not** published to PyPI). Before any public release, repository owners should finalize:

1. **OSS License & Third-Party Notice Audit**: Confirm license choice (`LICENSE` file / `pyproject.toml` classifier) and review Rust/Python dependency license obligations (e.g., `rustls`/`ring`/PyArrow).
2. **Package Name & Registry Ownership**: Confirm `binarrow` PyPI namespace reservation and trusted publishing workflow.
3. **Multi-Platform Release Wheel Matrix**: Build and test `manylinux` (`x86_64`, `aarch64`) and Linux `L01` benchmarks/CI workflows (this release candidate was built and verified on `macosx_11_0_arm64`).
4. **System Root Store Option (Post-v0.1)**: Evaluate adding `rustls-platform-verifier` / native certs alongside `webpki-roots` when `tls_ca=None`.
5. **Post-v0.1 Feature Roadmap**: `DECIMAL`/temporal/JSON types, GTID-set multi-host failover resume, compressed `TRANSACTION_PAYLOAD_EVENT`, XA, initial snapshot, and async streams.
