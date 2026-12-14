# Binarrow v0.1 Benchmark Baseline (`B18`)

- **Timestamp (UTC)**: `2026-12-14T08:58:06Z`
- **Git Commit**: `719f0f40258530fc42b9599311d877b4bf2d2842`
- **Host**: `macOS-27.2.1-arm64-arm-64bit` / `Apple M4 Pro` (14 CPUs, RAM `65536.00 MiB`, load avg `[4.216796875, 2.8974609375, 2.50537109375]`)
- **Versions & Flags**: Python `3.12.16`, PyArrow `26.0.1`, binarrow `0.1.0`, build `release (maturin develop --release --features bench)`
- **Live MySQL Tuning (`W3/W6/L3/L4`)**: Docker `mysql:8.0` with `innodb_flush_log_at_trx_commit=2`, `sync_binlog=0`, `binlog_format=ROW`, `binlog_row_image=FULL`, `binlog_row_metadata=FULL`, `binlog_checksum=CRC32` over TLS.

> **Baseline Note**: This is the initial benchmark baseline for `binarrow` v0.1 (`IMPLEMENTATION_PLAN.md` §4.4). No prior baseline release existed; self-consistency (`w1_aa_stability.csv`) and architectural path comparisons (`Row API DTO` vs `Direct Arrow`, `100-col Full+Select` vs `Direct 2-col Projection`) are validated with `perf_gate.py`.

## Benchmark Checklist Summary (`benchmark-checklist`)

1. **Limiter**: Layer 1 `W1` direct decode (`1101.9 MiB/s` output, `36,076,504 rows/s`) is single-core CPU-bound on Arrow `StructBuilder` / buffer copies; `row_api` (`82.6 MiB/s`) is limited by per-row `Vec<DtoCell>` + `Vec<u8>` heap allocations. Layer 4 live continuous delivery (`8,884 tx/s`) is limited by single-socket loopback TLS commit RTT + batch accumulation (`linger_ms=5`, `target_transactions=64`) and SQLite `DELETE/FULL` commit sync.
2. **Tuning**: Extension compiled with `--release`; Python `Stream`/`Pipeline` tuned at `target_transactions=64, linger_ms=5`; live MySQL explicitly tuned with `sync_binlog=0` / `innodb_flush_log_at_trx_commit=2` (recorded above).
3. **Limits / Arithmetic**: Verified `output_bytes`, `input_bytes`, row counts, and SHA-256 parity across all workloads cleanly within physical core & loopback memory bandwidth.
4. **Errors & Correctness**: `0` errors across every measured trial; canonical `logical_sha256` verified byte-identical outside timed sections across `direct`, `direct_full_then_select`, and `row_api`.
5. **Repeatability**: All `perf_gate.py` CSVs collected 3 warmups + 15 interleaved `(A, B)` pairs alternating order (`base` vs `candidate`), reporting exact median & 96.5% binomial CI ratios (`ratios[3], ratios[7], ratios[11]`).
6. **End-to-End Share**: Layer 1–4 measured separately; Arrow C Data Interface boundary export (Layer 2) takes microseconds/sub-millisecond on warm Rust `CoreChangeSet`s, a small fraction of end-to-end live MySQL replication delivery + checkpoint save.
7. **Work Happened**: Every timed region forces complete row decoding into Arrow arrays, materializes C-Data `ChangeSet`s validated & summed in Python, or writes/delivers/saves all 10,000 committed MySQL rows.

## Layer 1 — In-Memory Decode (`direct` vs `row_api` vs `full_then_select`)

| Workload & Mode | Median Wall (ms) | Median CPU (ms) | Rows/s | Input MiB/s | Output MiB/s | Errors |
|---|---:|---:|---:|---:|---:|---:|
| `W1 (32,768 rows, <=32B BLOB) — direct` | 0.908 | 0.910 | 36,076,504 | 755.56 | 1101.90 | 0 |
| `W1 (32,768 rows, <=32B BLOB) — row_api DTO` | 12.704 | 12.752 | 2,579,396 | 54.02 | 82.62 | 0 |
| `W2 (8,192 rows, <=2KB BLOB) — direct` | 1.029 | 1.030 | 7,964,680 | 7121.96 | 7195.79 | 0 |
| `W2 (8,192 rows, <=2KB BLOB) — row_api DTO` | 4.208 | 4.263 | 1,946,710 | 1740.73 | 1770.35 | 0 |
| `W3 single commit @1024` | 0.029 | 0.031 | 34,810,987 | 730.53 | 1090.29 | 0 |
| `W3 1,024 individual commits @64` | 1.289 | 1.299 | 794,491 | 153.68 | 141.74 | 0 |
| `W3 1,024 individual commits @1` | 2.901 | 3.585 | 352,951 | 68.27 | 297.56 | 0 |
| `W4 int 100->2 projected direct` | 0.847 | 0.848 | 2,418,183 | 954.14 | 40.16 | 0 |
| `W4 int 100->2 full+select` | 1.608 | 1.610 | 1,273,995 | 502.68 | 21.16 | 0 |
| `W4 varlen/NULL 100->2 projected direct` | 1.126 | 1.128 | 1,818,154 | 1156.39 | 43.53 | 0 |
| `W4 varlen/NULL 100->2 full+select` | 2.542 | 2.545 | 805,572 | 512.37 | 19.29 | 0 |
| `W5 alternating (2,048 spans)` | 0.493 | 0.499 | 4,153,813 | 225.54 | 239.33 | 0 |
| `W5 contiguous (2 spans)` | 0.064 | 0.066 | 31,854,663 | 667.37 | 985.60 | 0 |
| `W6 all-excluded (10,000 skipped rows)` | 0.032 | 0.033 | 312,090,381 | 6716.50 | 158.94 | 0 |

## `perf_gate.py` 15-Pair Results (3 Warmups + 15 Interleaved Pairs)

| Gate Comparison (`base` -> `candidate`) | Median Ratio | 96.5% CI `[ratios[3], ratios[11]]` | `perf_gate.py` Verdict (Exit) |
|---|---:|---|---|
| `w1_aa_stability` (`benchmarks/results/w1_aa_stability.csv`) | 1.0036 | `[0.9946, 1.0078]` | `{"status": "pass", "median_ratio": 1.003586373106395, "lower": 0.9946484222284279, "upper": 1.0077788581747467}` (exit 0) |
| `w1_rowapi_vs_direct` (`benchmarks/results/w1_rowapi_vs_direct.csv`) | 0.0724 | `[0.0722, 0.0730]` | `{"status": "pass", "median_ratio": 0.07242548848935979, "lower": 0.07216670130777839, "upper": 0.07295721456826924}` (exit 0) |
| `w4_int_full_vs_projected` (`benchmarks/results/w4_int_full_vs_projected.csv`) | 0.5173 | `[0.5085, 0.5564]` | `{"status": "pass", "median_ratio": 0.5173280159275007, "lower": 0.5084900631995736, "upper": 0.5563920157068063}` (exit 0) |
| `w4_varlen_full_vs_projected` (`benchmarks/results/w4_varlen_full_vs_projected.csv`) | 0.4357 | `[0.4282, 0.4399]` | `{"status": "pass", "median_ratio": 0.4356879464324087, "lower": 0.4281961292801229, "upper": 0.43988309352517985}` (exit 0) |

## Layer 2 — Python Arrow C-Data Boundary (`export_all` + `gc.collect`)

| Case | ChangeSets | Rows | Spans | Export+Inspect Median (ms) | Release+GC Median (ms) |
|---|---:|---:|---:|---:|---:|
| `W1_single_changeset_32768` | 1 | 32768 | 1 | 0.012 | 0.871 |
| `W3_1_changeset_1024` | 1 | 1024 | 1024 | 0.011 | 0.845 |
| `W3_64_changesets_1024` | 64 | 1024 | 1024 | 0.571 | 0.977 |
| `W4_int_100cols` | 1 | 2048 | 1 | 0.063 | 0.860 |
| `W4_int_projected_2cols` | 1 | 2048 | 1 | 0.011 | 0.843 |
| `W5_contiguous_2spans` | 1 | 2048 | 2 | 0.015 | 0.843 |
| `W5_alternating_2048spans` | 1 | 2048 | 2048 | 0.015 | 0.842 |

## Layer 3 — Live MySQL 8.0 TLS Replay (8,192 Rows: Warm vs Cold Connect)

- **Warm Direct `binarrow`**: median `0.94 ms` (min `0.84`, max `1.59`)
- **Warm `mysql_common` Row API**: median `4.67 ms`
- **Cold Connect + Replay `binarrow` (separate series)**: median `4.67 ms`
- **Cold Connect + Replay `mysql_common` Row API**: median `8.89 ms`

## Layer 4 — Continuous Delivery (10,000 Individual Committed Txs, Single Monotonic Clock)

| Runner (10,000 committed txs, `BatchPolicy(tx=64, linger=5ms)`) | Tx/s | Commit->Deliver p50 / p99 (ms) | Commit->Save p50 / p99 (ms) | End-to-End Send->Save p50 / p99 (ms) | Errors |
|---|---:|---:|---:|---:|---:|
| `manual_loop` (177 batches) | 7,933 | 3.57 / 11.88 | 5.14 / 19.06 | 5.26 / 19.19 | 0 |
| `pipeline` (164 batches) | 8,884 | 3.37 / 7.11 | 4.97 / 8.91 | 5.08 / 9.06 | 0 |

## `W6` Isolated Peak RSS & Lag Measurements

| Case | Key Observation | Isolated Process Peak RSS |
|---|---|---:|
| `retained_slice` (`W3_individual` 64 batches, 1-row slices kept, `ChangeSet`s GC'd) | 64 slices valid | 49.34 MiB |
| `all_excluded` (`10,000` unsubscribed rows) | 40 empty commits, `span_count=0`, output=5340 B | 47.38 MiB |
| `live_17mib_and_slow_sink` (17 MiB LONGBLOB + 2ms slow sink over 64 txs) | 17 MiB verified in 0.043s; 64-tx slow sink 0.198s | 153.59 MiB |
