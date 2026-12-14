# B17 Regression Corpus

Minimized binary regression artifacts deterministically replayed by `crates/binarrow-mysql/tests/b17_regressions.rs`:

| File | Target | Guarded Invariant |
|---|---|---|
| `reg01_truncated_rows_varlen.bin` | `parse_table_map` + `decode_rows_into_builder` | Truncated `VARCHAR` varlen length inside `WRITE_ROWS_EVENT_V2` returns `InvalidEvent` without panic (`R01`). |
| `reg02_compressed_payload_hdr.bin` | `AsyncBinlogTransport` | `TRANSACTION_PAYLOAD_EVENT` (type `40`) with 1 GiB declared header followed by 128 trailing payload bytes rejects `UnsupportedEvent` pre-decompression before reading trailing bytes (`bytes_read <= 24`, `peak_event_buffer_capacity == 0`) (`R02`). |
| `reg03_oversized_event_hdr.bin` | `AsyncBinlogTransport` | Event declaring `event_size > max_event_bytes` followed by 128 trailing payload bytes rejects `UnsupportedEvent` pre-allocation before reading trailing bytes (`bytes_read <= 24`, `peak_event_buffer_capacity == 0`) (`R02`). |
| `reg04_corrupt_token_v1.bin` | `TokenV1::decode_and_verify` | Real `BAC1`-magic `TokenV1` payload with corrupted CRC32/body fails with `CheckpointError` (`T03`). |
| `reg05_log_pos_zero_query.bin` | `BinlogFileReader` | Non-synthetic `QUERY_EVENT` carrying `log_pos == 0` fails with `InvalidEvent` (`R01`). |
| `reg06_missing_xid_binlog.bin` | `BinlogFileReader` + `TransactionTracker` | Truncated transaction (`BEGIN + TABLE_MAP + WRITE_ROWS` without `XID_EVENT`) leaks 0 rows on `finish_eof()` (`R01`, `T01`). |
| `reg07_lei24_neg_boundary.bin` | `DecodePlan` + `TransactionTracker` | Signed `MEDIUMINT` boundary values (`-8388608`, `-1`, `0`, `8388607`) decode with exact sign extension (`D01`). |
| `reg08_minimal_row_image.bin` | `BinlogFileReader` + `TransactionTracker` | `UPDATE_ROWS_EVENT_V2` with partial before/after column bitmaps (`binlog_row_image=MINIMAL`) rejects `UnsupportedEvent` (`T04`). |
| `reg09_xa_prepare_event.bin` | `BinlogFileReader` + `TransactionTracker` | `XA_PREPARE_LOG_EVENT` (type `38`) inside a binlog stream rejects `UnsupportedEvent` (`T04`). |
| `reg10_null_on_not_null_col.bin` | `measure_rows_event_prealloc` + `decode_rows_into_builder` | `RowsEvent` marking a `NOT NULL` column (`id`) as SQL `NULL` in row null-bitmap rejects `InvalidEvent` without Arrow `StructArray` panic (`R01`, `D01`). |
