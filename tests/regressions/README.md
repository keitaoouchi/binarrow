# Regression corpus

Minimized binary fixtures deterministically replayed by [crates/binarrow-mysql/tests/b17_regressions.rs](../../crates/binarrow-mysql/tests/b17_regressions.rs):

| File | Target under test | Invariant verified |
|---|---|---|
| `reg01_truncated_rows_varlen.bin` | `parse_table_map` and `decode_rows_into_builder` | A truncated `VARCHAR` length inside `WRITE_ROWS_EVENT_V2` returns `InvalidEvent` without panicking. |
| `reg02_compressed_payload_hdr.bin` | `AsyncBinlogTransport` | A `TRANSACTION_PAYLOAD_EVENT` (type `40`) declaring a 1 GiB body followed by 128 bytes fails with `UnsupportedEvent` before decompression and before reading trailing bytes (`bytes_read <= 24`, `peak_event_buffer_capacity == 0`). |
| `reg03_oversized_event_hdr.bin` | `AsyncBinlogTransport` | An event header declaring `event_size > max_event_bytes` followed by 128 bytes fails with `UnsupportedEvent` before buffer allocation (`bytes_read <= 24`, `peak_event_buffer_capacity == 0`). |
| `reg04_corrupt_token_v1.bin` | `TokenV1::decode_and_verify` | A `BAC1`-magic `TokenV1` payload with a corrupted body or CRC32 fails with `CheckpointError`. |
| `reg05_log_pos_zero_query.bin` | `BinlogFileReader` | A non-synthetic `QUERY_EVENT` carrying `log_pos == 0` fails with `InvalidEvent`. |
| `reg06_missing_xid_binlog.bin` | `BinlogFileReader` and `TransactionTracker` | An uncommitted transaction (`BEGIN`, `TABLE_MAP_EVENT`, `WRITE_ROWS_EVENT_V2` without `XID_EVENT`) leaks zero rows on `finish_eof()`. |
| `reg07_lei24_neg_boundary.bin` | `DecodePlan` and `TransactionTracker` | Signed 24-bit `MEDIUMINT` boundary values (`-8388608`, `-1`, `0`, `8388607`) decode with exact sign extension. |
| `reg08_minimal_row_image.bin` | `BinlogFileReader` and `TransactionTracker` | `UPDATE_ROWS_EVENT_V2` with partial column bitmaps (`binlog_row_image=MINIMAL`) raises `UnsupportedEvent`. |
| `reg09_xa_prepare_event.bin` | `BinlogFileReader` and `TransactionTracker` | `XA_PREPARE_LOG_EVENT` (type `38`) in a binlog stream raises `UnsupportedEvent`. |
| `reg10_null_on_not_null_col.bin` | `measure_rows_event_prealloc` and `decode_rows_into_builder` | A row null-bitmap marking a `NOT NULL` column as SQL `NULL` raises `InvalidEvent` instead of panicking in Arrow `StructArray` construction. |
