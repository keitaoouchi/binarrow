# B01 Transport Decision Record (`mysql/transport`)

- **ID**: `B01` (Preceding: `B00`)
- **Date**: `2026-12-14`
- **Test Strategy Mapping**: `R02`
- **Changed Files**:
  - `crates/binflow-mysql/src/lib.rs`
  - `crates/binflow-mysql/src/transport.rs`
  - `crates/binflow-mysql/tests/b01_transport.rs`
  - `docs/reviews/B01_transport_decision.md`
- **Next Unblocked IDs**: `B11` (`mysql/live`, also waiting on `B04` and `B10`; `B02`, `B04`, `B05`–`B10` remain unblocked along the offline path)

---

## 1. Decision Summary

`mysql_async::BinlogStream` (`mysql_async 0.37.1`) **will NOT be used on binflow's live binary binlog stream path**. Instead, `crates/binflow-mysql` introduces a dedicated, cancel-safe, pre-allocation and pre-decompression bounded wire adapter (`AsyncBinlogTransport<R>` backed by `FrameDecoder`) over any `tokio::io::AsyncRead + Unpin` stream.

In B11 (`mysql/live`), the live connector will drive TLS and replication registration (`COM_REGISTER_SLAVE`, `COM_BINLOG_DUMP` / `COM_BINLOG_DUMP_GTID`) directly over the socket/TLS stream and hand the underlying `AsyncRead + Unpin` stream to `AsyncBinlogTransport<R>`, keeping `mysql_async` out of `binflow-mysql`'s runtime `[dependencies]` (remaining only in `[dev-dependencies]`).

---

## 2. Source Audit Findings (`mysql_async 0.37.1` & `mysql_common 0.37.3`)

Inspection of the cached crate sources verified the exact call paths that prevent `mysql_async::BinlogStream` from guaranteeing pre-allocation bounds or pre-decompression rejection:

### 2.1 Full-Packet Buffering Before Header Inspection
- `mysql_async-0.37.1/src/conn/binlog_stream/mod.rs:137-140`: `BinlogStream::poll_next` awaits `Pin::new(&mut self.read_packet).poll(cx)` to completion before inspecting `packet.first()` (line `142`) or the 19-byte binlog event header.
- `mysql_async-0.37.1/src/io/read_packet.rs:36-57`: `ReadPacket::poll` delegates to `Stream::poll_next` (line `41`), returning an entire reassembled logical MySQL packet as a `PooledBuf` (`Vec<u8>` wrapper; `mysql_async-0.37.1/src/buffer_pool.rs:78`).
- `mysql_async-0.37.1/src/io/mod.rs:68-108` & `317-320`: `Stream` wraps `Framed<Endpoint, PacketCodec>` (both `pub(crate)`), and `PacketCodec::decode` returns the full `PooledBuf` only after `PacketCodecInner::decode` finishes reassembling all chunks (`io/mod.rs:100-107`).
- `mysql_common-0.37.3/src/proto/codec/mod.rs:170-220`: `ChunkDecoder::decode` parses the 4-byte chunk header and buffers chunk bytes into `dst` (`PooledBuf`) until a short chunk (`< MAX_PAYLOAD_LEN = 0xFFFFFF`) or 0-byte terminator arrives. Its only size guard is `dst.as_ref().len() + chunk_len.get() > max_allowed_packet` (`codec/mod.rs:180`), which checks the *wire packet* against connection `max_allowed_packet` (defaulting to `4 MiB` via `DEFAULT_MAX_ALLOWED_PACKET` or up to server `@@max_allowed_packet`, `mysql_async-0.37.1/src/conn/mod.rs:1136-1144`), not the binlog v4 header's `event_size` or `event_type`, and after `tokio_util::codec::Framed` has already buffered wire bytes into `BytesMut`.
- `mysql_common-0.37.3/src/proto/codec/mod.rs:435-443`: If wire compression is enabled, `CompPacketCodec` eagerly allocates two `4 MiB` `BytesMut` buffers (`in_buf`, `out_buf`).

### 2.2 Uncapped Allocation and Panic Risk in `Event::read`
- `mysql_async-0.37.1/src/conn/binlog_stream/mod.rs:163-165`: Once the entire packet is already in memory, `&packet[1..]` is passed to `self.esr.read(event_data)`.
- `mysql_common-0.37.3/src/binlog/events/mod.rs:123-128`: `Event::read` reads the 19-byte header and immediately executes:
  - Line `127`: `let mut data = vec![0_u8; (S(header.event_size() as usize) - S(binlog_header_len)).0];` — allocates a second `Vec<u8>` up to `u32::MAX - 19` with no `max_event_bytes` check.
  - Line `128`: `input.read_exact(&mut data).unwrap();` — panics if packet/file payload is shorter than `header.event_size()`.

### 2.3 Mandatory Uncapped Decompression of `TRANSACTION_PAYLOAD_EVENT`
- `mysql_async-0.37.1/src/conn/binlog_stream/mod.rs:167-175`: Inside `BinlogStream::poll_next`, as soon as `event.header().event_type_raw() == EventType::TRANSACTION_PAYLOAD_EVENT as u8` (`40`), `BinlogStream` immediately executes `event.read_event::<TransactionPayloadEvent<'_>>()` and `e.danger_decompress()` (line `171`) **before** yielding `Poll::Ready(Some(Ok(event)))` to the caller (line `175`). Errors in `read_event` are silently ignored (`line 172`).
- `mysql_common-0.37.3/src/binlog/events/transaction_payload_event.rs:221-233`: `TransactionPayloadEvent::danger_decompress` allocates `vec![0_u8; self.uncompressed_size.0 as usize]` directly from the wire-controlled `uncompressed_size` (`line 225`), calls `zstd::stream::copy_decode` (`line 226`), and silently returns `Vec::new()` on decompression failure (`line 229`).
- `mysql_common-0.37.3/src/binlog/events/transaction_payload_event.rs:308`: `TransactionPayloadEvent::deserialize` calls `TransactionPayloadCompressionType::try_from(val).unwrap()`, panicking on unknown compression IDs.

**Conclusion**: Because `mysql_async::BinlogStream` encapsulates `ReadPacket`/`Stream`, buffers complete wire packets before exposing bytes, copies into `Event::data`, and calls `danger_decompress()` before yielding `TRANSACTION_PAYLOAD_EVENT`, it cannot satisfy `DECISIONS.md` §3.1 or `R02`.

---

## 3. `transport.rs` Adapter Architecture

`crates/binflow-mysql/src/transport.rs` implements:

- **`AsyncBinlogTransport<R>`** (`R: AsyncRead + Unpin`) holding **`FrameDecoder`** and returning **`RawBinlogFrame`** + **`TransportStats`** (`bytes_read`, `peak_event_buffer_capacity`, `events_decoded`).
- **Pre-allocation stack inspection (`<= 24` wire bytes)**:
  1. Reads the 4-byte MySQL physical packet header `[u24 LE chunk_len, u8 seq_id]` into a stack `[u8; 4]`, verifying `seq_id` continuity (`wrapping_add(1)`).
  2. For initial packets (`chunk_len == 0` -> immediate `InvalidEvent`; `1 <= chunk_len < 20` -> reads 1 status byte first):
     - `0x00` with `chunk_len < 20`: immediate `BinflowError::InvalidEvent` (5 wire bytes read, 0 heap allocation).
     - `0xfe` with `chunk_len < 8`: consumes remaining `0..=6` bytes into a stack `[u8; 7]` and returns `Ok(None)`. `0xfe` with `chunk_len >= 8` returns `BinflowError::SourceError`.
     - `0xff`: reads up to `MAX_ERR_CAPTURE_BYTES` (`2048`) bytes and parses error code, optional `#SQLSTATE`, and lossy UTF-8 message safely into `BinflowError::SourceError` without panicking or allocating huge error buffers.
  3. For `chunk_len >= 20`, reads `[status_byte, 19-byte v4 header]` into a fixed `[u8; 20]` stack array (`24` wire bytes total, `0` heap bytes allocated for event payload) and validates in order:
     - `event_type == 40` (`TRANSACTION_PAYLOAD_EVENT`) -> immediate `BinflowError::UnsupportedEvent` before reading any body bytes or decompressing.
     - `event_size < 19` -> immediate `BinflowError::InvalidEvent`.
     - `event_size > max_event_bytes` -> immediate `BinflowError::oversized_event(event_size, max_event_bytes)` (`UnsupportedEvent` naming both values).
     - First-chunk consistency: if `chunk_len < 0xFFFFFF`, requires `chunk_len - 1 == event_size`; if `chunk_len == 0xFFFFFF`, requires `chunk_len - 1 <= event_size`. Mismatches reject immediately with `InvalidEvent` and `0` payload allocation.
- **Incremental bounded buffer growth**:
  - Event payload `Vec<u8>` grows via `reserve_exact` in capped `<= 65_536`-byte (`BUFFER_RESERVE_STEP_BYTES`) windows (`ensure_event_window`), never reserving full `event_size` upfront before bytes arrive and never doubling past `event_size`.
- **Standard MySQL multi-packet reassembly**:
  - Splits at `MYSQL_MAX_PACKET_LEN = 0x00FF_FFFF`: the `0x00` OK-marker exists only at byte 0 of chunk 0; continuation chunks carry raw event continuation bytes directly and enforce `seq_id` continuity and `sum(chunk_lens) - 1 == event_size`, including the mandatory trailing `0`-byte physical packet when `1 + event_size` is an exact multiple of `0x00FF_FFFF`.
- **Cancel safety**:
  - `next_raw_event()` drives `FrameDecoder::poll_next` via `std::future::poll_fn`. All partial headers, prefix buffers, chunk counters, and incremental `Vec<u8>` state live inside `FrameDecoder`, so dropping the future on `tokio::time::timeout` never loses bytes or corrupts framing.
  - Unexpected EOF (at packet boundary without `0xfe`, mid-header, mid-body, or missing continuation/terminator chunk) returns `BinflowError::SourceError` / `InvalidEvent` cleanly without panicking.

---

## 4. Verification & Evidence

### Commands Executed
1. `cargo fmt --all -- --check` — **PASS** (exit code 0)
2. `cargo clippy -p binflow-mysql --all-targets -- -D warnings` — **PASS** (exit code 0; note: pre-existing manifest unused-dependency warnings exist in `crates/binflow-mysql/Cargo.toml` for B11 TLS/URL crates as scaffolded in B00)
3. `cargo test -p binflow-mysql` — **PASS** (1 unit test + 6 integration tests in `tests/b01_transport.rs`, 0 failed, 0 ignored)

### Measured Test Evidence (`tests/b01_transport.rs`)
- `r02_rejects_oversized_event_before_allocation`: verified rejection at `max_event_bytes + 1` (`1025` vs `1024`, and `67_108_865` vs `67_108_864`) with `BinflowError::UnsupportedEvent` naming both sizes, `bytes_read <= 24`, `max_requested_len <= 20`, and `peak_event_buffer_capacity == 0`.
- `r02_rejects_compressed_event_before_decompression`: verified rejection of `TRANSACTION_PAYLOAD_EVENT` (type 40) with invalid Zstd payload bytes for both 100 MiB claimed size and `< 1 KiB` payload (well below `max_event_bytes`), reading `<= 24` wire bytes with `peak_event_buffer_capacity == 0`.
- `r02_handles_exact_max_event_bytes_and_17mib_multipacket`: verified byte-for-byte payload equality at `19`, `max_event_bytes - 1`, `max_event_bytes`, `0xFFFFFF - 1` (`16_777_214` bytes + trailing 0-byte terminator chunk), and `17 MiB` (`17_825_792` bytes split across `0xFFFFFF` + continuation), with `peak_event_buffer_capacity <= event_size` (no exponential `2x` overshooting), and verified a `10 MiB` header truncated after 100 bytes caps `peak_event_buffer_capacity <= 65_536`.
- `r02_preserves_state_across_timeout_and_1byte_chunks`: verified repeated `tokio::time::timeout` cancellations over a 1-byte-per-poll `AsyncRead` across wire headers, status byte, binlog header, body, multi-packet continuation header, and `0xfe` EOF packet recover zero-loss identical frames; verified clean EOF truncation errors across all 6 truncation points without panic.
- `handles_mysql_err_eof_and_short_packets_safely` & `rejects_length_mismatches_and_enforces_seq_id_wrapping`: verified `0xff` ERR parsing (including truncated and 50 KB capped ERR), `0xfe` EOF (`< 8` vs `>= 8`), `< 20` packet length, `event_size < 19`, chunk/event length mismatches, non-zero terminator after `0xFFFFFF - 1`, and `seq_id` `255 -> 0` wrapping / desync detection.

### Unverified / Deferred Scope
- Live TCP/TLS connection and replication handshake against MySQL 8.0 / 8.4 servers (`L01`, TLS certificate validation, `COM_REGISTER_SLAVE`, `COM_BINLOG_DUMP`) are intentionally deferred to **B11 (`mysql/live`)**, which depends on `B01`, `B04`, and `B10`.
