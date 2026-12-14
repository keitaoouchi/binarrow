use std::{
    cmp::min,
    io::Cursor,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use binarrow_core::BinarrowError;
use binarrow_mysql::{
    AsyncBinlogTransport, BINLOG_HEADER_LEN, BUFFER_RESERVE_STEP_BYTES, DEFAULT_MAX_EVENT_BYTES,
    MYSQL_MAX_PACKET_LEN, TRANSACTION_PAYLOAD_EVENT_TYPE,
};
use bytes::BytesMut;
use mysql_common::{
    binlog::{
        consts::{EventType, TransactionPayloadCompressionType},
        events::TransactionPayloadEvent,
    },
    proto::{codec::packet_to_chunks, MySerialize},
};
use tokio::io::{AsyncRead, ReadBuf};

/// Builds a 19-byte MySQL binlog v4 header.
fn make_binlog_header(event_type: u8, event_size: u32, log_pos: u32) -> [u8; BINLOG_HEADER_LEN] {
    let mut hdr = [0u8; BINLOG_HEADER_LEN];
    hdr[0..4].copy_from_slice(&1_700_000_000u32.to_le_bytes()); // timestamp
    hdr[4] = event_type;
    hdr[5..9].copy_from_slice(&42u32.to_le_bytes()); // server_id
    hdr[9..13].copy_from_slice(&event_size.to_le_bytes());
    hdr[13..17].copy_from_slice(&log_pos.to_le_bytes());
    hdr[17..19].copy_from_slice(&0u16.to_le_bytes()); // flags
    hdr
}

/// Builds a synthetic raw binlog event (`[19-byte header | patterned body]`) of exact `event_size`.
fn make_synthetic_binlog_event(event_type: u8, event_size: usize, log_pos: u32) -> Vec<u8> {
    assert!(event_size >= BINLOG_HEADER_LEN);
    let mut event = Vec::with_capacity(event_size);
    event.extend_from_slice(&make_binlog_header(
        event_type,
        u32::try_from(event_size).unwrap(),
        log_pos,
    ));
    for i in BINLOG_HEADER_LEN..event_size {
        event.push(((i * 31 + 7) & 0xff) as u8);
    }
    event
}

/// Encodes a logical MySQL payload into standard wire chunks (`<= 0xFFFFFF` + 0-byte terminator).
fn encode_mysql_wire_packet(seq_id: u8, logical_payload: &[u8]) -> (Vec<u8>, u8) {
    let mut dst = BytesMut::new();
    let mut slice = logical_payload;
    let next_seq = packet_to_chunks(seq_id, &mut slice, &mut dst);
    (dst.to_vec(), next_seq)
}

/// Encodes a binlog event (`[0x00 | raw_event_bytes]`) onto the MySQL wire protocol.
fn encode_binlog_wire_event(seq_id: u8, raw_event: &[u8]) -> (Vec<u8>, u8) {
    let mut logical = Vec::with_capacity(1 + raw_event.len());
    logical.push(0x00);
    logical.extend_from_slice(raw_event);
    encode_mysql_wire_packet(seq_id, &logical)
}

/// Writes a single raw physical MySQL packet chunk `[u24 LE len, seq_id, payload]`.
fn push_raw_chunk(dst: &mut Vec<u8>, seq_id: u8, payload: &[u8]) {
    let len = payload.len();
    assert!(len <= MYSQL_MAX_PACKET_LEN);
    let len_bytes = (len as u32).to_le_bytes();
    dst.extend_from_slice(&len_bytes[..3]);
    dst.push(seq_id);
    dst.extend_from_slice(payload);
}

/// Writes only a 4-byte MySQL physical packet header `[u24 LE declared_len, seq_id]`.
fn push_chunk_header_only(dst: &mut Vec<u8>, declared_len: usize, seq_id: u8) {
    assert!(declared_len <= MYSQL_MAX_PACKET_LEN);
    let len_bytes = (declared_len as u32).to_le_bytes();
    dst.extend_from_slice(&len_bytes[..3]);
    dst.push(seq_id);
}

/// `AsyncRead` wrapper tracking exact wire bytes read and maximum read request size.
struct TrackingReader<R> {
    inner: R,
    bytes_read: usize,
    max_requested_len: usize,
    max_chunk_returned: usize,
}

impl<R> TrackingReader<R> {
    fn new(inner: R, max_chunk_returned: usize) -> Self {
        Self {
            inner,
            bytes_read: 0,
            max_requested_len: 0,
            max_chunk_returned,
        }
    }

    fn bytes_read(&self) -> usize {
        self.bytes_read
    }

    fn max_requested_len(&self) -> usize {
        self.max_requested_len
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for TrackingReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let req_len = buf.remaining();
        if req_len > self.max_requested_len {
            self.max_requested_len = req_len;
        }
        let cap = min(req_len, self.max_chunk_returned);
        let mut temp = vec![0u8; cap];
        let mut temp_buf = ReadBuf::new(&mut temp);
        match Pin::new(&mut self.inner).poll_read(cx, &mut temp_buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Ready(Ok(())) => {
                let filled = temp_buf.filled();
                buf.put_slice(filled);
                self.bytes_read += filled.len();
                Poll::Ready(Ok(()))
            }
        }
    }
}

#[derive(Debug)]
struct ControlledState {
    data: Vec<u8>,
    pos: usize,
    allow_until: usize,
    max_per_poll: usize,
    waker: Option<Waker>,
}

/// Deterministic gated `AsyncRead` that stalls with `Poll::Pending` whenever `pos == allow_until`
/// so `tokio::time::timeout` cancellations can be forced at exact byte boundaries.
#[derive(Clone)]
struct ControlledReader {
    state: Arc<Mutex<ControlledState>>,
}

impl ControlledReader {
    fn new(data: Vec<u8>, max_per_poll: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(ControlledState {
                data,
                pos: 0,
                allow_until: 0,
                max_per_poll,
                waker: None,
            })),
        }
    }

    fn allow_more(&self, delta: usize) {
        let mut guard = self.state.lock().unwrap();
        guard.allow_until = min(guard.data.len(), guard.allow_until + delta);
        if let Some(w) = guard.waker.take() {
            w.wake();
        }
    }

    fn allow_all(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.allow_until = guard.data.len();
        if let Some(w) = guard.waker.take() {
            w.wake();
        }
    }

    fn position(&self) -> usize {
        self.state.lock().unwrap().pos
    }
}

impl AsyncRead for ControlledReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let mut guard = self.state.lock().unwrap();
        if guard.pos >= guard.data.len() {
            return Poll::Ready(Ok(()));
        }
        if guard.pos >= guard.allow_until {
            guard.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let avail = guard.allow_until - guard.pos;
        let to_copy = min(min(avail, buf.remaining()), guard.max_per_poll);
        let start = guard.pos;
        let end = start + to_copy;
        let slice = &guard.data[start..end];
        buf.put_slice(slice);
        guard.pos = end;
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn r02_rejects_oversized_event_before_allocation() {
    let max_event_bytes = 1024;
    let oversized_len = max_event_bytes + 1;
    let event = make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, oversized_len, 500);
    let (wire, _) = encode_binlog_wire_event(1, &event);

    let reader = TrackingReader::new(Cursor::new(wire), usize::MAX);
    let mut transport = AsyncBinlogTransport::new(reader, max_event_bytes);

    let err = transport.next_raw_event().await.unwrap_err();
    match &err {
        BinarrowError::UnsupportedEvent(msg) => {
            assert!(
                msg.contains(&oversized_len.to_string()),
                "error should include event size: {msg}"
            );
            assert!(
                msg.contains(&max_event_bytes.to_string()),
                "error should include max_event_bytes: {msg}"
            );
        }
        other => panic!("expected UnsupportedEvent, got {other:?}"),
    }

    let stats = transport.stats();
    assert!(
        stats.bytes_read <= 24,
        "must stop at header <= 24 bytes, read {}",
        stats.bytes_read
    );
    assert!(
        transport.get_ref().bytes_read() <= 24,
        "underlying reader must read <= 24 bytes, read {}",
        transport.get_ref().bytes_read()
    );
    assert!(
        transport.get_ref().max_requested_len() <= 20,
        "transport must never pass oversized ReadBuf before validation, got {}",
        transport.get_ref().max_requested_len()
    );
    assert_eq!(stats.peak_event_buffer_capacity, 0);
    assert_eq!(stats.events_decoded, 0);

    // Also verify default 64 MiB + 1 header claiming huge size is rejected at <= 24 wire bytes.
    let huge_size = DEFAULT_MAX_EVENT_BYTES + 1;
    let mut huge_wire = Vec::new();
    push_chunk_header_only(&mut huge_wire, MYSQL_MAX_PACKET_LEN, 1);
    huge_wire.push(0x00);
    huge_wire.extend_from_slice(&make_binlog_header(
        EventType::WRITE_ROWS_EVENT as u8,
        huge_size as u32,
        1234,
    ));
    huge_wire.extend_from_slice(&[0xAA; 256]);

    let huge_reader = TrackingReader::new(Cursor::new(huge_wire), usize::MAX);
    let mut huge_transport = AsyncBinlogTransport::new(huge_reader, DEFAULT_MAX_EVENT_BYTES);
    let huge_err = huge_transport.next_raw_event().await.unwrap_err();
    assert!(matches!(huge_err, BinarrowError::UnsupportedEvent(_)));
    assert!(huge_err.to_string().contains(&huge_size.to_string()));
    assert!(huge_err
        .to_string()
        .contains(&DEFAULT_MAX_EVENT_BYTES.to_string()));
    assert_eq!(huge_transport.stats().bytes_read, 24);
    assert_eq!(huge_transport.get_ref().bytes_read(), 24);
    assert_eq!(huge_transport.stats().peak_event_buffer_capacity, 0);
}

#[tokio::test]
async fn r02_rejects_compressed_event_before_decompression() {
    // Case A: TRANSACTION_PAYLOAD_EVENT claiming 100 MiB with trailing invalid zstd bytes.
    let claimed_100_mib: u32 = 100 * 1024 * 1024;
    let mut wire_100_mib = Vec::new();
    push_chunk_header_only(&mut wire_100_mib, MYSQL_MAX_PACKET_LEN, 1);
    wire_100_mib.push(0x00);
    wire_100_mib.extend_from_slice(&make_binlog_header(
        TRANSACTION_PAYLOAD_EVENT_TYPE,
        claimed_100_mib,
        777,
    ));
    // Trailing invalid zstd payload bytes that must never be read or decompressed.
    wire_100_mib.extend_from_slice(&[0xff, 0x00, 0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe]);

    let reader_a = TrackingReader::new(Cursor::new(wire_100_mib), usize::MAX);
    let mut transport_a = AsyncBinlogTransport::new(reader_a, DEFAULT_MAX_EVENT_BYTES);
    let err_a = transport_a.next_raw_event().await.unwrap_err();
    assert!(
        matches!(err_a, BinarrowError::UnsupportedEvent(_)),
        "expected UnsupportedEvent, got {err_a:?}"
    );
    assert!(transport_a.stats().bytes_read <= 24);
    assert!(transport_a.get_ref().bytes_read() <= 24);
    assert_eq!(transport_a.stats().peak_event_buffer_capacity, 0);
    assert_eq!(transport_a.stats().events_decoded, 0);

    // Case B: Small TRANSACTION_PAYLOAD_EVENT (well under max_event_bytes) serialized with
    // TransactionPayloadEvent claiming 100 MiB uncompressed_size + invalid zstd bytes.
    // Must still be rejected on event_type == 40 at <= 24 wire bytes before buffering/decompression.
    let bogus_zstd = vec![0x28, 0xb5, 0x2f, 0xfd, 0x00, 0xff, 0xff, 0xaa, 0xbb];
    let tpe = TransactionPayloadEvent::new(
        bogus_zstd.len() as u64,
        TransactionPayloadCompressionType::ZSTD,
        u64::from(claimed_100_mib),
        bogus_zstd,
    );
    let mut body = Vec::new();
    tpe.serialize(&mut body);
    let total_event_size = BINLOG_HEADER_LEN + body.len();
    assert!(total_event_size < 1024);

    let mut raw_event = Vec::with_capacity(total_event_size);
    raw_event.extend_from_slice(&make_binlog_header(
        TRANSACTION_PAYLOAD_EVENT_TYPE,
        total_event_size as u32,
        888,
    ));
    raw_event.extend_from_slice(&body);
    let (wire_small, _) = encode_binlog_wire_event(1, &raw_event);

    let reader_b = TrackingReader::new(Cursor::new(wire_small), usize::MAX);
    let mut transport_b = AsyncBinlogTransport::new(reader_b, DEFAULT_MAX_EVENT_BYTES);
    let err_b = transport_b.next_raw_event().await.unwrap_err();
    assert!(matches!(err_b, BinarrowError::UnsupportedEvent(_)));
    assert_eq!(transport_b.stats().bytes_read, 24);
    assert_eq!(transport_b.get_ref().bytes_read(), 24);
    assert_eq!(transport_b.stats().peak_event_buffer_capacity, 0);
}

#[tokio::test]
async fn r02_handles_exact_max_event_bytes_and_17mib_multipacket() {
    // 1. max_event_bytes - 1, max_event_bytes, max_event_bytes + 1 (and minimum 19-byte event).
    let cap = 2048;
    let ev_min = make_synthetic_binlog_event(EventType::STOP_EVENT as u8, 19, 100);
    let ev_under = make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, cap - 1, 200);
    let ev_exact = make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, cap, 300);
    let ev_over = make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, cap + 1, 400);

    let mut stream_bytes = Vec::new();
    let (w0, seq) = encode_binlog_wire_event(1, &ev_min);
    stream_bytes.extend_from_slice(&w0);
    let (w1, seq) = encode_binlog_wire_event(seq, &ev_under);
    stream_bytes.extend_from_slice(&w1);
    let (w2, seq) = encode_binlog_wire_event(seq, &ev_exact);
    stream_bytes.extend_from_slice(&w2);
    let (w3, _) = encode_binlog_wire_event(seq, &ev_over);
    stream_bytes.extend_from_slice(&w3);

    let reader = TrackingReader::new(Cursor::new(stream_bytes), 4096);
    let mut transport = AsyncBinlogTransport::new(reader, cap).with_expected_seq_id(1);

    let f0 = transport.next_raw_event().await.unwrap().unwrap();
    assert_eq!(f0.as_bytes(), ev_min.as_slice());
    assert_eq!(f0.seq_id, 1);
    assert_eq!(f0.wire_bytes, 4 + 1 + 19);

    let f1 = transport.next_raw_event().await.unwrap().unwrap();
    assert_eq!(f1.as_bytes(), ev_under.as_slice());

    let f2 = transport.next_raw_event().await.unwrap().unwrap();
    assert_eq!(f2.as_bytes(), ev_exact.as_slice());
    assert_eq!(transport.stats().events_decoded, 3);
    assert!(transport.stats().peak_event_buffer_capacity <= cap);

    let bytes_before_over = transport.stats().bytes_read;
    let peak_before_over = transport.stats().peak_event_buffer_capacity;
    let err = transport.next_raw_event().await.unwrap_err();
    assert!(matches!(err, BinarrowError::UnsupportedEvent(_)));
    assert!(err.to_string().contains(&(cap + 1).to_string()));
    assert!(err.to_string().contains(&cap.to_string()));
    assert_eq!(transport.stats().bytes_read - bytes_before_over, 24);
    assert_eq!(
        transport.stats().peak_event_buffer_capacity,
        peak_before_over
    );

    // 2. Exact 0xFFFFFF - 1 (16_777_214) byte event: logical packet is exact 0xFFFFFF,
    //    requiring a trailing 0-byte physical packet terminator on the wire.
    let exact_split_size = MYSQL_MAX_PACKET_LEN - 1;
    let ev_boundary =
        make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, exact_split_size, 5000);
    let (mut wire_boundary, next_seq) = encode_binlog_wire_event(0, &ev_boundary);
    assert_eq!(
        next_seq, 2,
        "must emit 2 chunks including 0-byte terminator"
    );
    // Append EOF after the boundary event to verify the 0-byte terminator was cleanly consumed.
    push_raw_chunk(&mut wire_boundary, next_seq, &[0xfe, 0, 0, 2, 0]);

    let mut t_boundary =
        AsyncBinlogTransport::new(Cursor::new(wire_boundary), DEFAULT_MAX_EVENT_BYTES);
    let f_boundary = t_boundary.next_raw_event().await.unwrap().unwrap();
    assert_eq!(f_boundary.chunk_count, 2);
    assert_eq!(f_boundary.seq_id, 0);
    assert_eq!(f_boundary.last_seq_id, 1);
    assert_eq!(f_boundary.bytes.len(), exact_split_size);
    assert!(f_boundary.bytes == ev_boundary);
    assert!(t_boundary.stats().peak_event_buffer_capacity <= exact_split_size);
    assert!(t_boundary.next_raw_event().await.unwrap().is_none());

    // 3. Genuine 17 MiB (17 * 1024 * 1024) event split into 0xffffff + continuation chunk.
    let size_17_mib = 17 * 1024 * 1024;
    let ev_17_mib =
        make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, size_17_mib, 9000);
    let (mut wire_17_mib, next_seq) = encode_binlog_wire_event(1, &ev_17_mib);
    push_raw_chunk(&mut wire_17_mib, next_seq, &[0xfe, 0, 0, 2, 0]);

    let mut t_17 = AsyncBinlogTransport::new(Cursor::new(wire_17_mib), DEFAULT_MAX_EVENT_BYTES);
    let f_17 = t_17.next_raw_event().await.unwrap().unwrap();
    assert_eq!(f_17.chunk_count, 2);
    assert_eq!(f_17.seq_id, 1);
    assert_eq!(f_17.last_seq_id, 2);
    assert_eq!(f_17.wire_bytes, 4 + 1 + size_17_mib + 4);
    assert_eq!(f_17.bytes.len(), size_17_mib);
    assert!(f_17.bytes == ev_17_mib);
    assert!(
        t_17.stats().peak_event_buffer_capacity <= size_17_mib,
        "peak capacity {} must never exceed event_size {} (no 2x doubling)",
        t_17.stats().peak_event_buffer_capacity,
        size_17_mib
    );
    assert!(t_17.next_raw_event().await.unwrap().is_none());

    // 4. Incremental allocation check: 10 MiB valid header that hits EOF after 100 body bytes
    //    must never reserve the full 10 MiB upfront.
    let claimed_10_mib = 10 * 1024 * 1024;
    let mut partial_10_mib = Vec::new();
    push_chunk_header_only(&mut partial_10_mib, MYSQL_MAX_PACKET_LEN, 1);
    partial_10_mib.push(0x00);
    partial_10_mib.extend_from_slice(&make_binlog_header(
        EventType::WRITE_ROWS_EVENT as u8,
        claimed_10_mib as u32,
        123,
    ));
    partial_10_mib.extend_from_slice(&[0x55; 100]);

    let mut t_partial =
        AsyncBinlogTransport::new(Cursor::new(partial_10_mib), DEFAULT_MAX_EVENT_BYTES);
    let err_partial = t_partial.next_raw_event().await.unwrap_err();
    assert!(matches!(err_partial, BinarrowError::InvalidEvent(_)));
    assert!(
        t_partial.stats().peak_event_buffer_capacity <= BUFFER_RESERVE_STEP_BYTES,
        "must only allocate <= {} step before body bytes arrive, got {}",
        BUFFER_RESERVE_STEP_BYTES,
        t_partial.stats().peak_event_buffer_capacity
    );
}

#[tokio::test]
async fn r02_preserves_state_across_timeout_and_1byte_chunks() {
    let ev1 = make_synthetic_binlog_event(EventType::FORMAT_DESCRIPTION_EVENT as u8, 120, 124);
    let ev2 = make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, 4096, 4220);

    let mut wire = Vec::new();
    let (w1, seq) = encode_binlog_wire_event(1, &ev1);
    wire.extend_from_slice(&w1);
    let (w2, seq) = encode_binlog_wire_event(seq, &ev2);
    wire.extend_from_slice(&w2);
    push_raw_chunk(&mut wire, seq, &[0xfe, 0, 0, 2, 0]);
    let total_wire_len = wire.len();

    let controlled = ControlledReader::new(wire, 1); // Strictly 1 byte per poll_read!
    let mut transport = AsyncBinlogTransport::new(controlled.clone(), DEFAULT_MAX_EVENT_BYTES)
        .with_expected_seq_id(1);

    // Timeout inside 4-byte wire header (2 bytes available), then finish 1 byte at a time.
    controlled.allow_more(2);
    assert!(
        tokio::time::timeout(Duration::from_millis(2), transport.next_raw_event())
            .await
            .is_err()
    );
    assert_eq!(controlled.position(), 2);

    // Timeout right on status byte + inside 19-byte binlog header (13 bytes total).
    controlled.allow_more(11);
    assert!(
        tokio::time::timeout(Duration::from_millis(2), transport.next_raw_event())
            .await
            .is_err()
    );
    assert_eq!(controlled.position(), 13);

    // Timeout inside event 1 body (after 50 bytes total).
    controlled.allow_more(37);
    assert!(
        tokio::time::timeout(Duration::from_millis(2), transport.next_raw_event())
            .await
            .is_err()
    );
    assert_eq!(controlled.position(), 50);

    // Feed remaining bytes of event 1 + 3 bytes of event 2's MySQL wire header.
    let ev1_wire_len = w1.len();
    controlled.allow_more(ev1_wire_len - 50 + 3);
    let got1 = transport.next_raw_event().await.unwrap().unwrap();
    assert_eq!(got1.as_bytes(), ev1.as_slice());
    assert_eq!(got1.seq_id, 1);

    // Now timeout while partially through event 2 (still 1-byte reads).
    assert!(
        tokio::time::timeout(Duration::from_millis(2), transport.next_raw_event())
            .await
            .is_err()
    );
    controlled.allow_more(500);
    assert!(
        tokio::time::timeout(Duration::from_millis(2), transport.next_raw_event())
            .await
            .is_err()
    );

    // Feed remainder of event 2 + partial EOF packet, cancel once more inside EOF packet, then finish.
    let remaining_to_mid_eof = total_wire_len - controlled.position() - 2;
    controlled.allow_more(remaining_to_mid_eof);
    let got2 = transport.next_raw_event().await.unwrap().unwrap();
    assert_eq!(got2.as_bytes(), ev2.as_slice());
    assert_eq!(got2.seq_id, 2);

    assert!(
        tokio::time::timeout(Duration::from_millis(2), transport.next_raw_event())
            .await
            .is_err()
    );
    controlled.allow_all();
    assert!(transport.next_raw_event().await.unwrap().is_none());
    assert_eq!(transport.stats().events_decoded, 2);
    assert_eq!(transport.stats().bytes_read as usize, total_wire_len);

    // Clean EOF truncation cases (all must return Err cleanly without panic).
    // 1. Empty stream (EOF at packet boundary without 0xfe).
    let mut t_empty = AsyncBinlogTransport::new(Cursor::new(Vec::<u8>::new()), 1024);
    assert!(matches!(
        t_empty.next_raw_event().await,
        Err(BinarrowError::SourceError(_))
    ));

    // 2. Truncated 4-byte MySQL wire header.
    let mut t_hdr_trunc = AsyncBinlogTransport::new(Cursor::new(vec![0x20, 0x00]), 1024);
    assert!(matches!(
        t_hdr_trunc.next_raw_event().await,
        Err(BinarrowError::SourceError(_))
    ));

    // 3. Truncated 19-byte binlog header.
    let (full_wire, _) = encode_binlog_wire_event(1, &ev1);
    let mut t_bhdr_trunc = AsyncBinlogTransport::new(Cursor::new(full_wire[..14].to_vec()), 1024);
    assert!(matches!(
        t_bhdr_trunc.next_raw_event().await,
        Err(BinarrowError::InvalidEvent(_))
    ));

    // 4. Truncated event body.
    let mut t_body_trunc = AsyncBinlogTransport::new(Cursor::new(full_wire[..60].to_vec()), 1024);
    assert!(matches!(
        t_body_trunc.next_raw_event().await,
        Err(BinarrowError::InvalidEvent(_))
    ));

    // 5. Truncated multi-packet event right after 0xFFFFFF chunk (missing 0-byte terminator).
    let exact_split_size = MYSQL_MAX_PACKET_LEN - 1;
    let ev_boundary =
        make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, exact_split_size, 5000);
    let (wire_boundary, _) = encode_binlog_wire_event(0, &ev_boundary);
    let without_terminator = wire_boundary[..wire_boundary.len() - 4].to_vec();
    let mut t_multi_trunc =
        AsyncBinlogTransport::new(Cursor::new(without_terminator), DEFAULT_MAX_EVENT_BYTES);
    assert!(matches!(
        t_multi_trunc.next_raw_event().await,
        Err(BinarrowError::InvalidEvent(_))
    ));

    // 6. Truncated 0xfe EOF packet.
    let mut eof_trunc = Vec::new();
    push_chunk_header_only(&mut eof_trunc, 5, 1);
    eof_trunc.extend_from_slice(&[0xfe, 0x00, 0x00]);
    let mut t_eof_trunc = AsyncBinlogTransport::new(Cursor::new(eof_trunc), 1024);
    assert!(matches!(
        t_eof_trunc.next_raw_event().await,
        Err(BinarrowError::SourceError(_))
    ));

    // 7. Cancel across a multi-packet continuation chunk header (byte 2 of chunk 1's 4-byte header).
    let multi_size = MYSQL_MAX_PACKET_LEN + 64;
    let ev_multi = make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, multi_size, 7777);
    let (mut multi_wire, next_seq) = encode_binlog_wire_event(0, &ev_multi);
    push_raw_chunk(&mut multi_wire, next_seq, &[0xfe, 0, 0, 2, 0]);
    let controlled_multi = ControlledReader::new(multi_wire, 65_536);
    // Allow chunk 0 (4 + 0xFFFFFF) + 2 bytes of chunk 1's 4-byte header.
    controlled_multi.allow_more(4 + MYSQL_MAX_PACKET_LEN + 2);
    let mut t_multi_cancel =
        AsyncBinlogTransport::new(controlled_multi.clone(), DEFAULT_MAX_EVENT_BYTES);
    assert!(
        tokio::time::timeout(Duration::from_millis(2), t_multi_cancel.next_raw_event())
            .await
            .is_err()
    );
    assert_eq!(controlled_multi.position(), 4 + MYSQL_MAX_PACKET_LEN + 2);
    controlled_multi.allow_all();
    let got_multi = t_multi_cancel.next_raw_event().await.unwrap().unwrap();
    assert_eq!(got_multi.chunk_count, 2);
    assert!(got_multi.bytes == ev_multi);
    assert!(t_multi_cancel.next_raw_event().await.unwrap().is_none());
}

#[tokio::test]
async fn handles_mysql_err_eof_and_short_packets_safely() {
    // 1. Standard 4.1 ERR packet (0xff + u16 LE code + '#' + 5-byte sqlstate + msg).
    let mut err_payload = vec![0xff];
    err_payload.extend_from_slice(&1236u16.to_le_bytes());
    err_payload.extend_from_slice(b"#HY000");
    err_payload.extend_from_slice(b"Could not find first log file name in binary log index file");
    let mut wire_err = Vec::new();
    push_raw_chunk(&mut wire_err, 1, &err_payload);

    let mut t_err = AsyncBinlogTransport::new(Cursor::new(wire_err), 1024);
    let err = t_err.next_raw_event().await.unwrap_err();
    match &err {
        BinarrowError::SourceError(msg) => {
            assert!(msg.contains("1236"), "missing code: {msg}");
            assert!(msg.contains("HY000"), "missing sqlstate: {msg}");
            assert!(msg.contains("binary log index file"), "missing text: {msg}");
        }
        other => panic!("expected SourceError, got {other:?}"),
    }
    assert_eq!(t_err.stats().peak_event_buffer_capacity, 0);

    // 2. Truncated ERR packet variants must never panic.
    for short_err in [
        &[0xff][..],
        &[0xff, 0x39][..],
        &[0xff, 0x39, 0x05, b'#', b'H'][..],
    ] {
        let mut wire = Vec::new();
        push_raw_chunk(&mut wire, 0, short_err);
        let mut t = AsyncBinlogTransport::new(Cursor::new(wire), 1024);
        assert!(matches!(
            t.next_raw_event().await,
            Err(BinarrowError::SourceError(_))
        ));
    }

    // 3. Oversized ERR packet (e.g. 50000 bytes) must be bounded without huge allocation.
    let mut huge_err_wire = Vec::new();
    push_chunk_header_only(&mut huge_err_wire, 50_000, 1);
    huge_err_wire.push(0xff);
    huge_err_wire.extend_from_slice(&1045u16.to_le_bytes());
    huge_err_wire.extend_from_slice(b"#28000");
    huge_err_wire.extend(std::iter::repeat_n(b'x', 50_000 - 9));
    let reader = TrackingReader::new(Cursor::new(huge_err_wire), usize::MAX);
    let mut t_huge_err = AsyncBinlogTransport::new(reader, 1024);
    let err = t_huge_err.next_raw_event().await.unwrap_err();
    assert!(matches!(err, BinarrowError::SourceError(_)));
    assert!(t_huge_err.stats().bytes_read <= 4 + 1 + 2048);
    assert_eq!(t_huge_err.stats().peak_event_buffer_capacity, 0);

    // 4. EOF packets (5-byte and 1-byte) return Ok(None) and fuse cleanly.
    for eof_payload in [&[0xfe, 0, 0, 2, 0][..], &[0xfe][..]] {
        let mut wire = Vec::new();
        push_raw_chunk(&mut wire, 1, eof_payload);
        let mut t = AsyncBinlogTransport::new(Cursor::new(wire), 1024);
        assert!(t.next_raw_event().await.unwrap().is_none());
        assert!(t.next_raw_event().await.unwrap().is_none());
    }

    // 5. 0xfe packet with length >= 8 must NOT be treated as stream EOF.
    let mut bad_eof = Vec::new();
    push_raw_chunk(&mut bad_eof, 1, &[0xfe, 1, 2, 3, 4, 5, 6, 7]);
    let mut t_bad_eof = AsyncBinlogTransport::new(Cursor::new(bad_eof), 1024);
    assert!(matches!(
        t_bad_eof.next_raw_event().await,
        Err(BinarrowError::SourceError(_))
    ));

    // 6. Short 0x00 packet (< 20 bytes) and empty packet (0 bytes) -> InvalidEvent before allocation.
    for short_len in [0usize, 1, 19] {
        let mut wire = Vec::new();
        let payload = vec![0x00; short_len];
        push_raw_chunk(&mut wire, 0, &payload);
        let mut t = AsyncBinlogTransport::new(Cursor::new(wire), 1024);
        assert!(matches!(
            t.next_raw_event().await,
            Err(BinarrowError::InvalidEvent(_))
        ));
        assert_eq!(t.stats().peak_event_buffer_capacity, 0);
    }

    // 7. Declared event_size < 19 in 20+ byte packet -> InvalidEvent before allocation.
    let mut bad_size_wire = Vec::new();
    let mut payload = vec![0x00];
    payload.extend_from_slice(&make_binlog_header(EventType::STOP_EVENT as u8, 18, 100));
    push_raw_chunk(&mut bad_size_wire, 0, &payload);
    let mut t_bad_size = AsyncBinlogTransport::new(Cursor::new(bad_size_wire), 1024);
    assert!(matches!(
        t_bad_size.next_raw_event().await,
        Err(BinarrowError::InvalidEvent(_))
    ));
    assert_eq!(t_bad_size.stats().peak_event_buffer_capacity, 0);
}

#[tokio::test]
async fn rejects_length_mismatches_and_enforces_seq_id_wrapping() {
    // 1. Single-chunk packet length != event_size (both larger and smaller).
    let mut ev = make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, 40, 100);
    ev.push(0x99); // packet has 41 event bytes while header says 40
    let (wire_longer, _) = encode_binlog_wire_event(0, &ev);
    let mut t1 = AsyncBinlogTransport::new(Cursor::new(wire_longer), 1024);
    assert!(matches!(
        t1.next_raw_event().await,
        Err(BinarrowError::InvalidEvent(_))
    ));
    assert_eq!(t1.stats().peak_event_buffer_capacity, 0);

    let ev_short_pkt = make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, 60, 100);
    let (wire_shorter, _) = encode_binlog_wire_event(0, &ev_short_pkt[..30]);
    let mut t2 = AsyncBinlogTransport::new(Cursor::new(wire_shorter), 1024);
    assert!(matches!(
        t2.next_raw_event().await,
        Err(BinarrowError::InvalidEvent(_))
    ));
    assert_eq!(t2.stats().peak_event_buffer_capacity, 0);

    // 2. Multi-packet first chunk (0xFFFFFF) with smaller event_size -> InvalidEvent pre-alloc.
    let mut wire_bad_full = Vec::new();
    push_chunk_header_only(&mut wire_bad_full, MYSQL_MAX_PACKET_LEN, 0);
    wire_bad_full.push(0x00);
    wire_bad_full.extend_from_slice(&make_binlog_header(
        EventType::WRITE_ROWS_EVENT as u8,
        500,
        100,
    ));
    let mut t3 = AsyncBinlogTransport::new(Cursor::new(wire_bad_full), DEFAULT_MAX_EVENT_BYTES);
    assert!(matches!(
        t3.next_raw_event().await,
        Err(BinarrowError::InvalidEvent(_))
    ));
    assert_eq!(t3.stats().peak_event_buffer_capacity, 0);

    // 3. seq_id wrapping 255 -> 0 -> 1 succeeds, while out-of-sync seq_id fails with SourceError.
    let ev_a = make_synthetic_binlog_event(EventType::ROTATE_EVENT as u8, 32, 10);
    let ev_b = make_synthetic_binlog_event(EventType::XID_EVENT as u8, 31, 41);
    let mut wrap_wire = Vec::new();
    let (wa, next) = encode_binlog_wire_event(255, &ev_a);
    assert_eq!(next, 0);
    wrap_wire.extend_from_slice(&wa);
    let (wb, next) = encode_binlog_wire_event(next, &ev_b);
    assert_eq!(next, 1);
    wrap_wire.extend_from_slice(&wb);
    push_raw_chunk(&mut wrap_wire, next, &[0xfe, 0, 0, 2, 0]);

    let mut t_wrap =
        AsyncBinlogTransport::new(Cursor::new(wrap_wire), 1024).with_expected_seq_id(255);
    assert_eq!(t_wrap.next_raw_event().await.unwrap().unwrap().seq_id, 255);
    assert_eq!(t_wrap.next_raw_event().await.unwrap().unwrap().seq_id, 0);
    assert!(t_wrap.next_raw_event().await.unwrap().is_none());

    let mut bad_seq_wire = Vec::new();
    let (w_first, _) = encode_binlog_wire_event(1, &ev_a);
    let (w_bad, _) = encode_binlog_wire_event(5, &ev_b); // expected 2, got 5
    bad_seq_wire.extend_from_slice(&w_first);
    bad_seq_wire.extend_from_slice(&w_bad);
    let mut t_bad_seq = AsyncBinlogTransport::new(Cursor::new(bad_seq_wire), 1024);
    assert!(t_bad_seq.next_raw_event().await.unwrap().is_some());
    assert!(matches!(
        t_bad_seq.next_raw_event().await,
        Err(BinarrowError::SourceError(_))
    ));

    // 4. Exact 0xFFFFFF - 1 event followed by non-zero continuation chunk -> InvalidEvent.
    let exact_split_size = MYSQL_MAX_PACKET_LEN - 1;
    let ev_boundary =
        make_synthetic_binlog_event(EventType::WRITE_ROWS_EVENT as u8, exact_split_size, 5000);
    let mut bad_term_wire = Vec::new();
    let mut first_chunk_payload = Vec::with_capacity(MYSQL_MAX_PACKET_LEN);
    first_chunk_payload.push(0x00);
    first_chunk_payload.extend_from_slice(&ev_boundary);
    push_raw_chunk(&mut bad_term_wire, 0, &first_chunk_payload);
    push_raw_chunk(&mut bad_term_wire, 1, &[0x01]); // expected 0-byte terminator!
    let mut t_bad_term =
        AsyncBinlogTransport::new(Cursor::new(bad_term_wire), DEFAULT_MAX_EVENT_BYTES);
    assert!(matches!(
        t_bad_term.next_raw_event().await,
        Err(BinarrowError::InvalidEvent(_))
    ));

    // 5. Out-of-sync seq_id on continuation chunk -> SourceError.
    let mut bad_cont_seq = Vec::new();
    push_raw_chunk(&mut bad_cont_seq, 0, &first_chunk_payload);
    push_raw_chunk(&mut bad_cont_seq, 9, &[]); // expected seq_id 1, got 9
    let mut t_bad_cont =
        AsyncBinlogTransport::new(Cursor::new(bad_cont_seq), DEFAULT_MAX_EVENT_BYTES);
    assert!(matches!(
        t_bad_cont.next_raw_event().await,
        Err(BinarrowError::SourceError(_))
    ));
}
