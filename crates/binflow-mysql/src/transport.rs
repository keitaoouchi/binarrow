//! Cancel-safe, bounded MySQL binlog wire transport adapter.
//!
//! Reads raw binlog v4 frames directly from an `AsyncRead + Unpin` byte stream,
//! inspecting the 4-byte MySQL wire packet header, 1-byte status marker, and
//! 19-byte binlog v4 header in a fixed stack buffer (at most 24 wire bytes)
//! before allocating any event payload buffer.

use std::{
    future::poll_fn,
    io::ErrorKind,
    mem,
    pin::Pin,
    task::{Context, Poll},
};

use binflow_core::BinflowError;
use tokio::io::{AsyncRead, ReadBuf};

/// Length of a MySQL physical wire packet header (`[u24 LE payload_len, u8 seq_id]`).
pub const MYSQL_PACKET_HEADER_LEN: usize = 4;

/// Length of a MySQL binlog v4 event header.
pub const BINLOG_HEADER_LEN: usize = 19;

/// Maximum payload length of a single MySQL physical wire packet (`0x00FF_FFFF` = 16 MiB - 1).
pub const MYSQL_MAX_PACKET_LEN: usize = 0x00FF_FFFF;

/// Default maximum allowed binlog event size (`64 MiB`).
pub const DEFAULT_MAX_EVENT_BYTES: usize = 64 * 1024 * 1024;

/// Maximum number of bytes reserved per incremental event buffer growth step (`64 KiB`).
pub const BUFFER_RESERVE_STEP_BYTES: usize = 65_536;

/// Raw binlog event type code for `TRANSACTION_PAYLOAD_EVENT` (`0x28` = 40).
pub const TRANSACTION_PAYLOAD_EVENT_TYPE: u8 = 40;

const MYSQL_STATUS_OK_BINLOG: u8 = 0x00;
const MYSQL_STATUS_EOF: u8 = 0xfe;
const MYSQL_STATUS_ERR: u8 = 0xff;
const MAX_EOF_PACKET_LEN: usize = 7;
const MAX_ERR_CAPTURE_BYTES: usize = 2048;

/// Parsed 19-byte MySQL binlog v4 common header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinlogHeader {
    pub timestamp: u32,
    pub event_type: u8,
    pub server_id: u32,
    pub event_size: u32,
    pub log_pos: u32,
    pub flags: u16,
}

impl BinlogHeader {
    /// Parses a 19-byte little-endian binlog v4 header from a stack slice.
    pub fn from_bytes(buf: &[u8; BINLOG_HEADER_LEN]) -> Self {
        Self {
            timestamp: u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]),
            event_type: buf[4],
            server_id: u32::from_le_bytes([buf[5], buf[6], buf[7], buf[8]]),
            event_size: u32::from_le_bytes([buf[9], buf[10], buf[11], buf[12]]),
            log_pos: u32::from_le_bytes([buf[13], buf[14], buf[15], buf[16]]),
            flags: u16::from_le_bytes([buf[17], buf[18]]),
        }
    }
}

/// Reassembled raw binlog event frame (`[19-byte v4 header + body + trailing CRC32 if present]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBinlogFrame {
    /// Raw binlog v4 event bytes (`len == header.event_size as usize`).
    pub bytes: Vec<u8>,
    /// Sequence ID of the first MySQL physical packet chunk carrying this frame.
    pub seq_id: u8,
    /// Sequence ID of the final MySQL physical packet chunk carrying this frame.
    pub last_seq_id: u8,
    /// Total MySQL wire bytes consumed for this frame (including 4-byte chunk headers and status byte).
    pub wire_bytes: usize,
    /// Number of MySQL physical packet chunks reassembled into this frame.
    pub chunk_count: u32,
    /// Parsed 19-byte binlog v4 event header.
    pub header: BinlogHeader,
}

impl RawBinlogFrame {
    /// Returns the raw binlog event bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consumes the frame and returns the underlying raw event byte buffer.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Returns the raw binlog event type code from the v4 header.
    pub fn event_type(&self) -> u8 {
        self.header.event_type
    }

    /// Returns the declared event size in bytes from the v4 header.
    pub fn event_size(&self) -> u32 {
        self.header.event_size
    }

    /// Returns the next event position (`log_pos`) from the v4 header.
    pub fn log_pos(&self) -> u32 {
        self.header.log_pos
    }
}

/// Cumulative byte, buffer capacity, and event statistics for `AsyncBinlogTransport`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransportStats {
    /// Total wire bytes read from the underlying `AsyncRead` stream.
    pub bytes_read: u64,
    /// Peak `Vec<u8>` capacity allocated for any single binlog event buffer.
    pub peak_event_buffer_capacity: usize,
    /// Total number of complete binlog frames decoded and yielded.
    pub events_decoded: u64,
}

impl TransportStats {
    fn record_capacity(&mut self, cap: usize) {
        if cap > self.peak_event_buffer_capacity {
            self.peak_event_buffer_capacity = cap;
        }
    }
}

/// Stateful, cancel-safe MySQL binlog packet reassembler and header validator.
///
/// All partially read wire headers, prefixes, and incremental event buffers live inside
/// this struct so dropping a read future on timeout never loses stream position or bytes.
#[derive(Debug)]
pub struct FrameDecoder {
    max_event_bytes: usize,
    expected_seq_id: Option<u8>,
    stats: TransportStats,
    state: DecodeState,
}

#[derive(Debug)]
struct ActiveEvent {
    first_seq_id: u8,
    last_seq_id: u8,
    chunk_count: u32,
    wire_bytes: usize,
    header: BinlogHeader,
    event_size: usize,
    chunk_remaining: usize,
    chunk_was_full: bool,
    buf: Vec<u8>,
    written: usize,
}

#[derive(Debug)]
enum DecodeState {
    ReadingChunkHeader {
        buf: [u8; MYSQL_PACKET_HEADER_LEN],
        filled: usize,
        active: Option<ActiveEvent>,
    },
    ReadingShortPacketStatus {
        chunk_len: usize,
        seq_id: u8,
    },
    ReadingEventPrefix {
        chunk_len: usize,
        seq_id: u8,
        buf: [u8; 1 + BINLOG_HEADER_LEN],
        filled: usize,
    },
    ReadingEofPayload {
        len: usize,
        buf: [u8; MAX_EOF_PACKET_LEN],
        filled: usize,
    },
    ReadingErrPayload {
        buf: Vec<u8>,
        filled: usize,
        truncated_by_cap: bool,
    },
    ReadingEventBody {
        active: ActiveEvent,
    },
    EndOfStream,
    Failed,
    Transitioning,
}

impl FrameDecoder {
    /// Creates a new decoder enforcing `max_event_bytes` prior to allocating event payloads.
    pub fn new(max_event_bytes: usize) -> Self {
        Self {
            max_event_bytes,
            expected_seq_id: None,
            stats: TransportStats::default(),
            state: DecodeState::ReadingChunkHeader {
                buf: [0u8; MYSQL_PACKET_HEADER_LEN],
                filled: 0,
                active: None,
            },
        }
    }

    /// Requires the next packet chunk to carry `seq_id` (and increments mod 256 thereafter).
    pub fn with_expected_seq_id(mut self, seq_id: u8) -> Self {
        self.expected_seq_id = Some(seq_id);
        self
    }

    /// Returns the configured single-event byte cap.
    pub fn max_event_bytes(&self) -> usize {
        self.max_event_bytes
    }

    /// Returns cumulative transport statistics.
    pub fn stats(&self) -> TransportStats {
        self.stats
    }

    /// Polls `reader` until one complete `RawBinlogFrame`, clean `0xfe` EOF (`Ok(None)`),
    /// or a typed `BinflowError` is produced.
    pub fn poll_next<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<RawBinlogFrame>, BinflowError>> {
        loop {
            let state = mem::replace(&mut self.state, DecodeState::Transitioning);
            match state {
                DecodeState::ReadingChunkHeader {
                    mut buf,
                    mut filled,
                    active,
                } => {
                    while filled < MYSQL_PACKET_HEADER_LEN {
                        match poll_read_exact_step(reader, cx, &mut buf[filled..]) {
                            Poll::Pending => {
                                self.state = DecodeState::ReadingChunkHeader {
                                    buf,
                                    filled,
                                    active,
                                };
                                return Poll::Pending;
                            }
                            Poll::Ready(Err(err)) => {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::SourceError(format!(
                                    "error reading MySQL packet header: {err}"
                                ))));
                            }
                            Poll::Ready(Ok(0)) => {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(match active {
                                    Some(act) => BinflowError::InvalidEvent(format!(
                                        "truncated multi-packet binlog event at EOF (received {} of {} bytes)",
                                        act.written, act.event_size
                                    )),
                                    None if filled == 0 => BinflowError::SourceError(
                                        "unexpected EOF on binlog stream before MySQL EOF packet"
                                            .into(),
                                    ),
                                    None => BinflowError::SourceError(format!(
                                        "truncated MySQL packet header at EOF ({filled} of {MYSQL_PACKET_HEADER_LEN} bytes read)"
                                    )),
                                }));
                            }
                            Poll::Ready(Ok(n)) => {
                                self.stats.bytes_read += n as u64;
                                filled += n;
                            }
                        }
                    }

                    let chunk_len = u32::from_le_bytes([buf[0], buf[1], buf[2], 0]) as usize;
                    let seq_id = buf[3];

                    if let Some(expected) = self.expected_seq_id {
                        if seq_id != expected {
                            self.state = DecodeState::Failed;
                            return Poll::Ready(Err(BinflowError::SourceError(format!(
                                "MySQL packet sequence out of sync: expected {expected}, got {seq_id}"
                            ))));
                        }
                    }
                    self.expected_seq_id = Some(seq_id.wrapping_add(1));

                    match active {
                        None => {
                            if chunk_len == 0 {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::InvalidEvent(
                                    "empty MySQL packet (length 0) at binlog event boundary".into(),
                                )));
                            }
                            if chunk_len < 1 + BINLOG_HEADER_LEN {
                                self.state =
                                    DecodeState::ReadingShortPacketStatus { chunk_len, seq_id };
                            } else {
                                self.state = DecodeState::ReadingEventPrefix {
                                    chunk_len,
                                    seq_id,
                                    buf: [0u8; 1 + BINLOG_HEADER_LEN],
                                    filled: 0,
                                };
                            }
                        }
                        Some(mut act) => {
                            act.last_seq_id = seq_id;
                            act.chunk_count = act.chunk_count.saturating_add(1);
                            act.wire_bytes = act.wire_bytes.saturating_add(MYSQL_PACKET_HEADER_LEN);

                            let next_total = match act.written.checked_add(chunk_len) {
                                Some(total) if total <= act.event_size => total,
                                _ => {
                                    self.state = DecodeState::Failed;
                                    return Poll::Ready(Err(BinflowError::InvalidEvent(format!(
                                        "multi-packet event byte count ({} + {chunk_len}) exceeds header event_size ({})",
                                        act.written, act.event_size
                                    ))));
                                }
                            };

                            let is_full = chunk_len == MYSQL_MAX_PACKET_LEN;
                            if !is_full && next_total != act.event_size {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::InvalidEvent(format!(
                                    "multi-packet event terminated with {next_total} bytes, expected event_size {}",
                                    act.event_size
                                ))));
                            }

                            if chunk_len == 0 {
                                let frame = self.finish_active_event(act);
                                return Poll::Ready(Ok(Some(frame)));
                            }

                            act.chunk_remaining = chunk_len;
                            act.chunk_was_full = is_full;
                            self.state = DecodeState::ReadingEventBody { active: act };
                        }
                    }
                }

                DecodeState::ReadingShortPacketStatus { chunk_len, seq_id } => {
                    let mut status = [0u8; 1];
                    match poll_read_exact_step(reader, cx, &mut status) {
                        Poll::Pending => {
                            self.state =
                                DecodeState::ReadingShortPacketStatus { chunk_len, seq_id };
                            return Poll::Pending;
                        }
                        Poll::Ready(Err(err)) => {
                            self.state = DecodeState::Failed;
                            return Poll::Ready(Err(BinflowError::SourceError(format!(
                                "error reading MySQL packet status byte: {err}"
                            ))));
                        }
                        Poll::Ready(Ok(0)) => {
                            self.state = DecodeState::Failed;
                            return Poll::Ready(Err(BinflowError::SourceError(
                                "unexpected EOF reading MySQL packet status byte".into(),
                            )));
                        }
                        Poll::Ready(Ok(_)) => {
                            self.stats.bytes_read += 1;
                        }
                    }

                    match status[0] {
                        MYSQL_STATUS_OK_BINLOG => {
                            self.state = DecodeState::Failed;
                            return Poll::Ready(Err(BinflowError::InvalidEvent(format!(
                                "binlog packet length {chunk_len} is smaller than minimum {} bytes",
                                1 + BINLOG_HEADER_LEN
                            ))));
                        }
                        MYSQL_STATUS_EOF => {
                            if chunk_len > MAX_EOF_PACKET_LEN {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::SourceError(format!(
                                    "unexpected 0xfe packet of length {chunk_len} (>= 8) on binlog stream"
                                ))));
                            }
                            let payload_len = chunk_len - 1;
                            if payload_len == 0 {
                                self.state = DecodeState::EndOfStream;
                                return Poll::Ready(Ok(None));
                            }
                            self.state = DecodeState::ReadingEofPayload {
                                len: payload_len,
                                buf: [0u8; MAX_EOF_PACKET_LEN],
                                filled: 0,
                            };
                        }
                        MYSQL_STATUS_ERR => {
                            let payload_len = chunk_len - 1;
                            if payload_len == 0 {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::SourceError(
                                    "MySQL ERR packet truncated (missing error code)".into(),
                                )));
                            }
                            self.state = DecodeState::ReadingErrPayload {
                                buf: vec![0u8; payload_len],
                                filled: 0,
                                truncated_by_cap: false,
                            };
                        }
                        other => {
                            self.state = DecodeState::Failed;
                            return Poll::Ready(Err(BinflowError::SourceError(format!(
                                "unexpected MySQL packet status byte 0x{other:02x}"
                            ))));
                        }
                    }
                }

                DecodeState::ReadingEventPrefix {
                    chunk_len,
                    seq_id,
                    mut buf,
                    mut filled,
                } => {
                    while filled < 1 + BINLOG_HEADER_LEN {
                        match poll_read_exact_step(reader, cx, &mut buf[filled..]) {
                            Poll::Pending => {
                                self.state = DecodeState::ReadingEventPrefix {
                                    chunk_len,
                                    seq_id,
                                    buf,
                                    filled,
                                };
                                return Poll::Pending;
                            }
                            Poll::Ready(Err(err)) => {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::SourceError(format!(
                                    "error reading binlog event header: {err}"
                                ))));
                            }
                            Poll::Ready(Ok(0)) => {
                                self.state = DecodeState::Failed;
                                let err = if filled >= 1 && buf[0] == MYSQL_STATUS_OK_BINLOG {
                                    BinflowError::InvalidEvent(format!(
                                        "truncated binlog event header at EOF (received {} of {BINLOG_HEADER_LEN} header bytes)",
                                        filled - 1
                                    ))
                                } else if filled >= 1 && buf[0] == MYSQL_STATUS_ERR {
                                    parse_err_packet(&buf[1..filled], true, false)
                                } else {
                                    BinflowError::SourceError(format!(
                                        "unexpected EOF reading MySQL packet prefix ({filled} of {} bytes read)",
                                        1 + BINLOG_HEADER_LEN
                                    ))
                                };
                                return Poll::Ready(Err(err));
                            }
                            Poll::Ready(Ok(n)) => {
                                self.stats.bytes_read += n as u64;
                                filled += n;
                            }
                        }
                    }

                    match buf[0] {
                        MYSQL_STATUS_ERR => {
                            let payload_len = chunk_len - 1;
                            let capture_len = payload_len.min(MAX_ERR_CAPTURE_BYTES);
                            let truncated_by_cap = payload_len > MAX_ERR_CAPTURE_BYTES;
                            let mut err_buf = vec![0u8; capture_len];
                            err_buf[..BINLOG_HEADER_LEN]
                                .copy_from_slice(&buf[1..1 + BINLOG_HEADER_LEN]);
                            if capture_len == BINLOG_HEADER_LEN {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(parse_err_packet(
                                    &err_buf,
                                    false,
                                    truncated_by_cap,
                                )));
                            }
                            self.state = DecodeState::ReadingErrPayload {
                                buf: err_buf,
                                filled: BINLOG_HEADER_LEN,
                                truncated_by_cap,
                            };
                        }
                        MYSQL_STATUS_EOF => {
                            self.state = DecodeState::Failed;
                            return Poll::Ready(Err(BinflowError::SourceError(format!(
                                "unexpected 0xfe packet of length {chunk_len} (>= 8) on binlog stream"
                            ))));
                        }
                        MYSQL_STATUS_OK_BINLOG => {
                            let hdr_bytes: &[u8; BINLOG_HEADER_LEN] = buf[1..1 + BINLOG_HEADER_LEN]
                                .try_into()
                                .expect("slice length is fixed at 19 bytes");
                            let header = BinlogHeader::from_bytes(hdr_bytes);

                            if header.event_type == TRANSACTION_PAYLOAD_EVENT_TYPE {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::UnsupportedEvent(
                                    "TRANSACTION_PAYLOAD_EVENT (type 40, compressed transaction payload) is unsupported"
                                        .into(),
                                )));
                            }

                            if header.event_size < BINLOG_HEADER_LEN as u32 {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::InvalidEvent(format!(
                                    "binlog event_size {} is smaller than {BINLOG_HEADER_LEN}-byte v4 header",
                                    header.event_size
                                ))));
                            }

                            let event_size = match usize::try_from(header.event_size) {
                                Ok(sz) if sz <= self.max_event_bytes => sz,
                                Ok(sz) => {
                                    self.state = DecodeState::Failed;
                                    return Poll::Ready(Err(BinflowError::oversized_event(
                                        sz,
                                        self.max_event_bytes,
                                    )));
                                }
                                Err(_) => {
                                    self.state = DecodeState::Failed;
                                    return Poll::Ready(Err(BinflowError::oversized_event(
                                        usize::MAX,
                                        self.max_event_bytes,
                                    )));
                                }
                            };

                            let is_full = chunk_len == MYSQL_MAX_PACKET_LEN;
                            let first_chunk_event_bytes = chunk_len - 1;
                            if !is_full && first_chunk_event_bytes != event_size {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::InvalidEvent(format!(
                                    "MySQL packet payload length {first_chunk_event_bytes} does not match binlog event_size {event_size}"
                                ))));
                            }
                            if is_full && first_chunk_event_bytes > event_size {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::InvalidEvent(format!(
                                    "first MySQL packet chunk ({first_chunk_event_bytes} event bytes) exceeds binlog event_size {event_size}"
                                ))));
                            }

                            if event_size == BINLOG_HEADER_LEN {
                                let mut event_buf = Vec::new();
                                event_buf.reserve_exact(BINLOG_HEADER_LEN);
                                self.stats.record_capacity(event_buf.capacity());
                                event_buf.extend_from_slice(hdr_bytes);
                                let act = ActiveEvent {
                                    first_seq_id: seq_id,
                                    last_seq_id: seq_id,
                                    chunk_count: 1,
                                    wire_bytes: MYSQL_PACKET_HEADER_LEN + 1 + BINLOG_HEADER_LEN,
                                    header,
                                    event_size,
                                    chunk_remaining: 0,
                                    chunk_was_full: false,
                                    buf: event_buf,
                                    written: BINLOG_HEADER_LEN,
                                };
                                let frame = self.finish_active_event(act);
                                return Poll::Ready(Ok(Some(frame)));
                            }

                            let initial_cap = event_size.min(BUFFER_RESERVE_STEP_BYTES);
                            let mut event_buf = Vec::new();
                            event_buf.reserve_exact(initial_cap);
                            self.stats.record_capacity(event_buf.capacity());
                            event_buf.extend_from_slice(hdr_bytes);
                            event_buf.resize(initial_cap, 0);

                            let chunk_remaining = chunk_len - (1 + BINLOG_HEADER_LEN);
                            let act = ActiveEvent {
                                first_seq_id: seq_id,
                                last_seq_id: seq_id,
                                chunk_count: 1,
                                wire_bytes: MYSQL_PACKET_HEADER_LEN + 1 + BINLOG_HEADER_LEN,
                                header,
                                event_size,
                                chunk_remaining,
                                chunk_was_full: is_full,
                                buf: event_buf,
                                written: BINLOG_HEADER_LEN,
                            };

                            if act.chunk_remaining == 0 && act.chunk_was_full {
                                self.state = DecodeState::ReadingChunkHeader {
                                    buf: [0u8; MYSQL_PACKET_HEADER_LEN],
                                    filled: 0,
                                    active: Some(act),
                                };
                            } else {
                                self.state = DecodeState::ReadingEventBody { active: act };
                            }
                        }
                        other => {
                            self.state = DecodeState::Failed;
                            return Poll::Ready(Err(BinflowError::SourceError(format!(
                                "unexpected MySQL packet status byte 0x{other:02x}"
                            ))));
                        }
                    }
                }

                DecodeState::ReadingEofPayload {
                    len,
                    mut buf,
                    mut filled,
                } => {
                    while filled < len {
                        match poll_read_exact_step(reader, cx, &mut buf[filled..len]) {
                            Poll::Pending => {
                                self.state = DecodeState::ReadingEofPayload { len, buf, filled };
                                return Poll::Pending;
                            }
                            Poll::Ready(Err(err)) => {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::SourceError(format!(
                                    "error reading MySQL EOF packet: {err}"
                                ))));
                            }
                            Poll::Ready(Ok(0)) => {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::SourceError(format!(
                                    "truncated MySQL EOF packet at stream EOF ({filled} of {len} payload bytes read)"
                                ))));
                            }
                            Poll::Ready(Ok(n)) => {
                                self.stats.bytes_read += n as u64;
                                filled += n;
                            }
                        }
                    }
                    self.state = DecodeState::EndOfStream;
                    return Poll::Ready(Ok(None));
                }

                DecodeState::ReadingErrPayload {
                    mut buf,
                    mut filled,
                    truncated_by_cap,
                } => {
                    while filled < buf.len() {
                        match poll_read_exact_step(reader, cx, &mut buf[filled..]) {
                            Poll::Pending => {
                                self.state = DecodeState::ReadingErrPayload {
                                    buf,
                                    filled,
                                    truncated_by_cap,
                                };
                                return Poll::Pending;
                            }
                            Poll::Ready(Err(err)) => {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::SourceError(format!(
                                    "error reading MySQL ERR packet: {err}"
                                ))));
                            }
                            Poll::Ready(Ok(0)) => {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(parse_err_packet(
                                    &buf[..filled],
                                    true,
                                    truncated_by_cap,
                                )));
                            }
                            Poll::Ready(Ok(n)) => {
                                self.stats.bytes_read += n as u64;
                                filled += n;
                            }
                        }
                    }
                    self.state = DecodeState::Failed;
                    return Poll::Ready(Err(parse_err_packet(&buf, false, truncated_by_cap)));
                }

                DecodeState::ReadingEventBody { mut active } => {
                    while active.chunk_remaining > 0 {
                        ensure_event_window(&mut active, &mut self.stats);
                        let window_avail = active.buf.len() - active.written;
                        let to_read = window_avail.min(active.chunk_remaining);
                        match poll_read_exact_step(
                            reader,
                            cx,
                            &mut active.buf[active.written..active.written + to_read],
                        ) {
                            Poll::Pending => {
                                self.state = DecodeState::ReadingEventBody { active };
                                return Poll::Pending;
                            }
                            Poll::Ready(Err(err)) => {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::SourceError(format!(
                                    "error reading binlog event body: {err}"
                                ))));
                            }
                            Poll::Ready(Ok(0)) => {
                                self.state = DecodeState::Failed;
                                return Poll::Ready(Err(BinflowError::InvalidEvent(format!(
                                    "truncated binlog event body at EOF (received {} of {} bytes)",
                                    active.written, active.event_size
                                ))));
                            }
                            Poll::Ready(Ok(n)) => {
                                self.stats.bytes_read += n as u64;
                                active.written += n;
                                active.chunk_remaining -= n;
                                active.wire_bytes += n;
                            }
                        }
                    }

                    if active.chunk_was_full {
                        self.state = DecodeState::ReadingChunkHeader {
                            buf: [0u8; MYSQL_PACKET_HEADER_LEN],
                            filled: 0,
                            active: Some(active),
                        };
                    } else {
                        let frame = self.finish_active_event(active);
                        return Poll::Ready(Ok(Some(frame)));
                    }
                }

                DecodeState::EndOfStream => {
                    self.state = DecodeState::EndOfStream;
                    return Poll::Ready(Ok(None));
                }

                DecodeState::Failed | DecodeState::Transitioning => {
                    self.state = DecodeState::Failed;
                    return Poll::Ready(Err(BinflowError::SourceError(
                        "binlog transport stream is in a failed state".into(),
                    )));
                }
            }
        }
    }

    fn finish_active_event(&mut self, act: ActiveEvent) -> RawBinlogFrame {
        debug_assert_eq!(act.written, act.event_size);
        debug_assert_eq!(act.buf.len(), act.event_size);
        self.stats.events_decoded += 1;
        self.state = DecodeState::ReadingChunkHeader {
            buf: [0u8; MYSQL_PACKET_HEADER_LEN],
            filled: 0,
            active: None,
        };
        RawBinlogFrame {
            bytes: act.buf,
            seq_id: act.first_seq_id,
            last_seq_id: act.last_seq_id,
            wire_bytes: act.wire_bytes,
            chunk_count: act.chunk_count,
            header: act.header,
        }
    }
}

fn ensure_event_window(active: &mut ActiveEvent, stats: &mut TransportStats) {
    if active.written < active.buf.len() {
        return;
    }
    let remaining = active.event_size - active.written;
    let step = remaining.min(BUFFER_RESERVE_STEP_BYTES);
    let spare = active.buf.capacity().saturating_sub(active.buf.len());
    if spare < step {
        active.buf.reserve_exact(step - spare);
    }
    stats.record_capacity(active.buf.capacity());
    active.buf.resize(active.written + step, 0);
}

fn poll_read_exact_step<R: AsyncRead + Unpin>(
    reader: &mut R,
    cx: &mut Context<'_>,
    dst: &mut [u8],
) -> Poll<std::io::Result<usize>> {
    loop {
        let mut read_buf = ReadBuf::new(dst);
        match Pin::new(&mut *reader).poll_read(cx, &mut read_buf) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(err)) if err.kind() == ErrorKind::Interrupted => continue,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Ready(Ok(())) => return Poll::Ready(Ok(read_buf.filled().len())),
        }
    }
}

fn parse_err_packet(
    payload_after_marker: &[u8],
    truncated_at_eof: bool,
    truncated_by_cap: bool,
) -> BinflowError {
    let suffix = match (truncated_at_eof, truncated_by_cap) {
        (true, _) => " [truncated at EOF]",
        (false, true) => " [message truncated]",
        (false, false) => "",
    };
    if payload_after_marker.len() < 2 {
        return BinflowError::SourceError(format!(
            "MySQL ERR packet missing 2-byte error code ({} bytes){suffix}",
            payload_after_marker.len()
        ));
    }
    let code = u16::from_le_bytes([payload_after_marker[0], payload_after_marker[1]]);
    if payload_after_marker.len() >= 8 && payload_after_marker[2] == b'#' {
        let sql_state = String::from_utf8_lossy(&payload_after_marker[3..8]);
        let msg = String::from_utf8_lossy(&payload_after_marker[8..]);
        BinflowError::SourceError(format!("MySQL error {code} (#{sql_state}): {msg}{suffix}"))
    } else {
        let msg = String::from_utf8_lossy(&payload_after_marker[2..]);
        BinflowError::SourceError(format!("MySQL error {code}: {msg}{suffix}"))
    }
}

/// Bounded, cancel-safe MySQL replication binlog transport over an `AsyncRead + Unpin` stream.
#[derive(Debug)]
pub struct AsyncBinlogTransport<R> {
    reader: R,
    decoder: FrameDecoder,
}

impl<R: AsyncRead + Unpin> AsyncBinlogTransport<R> {
    /// Creates a new transport wrapping `reader` with single-event limit `max_event_bytes`.
    pub fn new(reader: R, max_event_bytes: usize) -> Self {
        Self {
            reader,
            decoder: FrameDecoder::new(max_event_bytes),
        }
    }

    /// Requires the first packet chunk on the stream to have sequence ID `seq_id`.
    pub fn with_expected_seq_id(mut self, seq_id: u8) -> Self {
        self.decoder = self.decoder.with_expected_seq_id(seq_id);
        self
    }

    /// Returns the configured single-event byte cap.
    pub fn max_event_bytes(&self) -> usize {
        self.decoder.max_event_bytes()
    }

    /// Returns cumulative transport statistics.
    pub fn stats(&self) -> TransportStats {
        self.decoder.stats()
    }

    /// Borrows the underlying stream.
    pub fn get_ref(&self) -> &R {
        &self.reader
    }

    /// Mutably borrows the underlying stream.
    pub fn get_mut(&mut self) -> &mut R {
        &mut self.reader
    }

    /// Consumes the transport and returns the underlying stream.
    pub fn into_inner(self) -> R {
        self.reader
    }

    /// Polls for the next raw binlog frame or clean `0xfe` EOF (`Ok(None)`).
    pub fn poll_next_raw_event(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<RawBinlogFrame>, BinflowError>> {
        self.decoder.poll_next(&mut self.reader, cx)
    }

    /// Reads the next raw binlog frame, preserving all partial decoder state across cancellation.
    pub async fn next_raw_event(&mut self) -> Result<Option<RawBinlogFrame>, BinflowError> {
        poll_fn(|cx| self.poll_next_raw_event(cx)).await
    }
}
