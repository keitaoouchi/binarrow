//! Pure Binlog v4 event header, constants, and CRC-verified event types.

/// Length of a MySQL binlog v4 common event header in bytes.
pub const BINLOG_HEADER_LEN: usize = 19;

/// Length of the trailing CRC32 checksum when binlog checksums are enabled.
pub const BINLOG_CRC32_LEN: usize = 4;

/// 4-byte magic prefix at the start of every MySQL binlog file (`0xfe 'b' 'i' 'n'`).
pub const BINLOG_FILE_MAGIC: [u8; 4] = [0xfe, b'b', b'i', b'n'];

/// Event header flag set by MySQL while a binlog file is open for writing (`LOG_EVENT_BINLOG_IN_USE_F`).
pub const LOG_EVENT_BINLOG_IN_USE_F: u16 = 0x0001;

/// Raw binlog v4 event type codes.
pub mod event_type {
    pub const UNKNOWN_EVENT: u8 = 0;
    pub const START_EVENT_V3: u8 = 1;
    pub const QUERY_EVENT: u8 = 2;
    pub const STOP_EVENT: u8 = 3;
    pub const ROTATE_EVENT: u8 = 4;
    pub const INTVAR_EVENT: u8 = 5;
    pub const RAND_EVENT: u8 = 13;
    pub const USER_VAR_EVENT: u8 = 14;
    pub const FORMAT_DESCRIPTION_EVENT: u8 = 15;
    pub const XID_EVENT: u8 = 16;
    pub const TABLE_MAP_EVENT: u8 = 19;
    pub const WRITE_ROWS_EVENT_V1: u8 = 23;
    pub const UPDATE_ROWS_EVENT_V1: u8 = 24;
    pub const DELETE_ROWS_EVENT_V1: u8 = 25;
    pub const INCIDENT_EVENT: u8 = 26;
    pub const HEARTBEAT_LOG_EVENT: u8 = 27;
    pub const IGNORABLE_LOG_EVENT: u8 = 28;
    pub const ROWS_QUERY_LOG_EVENT: u8 = 29;
    pub const WRITE_ROWS_EVENT_V2: u8 = 30;
    pub const UPDATE_ROWS_EVENT_V2: u8 = 31;
    pub const DELETE_ROWS_EVENT_V2: u8 = 32;
    pub const GTID_LOG_EVENT: u8 = 33;
    pub const ANONYMOUS_GTID_LOG_EVENT: u8 = 34;
    pub const PREVIOUS_GTIDS_LOG_EVENT: u8 = 35;
    pub const TRANSACTION_CONTEXT_EVENT: u8 = 36;
    pub const VIEW_CHANGE_EVENT: u8 = 37;
    pub const XA_PREPARE_LOG_EVENT: u8 = 38;
    pub const PARTIAL_UPDATE_ROWS_EVENT: u8 = 39;
    pub const TRANSACTION_PAYLOAD_EVENT: u8 = 40;
    pub const HEARTBEAT_LOG_EVENT_V2: u8 = 41;
    pub const GTID_TAGGED_LOG_EVENT: u8 = 42;
}

/// Raw binlog event type code for `TRANSACTION_PAYLOAD_EVENT` (`0x28` = 40).
pub const TRANSACTION_PAYLOAD_EVENT_TYPE: u8 = event_type::TRANSACTION_PAYLOAD_EVENT;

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

    /// Serializes this 19-byte header back into little-endian wire format.
    pub fn to_bytes(self) -> [u8; BINLOG_HEADER_LEN] {
        let mut out = [0u8; BINLOG_HEADER_LEN];
        out[0..4].copy_from_slice(&self.timestamp.to_le_bytes());
        out[4] = self.event_type;
        out[5..9].copy_from_slice(&self.server_id.to_le_bytes());
        out[9..13].copy_from_slice(&self.event_size.to_le_bytes());
        out[13..17].copy_from_slice(&self.log_pos.to_le_bytes());
        out[17..19].copy_from_slice(&self.flags.to_le_bytes());
        out
    }
}

/// Frame-validated and CRC32-verified binlog event ready for decoding/tracking.
///
/// `payload` contains the event body immediately following the 19-byte v4 header,
/// with the trailing 4-byte CRC32 already verified and stripped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedEvent {
    pub start_position: u64,
    pub header: BinlogHeader,
    pub payload: Vec<u8>,
}

impl VerifiedEvent {
    /// Returns the end position of this event in the binlog file.
    pub fn end_position(&self) -> u64 {
        u64::from(self.header.log_pos)
    }
}
