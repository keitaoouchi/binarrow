//! MySQL binlog file reader and live replication transport adapter for binflow.

pub mod file;
pub mod header;
pub mod live;
pub mod transport;

pub use binflow_core::{
    event_type, parse_rotate_event as parse_rotate_event_helper, BinlogHeader, VerifiedEvent,
    BINLOG_CRC32_LEN, BINLOG_FILE_MAGIC, BINLOG_HEADER_LEN, TRANSACTION_PAYLOAD_EVENT_TYPE,
};
pub use file::BinlogFileReader;
pub use header::{
    validate_header_before_alloc, verify_crc32_and_payload, verify_frame_to_event, ChecksumAlg,
    FormatDescriptionInfo,
};
pub use live::{LiveBinlogStream, LiveConfig, LiveStart};
pub use transport::{
    AsyncBinlogTransport, FrameDecoder, RawBinlogFrame, TransportStats, BUFFER_RESERVE_STEP_BYTES,
    DEFAULT_MAX_EVENT_BYTES, MYSQL_MAX_PACKET_LEN, MYSQL_PACKET_HEADER_LEN,
};

pub fn core_version() -> &'static str {
    binflow_core::CORE_VERSION
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reexports_core_version() {
        assert!(!core_version().is_empty());
    }
}
