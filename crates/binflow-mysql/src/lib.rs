//! MySQL binlog file reader and live replication transport adapter for binflow.

pub mod transport;

pub use transport::{
    AsyncBinlogTransport, BinlogHeader, FrameDecoder, RawBinlogFrame, TransportStats,
    BINLOG_HEADER_LEN, BUFFER_RESERVE_STEP_BYTES, DEFAULT_MAX_EVENT_BYTES, MYSQL_MAX_PACKET_LEN,
    MYSQL_PACKET_HEADER_LEN, TRANSACTION_PAYLOAD_EVENT_TYPE,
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
