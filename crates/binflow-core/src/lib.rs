//! Pure Rust core for binflow: position, schema decoding, transaction tracking, and Arrow batch assembly.

pub mod error;
pub mod event;
pub mod position;

pub use error::BinflowError;
pub use event::{
    event_type, BinlogHeader, VerifiedEvent, BINLOG_CRC32_LEN, BINLOG_FILE_MAGIC,
    BINLOG_HEADER_LEN, LOG_EVENT_BINLOG_IN_USE_F, TRANSACTION_PAYLOAD_EVENT_TYPE,
};
pub use position::{
    BoundaryKind, ColumnSelection, FilePosition, PhysicalPosition, Subscription, TokenV1,
    BINLOG_START_POSITION,
};

pub const CORE_VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_version_non_empty() {
        assert!(!CORE_VERSION.is_empty());
    }
}
