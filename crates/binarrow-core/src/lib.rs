//! Pure Rust core for binarrow: position, schema decoding, transaction tracking, and Arrow batch assembly.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

pub mod budget;
pub mod changeset;
pub mod decode;
pub mod error;
pub mod event;
pub mod position;
pub mod tracker;

pub use budget::BatchPolicy;
pub use changeset::{
    parse_query_event, parse_rotate_event, spans_schema, transactions_schema, ChangeSetAssembler,
    CoreChangeSet, CoreDdl, CoreTableBatch, ParsedQueryEvent,
};
pub use tracker::TransactionTracker;

pub use decode::{
    compile_table_action, decode_lenenc_u64, decode_rows_into_builder, parse_rows_event,
    parse_table_map, ColumnOp, ColumnSchema, DecodePlan, ParsedRowsEvent, RowImageBuilder, RowsOp,
    SupportedColType, TableAction, TableBatchBuilder, TableSchema, TypedColumnBuilder, WireLayout,
    OP_DELETE, OP_INSERT, OP_UPDATE,
};
pub use error::BinarrowError;
pub use event::{
    event_type, BinlogHeader, VerifiedEvent, BINLOG_CRC32_LEN, BINLOG_FILE_MAGIC,
    BINLOG_HEADER_LEN, LOG_EVENT_BINLOG_IN_USE_F, TRANSACTION_PAYLOAD_EVENT_TYPE,
};
pub use position::{
    validate_binlog_filename, validate_non_empty_epoch, BoundaryKind, ColumnSelection,
    FilePosition, PhysicalPosition, Subscription, TokenV1, BINLOG_START_POSITION,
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
