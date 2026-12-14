//! Pure Rust core for binflow: position, schema decoding, transaction tracking, and Arrow batch assembly.

pub mod error;
pub mod position;

pub use error::BinflowError;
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
