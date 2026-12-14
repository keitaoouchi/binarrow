//! Typed domain errors for the binarrow core engine.

/// Errors produced across source connection, checkpoint validation, schema/projection
/// matching, event parsing, and memory budget enforcement.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BinarrowError {
    #[error("source error: {0}")]
    SourceError(String),
    #[error("checkpoint error: {0}")]
    CheckpointError(String),
    #[error("schema mismatch: {0}")]
    SchemaMismatch(String),
    #[error("unsupported event: {0}")]
    UnsupportedEvent(String),
    #[error("invalid event: {0}")]
    InvalidEvent(String),
    #[error("transaction too large: {0}")]
    TransactionTooLarge(String),
    #[error("batch budget exceeded: {0}")]
    BatchBudgetExceeded(String),
}

impl BinarrowError {
    /// Constructs an `UnsupportedEvent` error for a single binlog event exceeding `max_event_bytes`.
    pub fn oversized_event(event_size: usize, max_event_bytes: usize) -> Self {
        Self::UnsupportedEvent(format!(
            "binlog event size {event_size} bytes exceeds max_event_bytes {max_event_bytes}"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_event_formats_variant_and_bounds() {
        let err = BinarrowError::oversized_event(67_108_865, 67_108_864);
        assert!(matches!(err, BinarrowError::UnsupportedEvent(_)));
        let rendered = err.to_string();
        assert!(rendered.contains("67108865"));
        assert!(rendered.contains("67108864"));
        if let BinarrowError::UnsupportedEvent(inner) = err {
            assert!(inner.contains("67108865"));
            assert!(inner.contains("67108864"));
        }
    }
}
