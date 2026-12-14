//! Batch soft targets and pre-allocation memory budget enforcement.

use crate::{
    decode::{parse_rows_event, TableAction, WireLayout},
    error::BinflowError,
    event::{event_type, VerifiedEvent},
};

/// Batch emission targets and hard pre-allocation memory caps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchPolicy {
    pub target_rows: usize,
    pub target_bytes: usize,
    pub target_transactions: usize,
    pub linger_ms: u64,
    pub max_event_bytes: usize,
    pub max_builder_bytes: usize,
}

impl Default for BatchPolicy {
    fn default() -> Self {
        Self {
            target_rows: 8192,
            target_bytes: 8 * 1024 * 1024,
            target_transactions: 1024,
            linger_ms: 100,
            max_event_bytes: 64 * 1024 * 1024,
            max_builder_bytes: 256 * 1024 * 1024,
        }
    }
}

impl BatchPolicy {
    /// Validates that all policy limits are positive and structurally consistent.
    pub fn validate(&self) -> Result<(), BinflowError> {
        if self.target_rows == 0
            || self.target_bytes == 0
            || self.target_transactions == 0
            || self.max_event_bytes < 19
            || self.max_builder_bytes == 0
        {
            return Err(BinflowError::InvalidEvent(
                "invalid BatchPolicy: targets and limits must be positive".into(),
            ));
        }
        Ok(())
    }

    /// Returns whether buffered committed transactions have reached any soft emission target.
    pub fn should_flush_soft(
        &self,
        committed_tx_count: usize,
        total_rows: usize,
        buffered_bytes: usize,
    ) -> bool {
        committed_tx_count >= self.target_transactions
            || total_rows >= self.target_rows
            || buffered_bytes >= self.target_bytes
    }
}

/// Estimates the Arrow builder and metadata bytes required by `staged` BEFORE allocating
/// into `TableBatchBuilder`s, ignoring unsubscribed tables.
///
/// Used to enforce `max_builder_bytes` prior to builder growth and distinguish
/// `TransactionTooLarge` (`committed_tx_count == 0`) from `BatchBudgetExceeded` (`>= 1`).
pub fn estimate_staged_tx_arrow_bytes<F>(
    staged: &[VerifiedEvent],
    mut lookup_action: F,
) -> Result<usize, BinflowError>
where
    F: FnMut(u64) -> Option<TableAction>,
{
    // Account for tx_entries entry (~128 B worst-case tx_key + offsets).
    let mut needed: usize = 128;

    for ev in staged {
        match ev.header.event_type {
            event_type::WRITE_ROWS_EVENT_V2
            | event_type::UPDATE_ROWS_EVENT_V2
            | event_type::DELETE_ROWS_EVENT_V2 => {
                let rows_ev = parse_rows_event(ev.header.event_type, &ev.payload)?;
                let action = lookup_action(rows_ev.table_id);
                let raw_data_len = rows_ev.rows_data.len();
                match action {
                    Some(TableAction::Ignored) => continue,
                    Some(TableAction::Decode(plan)) => {
                        let min_wire_row_bytes: usize = plan
                            .wire_ops
                            .iter()
                            .map(|op| match op {
                                crate::decode::ColumnOp::Decode { wire, .. }
                                | crate::decode::ColumnOp::Skip { wire } => min_wire_len(*wire),
                            })
                            .sum::<usize>()
                            + plan.wire_ops.len().div_ceil(8);
                        let est_rows = if min_wire_row_bytes == 0 {
                            1
                        } else {
                            (raw_data_len / min_wire_row_bytes.max(1)).max(1)
                        };
                        let per_row_arrow_bytes: usize = 1 + 2 * plan
                            .target_types
                            .iter()
                            .map(|t| match t {
                                crate::decode::SupportedColType::Int8
                                | crate::decode::SupportedColType::UInt8 => 2,
                                crate::decode::SupportedColType::Int16
                                | crate::decode::SupportedColType::UInt16 => 3,
                                crate::decode::SupportedColType::Int32
                                | crate::decode::SupportedColType::UInt32 => 5,
                                crate::decode::SupportedColType::Int64
                                | crate::decode::SupportedColType::UInt64 => 9,
                                crate::decode::SupportedColType::Binary
                                | crate::decode::SupportedColType::Utf8 => 8,
                            })
                            .sum::<usize>();
                        // Data payload bytes + fixed scalar widths + span entry (28B).
                        needed = needed
                            .saturating_add(raw_data_len)
                            .saturating_add(est_rows.saturating_mul(per_row_arrow_bytes))
                            .saturating_add(28);
                    }
                    None => {
                        // Unresolved TableMap fallback: conservative raw_data_len + span overhead.
                        needed = needed.saturating_add(raw_data_len).saturating_add(64);
                    }
                }
            }
            _ => {}
        }
    }

    Ok(needed)
}

fn min_wire_len(wire: WireLayout) -> usize {
    match wire {
        WireLayout::I8 | WireLayout::U8 => 1,
        WireLayout::I16 | WireLayout::U16 => 2,
        WireLayout::I24 | WireLayout::U24 => 3,
        WireLayout::I32 | WireLayout::U32 => 4,
        WireLayout::I64 | WireLayout::U64 => 8,
        WireLayout::Blob { len_bytes } => usize::from(len_bytes),
        WireLayout::VarBytes { len_is_two_bytes } => {
            if len_is_two_bytes {
                2
            } else {
                1
            }
        }
        WireLayout::FixedBytes { len } | WireLayout::FixedLen(len) => len,
    }
}

/// Checks pre-allocation `max_builder_bytes` budget and distinguishes `TransactionTooLarge`
/// from `BatchBudgetExceeded`.
pub fn check_builder_budget(
    policy: &BatchPolicy,
    committed_tx_count: usize,
    current_buffered_bytes: usize,
    incoming_tx_bytes: usize,
) -> Result<(), BinflowError> {
    if committed_tx_count == 0 {
        if incoming_tx_bytes > policy.max_builder_bytes {
            return Err(BinflowError::TransactionTooLarge(format!(
                "single transaction estimated {incoming_tx_bytes} bytes exceeds max_builder_bytes {}",
                policy.max_builder_bytes
            )));
        }
        return Ok(());
    }

    let projected = current_buffered_bytes.saturating_add(incoming_tx_bytes);
    if projected > policy.max_builder_bytes {
        return Err(BinflowError::BatchBudgetExceeded(format!(
            "accumulated buffered {current_buffered_bytes} + next transaction {incoming_tx_bytes} = {projected} bytes exceeds max_builder_bytes {}; retry from last checkpoint with target_transactions=1",
            policy.max_builder_bytes
        )));
    }
    Ok(())
}
