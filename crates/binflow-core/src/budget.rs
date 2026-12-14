//! Batch soft targets and pre-allocation memory budget enforcement.

use std::collections::HashSet;

use crate::{
    decode::{
        measure_rows_event_prealloc, DecodePlan, ParsedRowsEvent, SupportedColType, TableAction,
    },
    error::BinflowError,
    event::BINLOG_HEADER_LEN,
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
            || self.max_event_bytes < BINLOG_HEADER_LEN
            || self.max_builder_bytes == 0
        {
            return Err(BinflowError::InvalidEvent(
                "invalid BatchPolicy: targets and limits must be positive".into(),
            ));
        }
        Ok(())
    }

    /// Returns an unbounded policy used internally when sealing only at explicit `seal()` calls.
    pub(crate) fn unbounded() -> Self {
        Self {
            target_rows: usize::MAX,
            target_bytes: usize::MAX,
            target_transactions: usize::MAX,
            linger_ms: 0,
            max_event_bytes: usize::MAX,
            max_builder_bytes: usize::MAX,
        }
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

pub(crate) struct PreparedRowsOp<'a> {
    pub rows_ev: ParsedRowsEvent<'a>,
    pub action: TableAction,
    pub measured: Option<(usize, usize)>,
}

/// Computes initial Arrow builder pre-allocation capacity bytes for a new `TableBatchBuilder(..., 16)`.
pub(crate) fn new_builder_init_bytes(plan: &DecodePlan) -> usize {
    const INIT_CAP: usize = 16;
    let per_image_init: usize = plan
        .target_types
        .iter()
        .map(|t| match t {
            SupportedColType::Int8 | SupportedColType::UInt8 => INIT_CAP,
            SupportedColType::Int16 | SupportedColType::UInt16 => INIT_CAP * 2,
            SupportedColType::Int32 | SupportedColType::UInt32 => INIT_CAP * 4,
            SupportedColType::Int64 | SupportedColType::UInt64 => INIT_CAP * 8,
            SupportedColType::Binary | SupportedColType::Utf8 => INIT_CAP * 32 + (INIT_CAP + 1) * 4,
        })
        .sum();
    INIT_CAP + 2 * per_image_init
}

fn per_row_fixed_arrow_bytes(plan: &DecodePlan) -> usize {
    let per_image: usize = plan
        .target_types
        .iter()
        .map(|t| match t {
            SupportedColType::Int8 | SupportedColType::UInt8 => 2,
            SupportedColType::Int16 | SupportedColType::UInt16 => 3,
            SupportedColType::Int32 | SupportedColType::UInt32 => 5,
            SupportedColType::Int64 | SupportedColType::UInt64 => 9,
            // 4-byte i32 offset + validity bit per image; variable payload counted once from wire image.
            SupportedColType::Binary | SupportedColType::Utf8 => 5,
        })
        .sum();
    1 + 2 * per_image
}

/// Validates and sizes every `RowsEvent` in a pre-parsed transaction BEFORE mutating builders.
///
/// Uses O(rows) pointer skipping (`measure_rows_event_prealloc`) to avoid both under-estimating
/// wide all-NULL tables and over-estimating single large BLOB rows.
pub(crate) fn estimate_parsed_tx_arrow_bytes<F>(
    ops: &mut [PreparedRowsOp<'_>],
    mut has_existing_builder: F,
) -> Result<usize, BinflowError>
where
    F: FnMut(&str, &str, &[u8]) -> bool,
{
    let mut needed: usize = 128; // Worst-case tx_key + TxEntry metadata
    let mut seen_new_batches: HashSet<(String, String, Vec<u8>)> = HashSet::new();

    for op in ops.iter_mut() {
        let TableAction::Decode(plan) = &op.action else {
            continue;
        };
        let (row_count, var_payload_bytes) = measure_rows_event_prealloc(&op.rows_ev, plan)?;
        op.measured = Some((row_count, var_payload_bytes));
        if row_count == 0 {
            continue;
        }

        if !has_existing_builder(&plan.database, &plan.table, &plan.schema_id) {
            let key = (
                plan.database.clone(),
                plan.table.clone(),
                plan.schema_id.clone(),
            );
            if seen_new_batches.insert(key) {
                needed = needed.saturating_add(new_builder_init_bytes(plan));
            }
        }

        let per_row = per_row_fixed_arrow_bytes(plan);
        needed = needed
            .saturating_add(row_count.saturating_mul(per_row))
            .saturating_add(var_payload_bytes)
            .saturating_add(28); // SpanEntry overhead
    }

    Ok(needed)
}

/// Checks pre-allocation `max_builder_bytes` budget and distinguishes `TransactionTooLarge`
/// from `BatchBudgetExceeded`.
pub(crate) fn check_builder_budget(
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
