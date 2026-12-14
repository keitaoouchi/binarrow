//! Transaction-to-ChangeSet aggregation, Arrow index building, and XID boundary sealing.

use std::{collections::HashMap, sync::Arc};

use arrow_array::{
    builder::{BinaryBuilder, UInt32Builder, UInt64Builder},
    ArrayRef, RecordBatch,
};
use arrow_schema::{DataType, Field, Schema};

use crate::{
    decode::{decode_rows_into_builder, DecodePlan, ParsedRowsEvent, TableBatchBuilder},
    error::BinarrowError,
    event::VerifiedEvent,
    position::{BoundaryKind, Subscription, TokenV1},
    tracker::TransactionTracker,
};

/// Single table/schema Arrow batch inside a `CoreChangeSet`.
#[derive(Debug, Clone)]
pub struct CoreTableBatch {
    pub database: String,
    pub table: String,
    pub schema_id: Vec<u8>,
    pub primary_key: Vec<String>,
    pub data: RecordBatch,
}

/// Standalone DDL event emitted in its own `CoreChangeSet`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreDdl {
    pub database: Option<String>,
    pub sql: Vec<u8>,
    pub charset_id: u16,
    pub filename: String,
    pub end_position: u64,
}

/// Committed-boundary Arrow ChangeSet ready for Python export.
#[derive(Debug, Clone)]
pub struct CoreChangeSet {
    pub batches: Vec<CoreTableBatch>,
    pub transactions: RecordBatch,
    pub spans: RecordBatch,
    pub ddl: Option<CoreDdl>,
    pub next_checkpoint: Vec<u8>,
}

/// Parsed fields from a MySQL `QUERY_EVENT` body (header and trailing CRC32 stripped).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedQueryEvent {
    pub database: Option<String>,
    pub sql: Vec<u8>,
    pub charset_id: u16,
}

/// Parses a `QUERY_EVENT` body into `database`, raw `sql` bytes, and client `charset_id`.
pub fn parse_query_event(payload: &[u8]) -> Result<ParsedQueryEvent, BinarrowError> {
    if payload.len() < 13 {
        return Err(BinarrowError::InvalidEvent(format!(
            "QUERY_EVENT payload too short: {} bytes",
            payload.len()
        )));
    }
    let db_len = usize::from(payload[8]);
    let status_vars_len = usize::from(u16::from_le_bytes([payload[11], payload[12]]));
    let status_end = 13 + status_vars_len;
    if payload.len() < status_end + db_len + 1 {
        return Err(BinarrowError::InvalidEvent(
            "QUERY_EVENT truncated before database/SQL body".into(),
        ));
    }

    let status_vars = &payload[13..status_end];
    let charset_id = extract_query_charset_id(status_vars).unwrap_or(0);
    let db_bytes = &payload[status_end..status_end + db_len];
    if payload[status_end + db_len] != 0 {
        return Err(BinarrowError::InvalidEvent(
            "QUERY_EVENT database name missing NUL terminator".into(),
        ));
    }
    let database = if db_bytes.is_empty() {
        None
    } else {
        let s = std::str::from_utf8(db_bytes).map_err(|err| {
            BinarrowError::InvalidEvent(format!("invalid UTF-8 in QUERY_EVENT database: {err}"))
        })?;
        Some(s.to_owned())
    };
    let sql = payload[status_end + db_len + 1..].to_vec();
    Ok(ParsedQueryEvent {
        database,
        sql,
        charset_id,
    })
}

fn extract_query_charset_id(status_vars: &[u8]) -> Option<u16> {
    let mut i = 0usize;
    while i < status_vars.len() {
        let code = status_vars[i];
        i += 1;
        match code {
            0 => i += 4,
            1 => i += 8,
            2 => {
                let n = usize::from(*status_vars.get(i)?);
                i += 1 + n + 1;
            }
            3 => i += 4,
            4 => {
                let lo = *status_vars.get(i)?;
                let hi = *status_vars.get(i + 1)?;
                return Some(u16::from_le_bytes([lo, hi]));
            }
            5 => {
                let n = usize::from(*status_vars.get(i)?);
                i += 1 + n;
            }
            6 => {
                let n = usize::from(*status_vars.get(i)?);
                i += 1 + n;
            }
            7 | 8 | 18 => i += 2,
            9 => i += 8,
            10 => i += 4,
            11 => {
                let u_len = usize::from(*status_vars.get(i)?);
                i += 1 + u_len;
                let h_len = usize::from(*status_vars.get(i)?);
                i += 1 + h_len;
            }
            12 => {
                let cnt = *status_vars.get(i)?;
                i += 1;
                if cnt != 254 {
                    for _ in 0..cnt {
                        while *status_vars.get(i)? != 0 {
                            i += 1;
                        }
                        i += 1;
                    }
                }
            }
            13 => i += 3,
            14 | 15 => {}
            16 | 19 | 20 => i += 1,
            17 => i += 8,
            _ => return None,
        }
    }
    None
}

/// Parses a `ROTATE_EVENT` payload (header and CRC32 stripped) into `(next_pos, next_filename)`.
pub fn parse_rotate_event(payload: &[u8]) -> Result<(u64, String), BinarrowError> {
    let Some((pos_bytes, rest)) = payload.split_first_chunk::<8>() else {
        return Err(BinarrowError::InvalidEvent(format!(
            "ROTATE_EVENT payload too short: {} bytes",
            payload.len()
        )));
    };
    let next_pos = u64::from_le_bytes(*pos_bytes);
    let filename = std::str::from_utf8(rest)
        .map_err(|err| {
            BinarrowError::InvalidEvent(format!("invalid ROTATE filename UTF-8: {err}"))
        })?
        .to_owned();
    Ok((next_pos, filename))
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct BatchKey {
    database: String,
    table: String,
    schema_id: Vec<u8>,
}

#[derive(Debug, Clone)]
struct SpanEntry {
    tx_index: u64,
    batch_id: u32,
    offset: u64,
    length: u64,
}

#[derive(Debug, Clone)]
struct TxEntry {
    tx_key: Vec<u8>,
    first_span: u64,
    span_count: u64,
}

/// Returns the Arrow schema for `ChangeSet.transactions`.
pub fn transactions_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("tx_key", DataType::Binary, false),
        Field::new("first_span", DataType::UInt64, false),
        Field::new("span_count", DataType::UInt64, false),
    ]))
}

/// Returns the Arrow schema for `ChangeSet.spans`.
pub fn spans_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("tx_index", DataType::UInt64, false),
        Field::new("batch_id", DataType::UInt32, false),
        Field::new("offset", DataType::UInt64, false),
        Field::new("length", DataType::UInt64, false),
    ]))
}

fn build_transactions_batch(entries: &[TxEntry]) -> Result<RecordBatch, BinarrowError> {
    let mut tx_key_b = BinaryBuilder::with_capacity(entries.len(), entries.len() * 48);
    let mut first_span_b = UInt64Builder::with_capacity(entries.len());
    let mut span_count_b = UInt64Builder::with_capacity(entries.len());

    for e in entries {
        tx_key_b.append_value(&e.tx_key);
        first_span_b.append_value(e.first_span);
        span_count_b.append_value(e.span_count);
    }

    RecordBatch::try_new(
        transactions_schema(),
        vec![
            Arc::new(tx_key_b.finish()) as ArrayRef,
            Arc::new(first_span_b.finish()) as ArrayRef,
            Arc::new(span_count_b.finish()) as ArrayRef,
        ],
    )
    .map_err(|err| {
        BinarrowError::InvalidEvent(format!("failed to build transactions batch: {err}"))
    })
}

fn build_spans_batch(entries: &[SpanEntry]) -> Result<RecordBatch, BinarrowError> {
    let mut tx_idx_b = UInt64Builder::with_capacity(entries.len());
    let mut batch_id_b = UInt32Builder::with_capacity(entries.len());
    let mut offset_b = UInt64Builder::with_capacity(entries.len());
    let mut length_b = UInt64Builder::with_capacity(entries.len());

    for e in entries {
        tx_idx_b.append_value(e.tx_index);
        batch_id_b.append_value(e.batch_id);
        offset_b.append_value(e.offset);
        length_b.append_value(e.length);
    }

    RecordBatch::try_new(
        spans_schema(),
        vec![
            Arc::new(tx_idx_b.finish()) as ArrayRef,
            Arc::new(batch_id_b.finish()) as ArrayRef,
            Arc::new(offset_b.finish()) as ArrayRef,
            Arc::new(length_b.finish()) as ArrayRef,
        ],
    )
    .map_err(|err| BinarrowError::InvalidEvent(format!("failed to build spans batch: {err}")))
}

/// Builds a standalone DDL `CoreChangeSet` (empty `batches`, 0-row `transactions` and `spans`).
pub(crate) fn build_ddl_changeset(
    ddl: CoreDdl,
    source_uuid: &[u8],
    log_epoch: &str,
    subscription_hash: &[u8; 32],
) -> Result<CoreChangeSet, BinarrowError> {
    let token = TokenV1 {
        boundary_kind: BoundaryKind::Ddl,
        source_uuid: source_uuid.to_vec(),
        log_epoch: log_epoch.to_owned(),
        subscription_hash: *subscription_hash,
        filename: ddl.filename.clone(),
        next_position: ddl.end_position,
    }
    .encode()?;

    Ok(CoreChangeSet {
        batches: Vec::new(),
        transactions: build_transactions_batch(&[])?,
        spans: build_spans_batch(&[])?,
        ddl: Some(ddl),
        next_checkpoint: token,
    })
}

/// Cohesive buffer of committed transactions and Arrow builders sealed together into a `CoreChangeSet`.
pub(crate) struct BatchAccumulator {
    batch_builders: Vec<TableBatchBuilder>,
    batch_index: HashMap<BatchKey, u32>,
    tx_entries: Vec<TxEntry>,
    span_entries: Vec<SpanEntry>,
    total_rows: usize,
    tracked_bytes: usize,
    last_committed: Option<(String, u64)>,
}

impl BatchAccumulator {
    pub fn new() -> Self {
        Self {
            batch_builders: Vec::new(),
            batch_index: HashMap::new(),
            tx_entries: Vec::new(),
            span_entries: Vec::new(),
            total_rows: 0,
            tracked_bytes: 0,
            last_committed: None,
        }
    }

    pub fn clear(&mut self) {
        self.batch_builders.clear();
        self.batch_index.clear();
        self.tx_entries.clear();
        self.span_entries.clear();
        self.total_rows = 0;
        self.tracked_bytes = 0;
        self.last_committed = None;
    }

    pub fn committed_tx_count(&self) -> usize {
        self.tx_entries.len()
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn tracked_bytes(&self) -> usize {
        self.tracked_bytes
    }

    pub fn next_tx_coords(&self) -> Result<(u64, u64), BinarrowError> {
        let tx_index = u64::try_from(self.tx_entries.len())
            .map_err(|_| BinarrowError::BatchBudgetExceeded("tx_index overflow".into()))?;
        let first_span = u64::try_from(self.span_entries.len())
            .map_err(|_| BinarrowError::BatchBudgetExceeded("span_index overflow".into()))?;
        Ok((tx_index, first_span))
    }

    pub fn contains_batch(&self, database: &str, table: &str, schema_id: &[u8]) -> bool {
        let key = BatchKey {
            database: database.to_owned(),
            table: table.to_owned(),
            schema_id: schema_id.to_vec(),
        };
        self.batch_index.contains_key(&key)
    }

    pub fn append_decoded_rows(
        &mut self,
        rows_ev: &ParsedRowsEvent<'_>,
        plan: &Arc<DecodePlan>,
        first_span: u64,
        tx_index: u64,
    ) -> Result<(usize, usize), BinarrowError> {
        // Avoid allocating 0-row builders so batch_ids remain 1:1 with emitted CoreTableBatches.
        if rows_ev.rows_data.is_empty() {
            return Ok((0, 0));
        }
        let (batch_id, is_new) = self.get_or_insert_batch(plan)?;
        let builder = &mut self.batch_builders[batch_id as usize];
        let before_bytes = if is_new { 0 } else { builder.approx_bytes() };
        let offset = u64::try_from(builder.num_rows())
            .map_err(|_| BinarrowError::BatchBudgetExceeded("batch row offset overflow".into()))?;

        let appended = decode_rows_into_builder(rows_ev, plan, builder)?;
        let after_bytes = builder.approx_bytes();
        let builder_delta = if is_new {
            after_bytes.max(crate::budget::new_builder_init_bytes(plan))
        } else {
            after_bytes.saturating_sub(before_bytes)
        };
        let mut added_bytes = builder_delta.max(rows_ev.rows_data.len());

        if appended > 0 {
            self.total_rows = self.total_rows.saturating_add(appended);
            if append_coalesced_span(
                &mut self.span_entries,
                first_span as usize,
                tx_index,
                batch_id,
                offset,
                appended as u64,
            )? {
                added_bytes = added_bytes.saturating_add(28);
            }
        }
        Ok((appended, added_bytes))
    }

    pub fn record_committed_tx(
        &mut self,
        tx_key: Vec<u8>,
        first_span: u64,
        filename: String,
        end_pos: u64,
        added_bytes: usize,
    ) {
        let span_count = (self.span_entries.len() as u64) - first_span;
        self.tx_entries.push(TxEntry {
            tx_key,
            first_span,
            span_count,
        });
        self.tracked_bytes = self.tracked_bytes.saturating_add(added_bytes);
        self.last_committed = Some((filename, end_pos));
    }

    fn get_or_insert_batch(
        &mut self,
        plan: &Arc<DecodePlan>,
    ) -> Result<(u32, bool), BinarrowError> {
        let key = BatchKey {
            database: plan.database.clone(),
            table: plan.table.clone(),
            schema_id: plan.schema_id.clone(),
        };
        if let Some(&id) = self.batch_index.get(&key) {
            return Ok((id, false));
        }
        let id = u32::try_from(self.batch_builders.len())
            .map_err(|_| BinarrowError::BatchBudgetExceeded("batch_id u32 overflow".into()))?;
        self.batch_builders
            .push(TableBatchBuilder::new(plan.clone(), 16));
        self.batch_index.insert(key, id);
        Ok((id, true))
    }

    pub fn seal(
        &mut self,
        source_uuid: &[u8],
        log_epoch: &str,
        subscription_hash: &[u8; 32],
    ) -> Result<Option<CoreChangeSet>, BinarrowError> {
        let Some((filename, end_pos)) = self.last_committed.take() else {
            return Ok(None);
        };

        let tx_entries = std::mem::take(&mut self.tx_entries);
        let span_entries = std::mem::take(&mut self.span_entries);
        let builders = std::mem::take(&mut self.batch_builders);
        self.batch_index.clear();
        self.total_rows = 0;
        self.tracked_bytes = 0;

        let mut batches = Vec::with_capacity(builders.len());
        for b in builders {
            if b.num_rows() == 0 {
                return Err(BinarrowError::InvalidEvent(
                    "internal invariant violated: zero-row batch builder present at seal".into(),
                ));
            }
            let plan = b.plan.clone();
            let data = b.finish()?;
            batches.push(CoreTableBatch {
                database: plan.database.clone(),
                table: plan.table.clone(),
                schema_id: plan.schema_id.clone(),
                primary_key: plan.primary_key.clone(),
                data,
            });
        }

        let transactions = build_transactions_batch(&tx_entries)?;
        let spans = build_spans_batch(&span_entries)?;
        let next_checkpoint = TokenV1 {
            boundary_kind: BoundaryKind::Transaction,
            source_uuid: source_uuid.to_vec(),
            log_epoch: log_epoch.to_owned(),
            subscription_hash: *subscription_hash,
            filename,
            next_position: end_pos,
        }
        .encode()?;

        Ok(Some(CoreChangeSet {
            batches,
            transactions,
            spans,
            ddl: None,
            next_checkpoint,
        }))
    }
}

fn append_coalesced_span(
    spans: &mut Vec<SpanEntry>,
    tx_first_span: usize,
    tx_index: u64,
    batch_id: u32,
    offset: u64,
    length: u64,
) -> Result<bool, BinarrowError> {
    if spans.len() > tx_first_span {
        if let Some(last) = spans.last_mut() {
            if last.tx_index == tx_index
                && last.batch_id == batch_id
                && last.offset.checked_add(last.length) == Some(offset)
            {
                last.length = last.length.checked_add(length).ok_or_else(|| {
                    BinarrowError::BatchBudgetExceeded("span length overflow".into())
                })?;
                return Ok(false);
            }
        }
    }
    spans.push(SpanEntry {
        tx_index,
        batch_id,
        offset,
        length,
    });
    Ok(true)
}

/// Offline / single-batch `ChangeSet` assembler delegating to the canonical `TransactionTracker`.
pub struct ChangeSetAssembler {
    tracker: TransactionTracker,
}

impl ChangeSetAssembler {
    pub fn new(
        source_uuid: Vec<u8>,
        log_epoch: String,
        subscription: Subscription,
        initial_filename: String,
    ) -> Result<Self, BinarrowError> {
        let mut tracker = TransactionTracker::new(
            source_uuid,
            log_epoch,
            subscription,
            crate::budget::BatchPolicy::unbounded(),
            initial_filename,
        )?;
        tracker.set_allow_ddl(false);
        Ok(Self { tracker })
    }

    /// Returns whether an uncommitted transaction is currently open (`BEGIN` seen without `XID`).
    pub fn in_transaction(&self) -> bool {
        self.tracker.in_transaction()
    }

    /// Returns the number of committed transactions currently buffered in this assembler.
    pub fn committed_tx_count(&self) -> usize {
        self.tracker.committed_tx_count()
    }

    /// Returns total rows currently buffered across all committed `TableBatchBuilder`s.
    pub fn total_rows(&self) -> usize {
        self.tracker.total_rows()
    }

    /// Feeds one verified binlog event into the assembler.
    pub fn push_event(&mut self, ev: VerifiedEvent) -> Result<(), BinarrowError> {
        self.tracker.push_event(ev)
    }

    /// Verifies that no uncommitted transaction remains at clean end-of-stream.
    pub fn finish_eof(&mut self) -> Result<(), BinarrowError> {
        self.tracker.finish_eof_without_flushing()
    }

    /// Seals all buffered committed transactions into a `CoreChangeSet` and resets buffers.
    pub fn seal(&mut self) -> Result<Option<CoreChangeSet>, BinarrowError> {
        if let Some(cs) = self.tracker.pop_ready() {
            return Ok(Some(cs));
        }
        self.tracker.flush()
    }
}
