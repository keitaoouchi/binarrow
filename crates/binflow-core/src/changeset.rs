//! Transaction-to-ChangeSet aggregation, Arrow index building, and XID boundary sealing.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use arrow_array::{
    builder::{BinaryBuilder, UInt32Builder, UInt64Builder},
    ArrayRef, RecordBatch,
};
use arrow_schema::{DataType, Field, Schema};

use crate::{
    decode::{
        compile_table_action, decode_rows_into_builder, parse_rows_event, parse_table_map,
        DecodePlan, TableAction, TableBatchBuilder,
    },
    error::BinflowError,
    event::{event_type, VerifiedEvent},
    position::{BoundaryKind, PhysicalPosition, Subscription, TokenV1},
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
pub fn parse_query_event(payload: &[u8]) -> Result<ParsedQueryEvent, BinflowError> {
    if payload.len() < 13 {
        return Err(BinflowError::InvalidEvent(format!(
            "QUERY_EVENT payload too short: {} bytes",
            payload.len()
        )));
    }
    let db_len = usize::from(payload[8]);
    let status_vars_len = usize::from(u16::from_le_bytes([payload[11], payload[12]]));
    let status_end = 13 + status_vars_len;
    if payload.len() < status_end + db_len + 1 {
        return Err(BinflowError::InvalidEvent(
            "QUERY_EVENT truncated before database/SQL body".into(),
        ));
    }

    let status_vars = &payload[13..status_end];
    let charset_id = extract_query_charset_id(status_vars).unwrap_or(0);
    let db_bytes = &payload[status_end..status_end + db_len];
    if payload[status_end + db_len] != 0 {
        return Err(BinflowError::InvalidEvent(
            "QUERY_EVENT database name missing NUL terminator".into(),
        ));
    }
    let database = if db_bytes.is_empty() {
        None
    } else {
        let s = std::str::from_utf8(db_bytes).map_err(|err| {
            BinflowError::InvalidEvent(format!("invalid UTF-8 in QUERY_EVENT database: {err}"))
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
            0 => i += 4, // Q_FLAGS2_CODE
            1 => i += 8, // Q_SQL_MODE_CODE
            2 => {
                // Q_CATALOG_CODE
                let n = usize::from(*status_vars.get(i)?);
                i += 1 + n + 1;
            }
            3 => i += 4, // Q_AUTO_INCREMENT
            4 => {
                // Q_CHARSET_CODE: client_cs, conn_cs, srv_cs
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

/// Parses a non-fake `ROTATE_EVENT` payload (header and CRC32 stripped) into `(next_pos, next_filename)`.
pub fn parse_rotate_event(payload: &[u8]) -> Result<(u64, String), BinflowError> {
    if payload.len() < 8 {
        return Err(BinflowError::InvalidEvent(format!(
            "ROTATE_EVENT payload too short: {} bytes",
            payload.len()
        )));
    }
    let next_pos = u64::from_le_bytes(payload[..8].try_into().expect("8-byte slice"));
    let filename = std::str::from_utf8(&payload[8..])
        .map_err(|err| BinflowError::InvalidEvent(format!("invalid ROTATE filename UTF-8: {err}")))?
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

fn build_transactions_batch(entries: &[TxEntry]) -> Result<RecordBatch, BinflowError> {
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
    .map_err(|err| BinflowError::InvalidEvent(format!("failed to build transactions batch: {err}")))
}

fn build_spans_batch(entries: &[SpanEntry]) -> Result<RecordBatch, BinflowError> {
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
    .map_err(|err| BinflowError::InvalidEvent(format!("failed to build spans batch: {err}")))
}

/// Builds a standalone DDL `CoreChangeSet` (empty `batches`, 0-row `transactions` and `spans`).
pub fn build_ddl_changeset(
    ddl: CoreDdl,
    source_uuid: &[u8],
    log_epoch: &str,
    subscription_hash: &[u8; 32],
) -> Result<CoreChangeSet, BinflowError> {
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

/// Accumulates committed transactions into Arrow builders and seals `CoreChangeSet`s on demand.
///
/// Uncommitted transactions are buffered separately and only decoded into the Arrow builders when
/// `XID_EVENT` arrives, ensuring XID-less or truncated transactions never leak into committed state.
pub struct ChangeSetAssembler {
    source_uuid: Vec<u8>,
    log_epoch: String,
    subscription: Subscription,
    subscription_hash: [u8; 32],
    current_filename: String,
    table_actions: BTreeMap<u64, TableAction>,
    active_tx: Option<Vec<VerifiedEvent>>,
    batch_builders: Vec<TableBatchBuilder>,
    batch_index: HashMap<BatchKey, u32>,
    tx_entries: Vec<TxEntry>,
    span_entries: Vec<SpanEntry>,
    total_rows: usize,
    last_committed: Option<(String, u64)>,
}

impl ChangeSetAssembler {
    pub fn new(
        source_uuid: Vec<u8>,
        log_epoch: String,
        subscription: Subscription,
        initial_filename: String,
    ) -> Self {
        let subscription_hash = subscription.hash_v1();
        Self {
            source_uuid,
            log_epoch,
            subscription,
            subscription_hash,
            current_filename: initial_filename,
            table_actions: BTreeMap::new(),
            active_tx: None,
            batch_builders: Vec::new(),
            batch_index: HashMap::new(),
            tx_entries: Vec::new(),
            span_entries: Vec::new(),
            total_rows: 0,
            last_committed: None,
        }
    }

    /// Returns whether an uncommitted transaction is currently open (`BEGIN` seen without `XID`).
    pub fn in_transaction(&self) -> bool {
        self.active_tx.is_some()
    }

    /// Returns the number of committed transactions currently buffered in this assembler.
    pub fn committed_tx_count(&self) -> usize {
        self.tx_entries.len()
    }

    /// Returns total rows currently buffered across all committed `TableBatchBuilder`s.
    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    /// Discards any uncommitted transaction events (e.g. on EOF/disconnect before XID).
    pub fn discard_uncommitted(&mut self) {
        self.active_tx = None;
    }

    /// Feeds one verified binlog event into the assembler.
    ///
    /// For `B06` scope, handles `FORMAT_DESCRIPTION_EVENT`, `PREVIOUS_GTIDS`, `GTID`, `ROTATE`,
    /// `QUERY("BEGIN" | "ROLLBACK")`, `TABLE_MAP`, `WRITE_ROWS_EVENT_V2`, and `XID_EVENT`.
    pub fn push_event(&mut self, ev: VerifiedEvent) -> Result<(), BinflowError> {
        match ev.header.event_type {
            event_type::FORMAT_DESCRIPTION_EVENT
            | event_type::PREVIOUS_GTIDS_LOG_EVENT
            | event_type::GTID_LOG_EVENT
            | event_type::ANONYMOUS_GTID_LOG_EVENT
            | event_type::HEARTBEAT_LOG_EVENT
            | event_type::HEARTBEAT_LOG_EVENT_V2 => Ok(()),
            event_type::ROTATE_EVENT => {
                if ev.header.timestamp != 0 && ev.header.log_pos != 0 {
                    let (_pos, next_file) = parse_rotate_event(&ev.payload)?;
                    self.current_filename = next_file;
                    self.table_actions.clear();
                }
                Ok(())
            }
            event_type::QUERY_EVENT => {
                let q = parse_query_event(&ev.payload)?;
                let sql_trimmed = std::str::from_utf8(&q.sql)
                    .map_err(|err| {
                        BinflowError::InvalidEvent(format!("invalid UTF-8 in QUERY SQL: {err}"))
                    })?
                    .trim();
                if sql_trimmed.eq_ignore_ascii_case("BEGIN") {
                    if self.active_tx.is_some() {
                        return Err(BinflowError::InvalidEvent(
                            "nested BEGIN encountered without XID".into(),
                        ));
                    }
                    self.active_tx = Some(Vec::new());
                    Ok(())
                } else if sql_trimmed.eq_ignore_ascii_case("ROLLBACK") {
                    self.active_tx = None;
                    Ok(())
                } else {
                    Err(BinflowError::UnsupportedEvent(format!(
                        "QUERY_EVENT outside BEGIN/ROLLBACK requires B09 tracker (got {sql_trimmed:?})"
                    )))
                }
            }
            event_type::TABLE_MAP_EVENT => {
                let buf = self.active_tx.as_mut().ok_or_else(|| {
                    BinflowError::InvalidEvent(
                        "TABLE_MAP_EVENT encountered outside active BEGIN..XID transaction".into(),
                    )
                })?;
                buf.push(ev);
                Ok(())
            }
            event_type::WRITE_ROWS_EVENT_V2
            | event_type::UPDATE_ROWS_EVENT_V2
            | event_type::DELETE_ROWS_EVENT_V2 => {
                let buf = self.active_tx.as_mut().ok_or_else(|| {
                    BinflowError::InvalidEvent(
                        "RowsEvent encountered outside active BEGIN..XID transaction".into(),
                    )
                })?;
                buf.push(ev);
                Ok(())
            }
            event_type::PARTIAL_UPDATE_ROWS_EVENT => Err(BinflowError::UnsupportedEvent(
                "PARTIAL_UPDATE_ROWS_EVENT (type 39) is unsupported in v0.1".into(),
            )),
            event_type::XID_EVENT => {
                let end_pos = ev.end_position();
                let staged = self.active_tx.take().ok_or_else(|| {
                    BinflowError::InvalidEvent(
                        "XID_EVENT encountered without preceding BEGIN".into(),
                    )
                })?;
                self.commit_staged_tx(staged, end_pos)
            }
            other => Err(BinflowError::UnsupportedEvent(format!(
                "unsupported binlog event type {other}"
            ))),
        }
    }

    /// Verifies that no uncommitted transaction remains at clean end-of-stream.
    pub fn finish_eof(&mut self) -> Result<(), BinflowError> {
        if self.active_tx.is_some() {
            self.active_tx = None;
            return Err(BinflowError::InvalidEvent(
                "binlog stream ended inside uncommitted transaction (missing XID)".into(),
            ));
        }
        Ok(())
    }

    fn commit_staged_tx(
        &mut self,
        staged: Vec<VerifiedEvent>,
        xid_end_pos: u64,
    ) -> Result<(), BinflowError> {
        let tx_index = self.tx_entries.len() as u64;
        let first_span = self.span_entries.len() as u64;
        let tx_key = PhysicalPosition::new(
            self.source_uuid.clone(),
            self.log_epoch.clone(),
            self.current_filename.clone(),
            xid_end_pos,
        )?
        .tx_key();

        for ev in staged {
            match ev.header.event_type {
                event_type::TABLE_MAP_EVENT => {
                    let schema = parse_table_map(&ev.payload)?;
                    let action = compile_table_action(&schema, &self.subscription)?;
                    self.table_actions.insert(schema.table_id, action);
                }
                event_type::WRITE_ROWS_EVENT_V2
                | event_type::UPDATE_ROWS_EVENT_V2
                | event_type::DELETE_ROWS_EVENT_V2 => {
                    let rows_ev = parse_rows_event(ev.header.event_type, &ev.payload)?;
                    let action = self.table_actions.get(&rows_ev.table_id).ok_or_else(|| {
                        BinflowError::InvalidEvent(format!(
                            "RowsEvent references unknown table_id {}",
                            rows_ev.table_id
                        ))
                    })?;
                    let TableAction::Decode(plan) = action.clone() else {
                        continue;
                    };
                    let batch_id = self.get_or_insert_batch(&plan);
                    let builder = &mut self.batch_builders[batch_id as usize];
                    let offset = builder.num_rows() as u64;
                    let appended = decode_rows_into_builder(&rows_ev, &plan, builder)?;
                    if appended > 0 {
                        self.total_rows += appended;
                        append_coalesced_span(
                            &mut self.span_entries,
                            first_span as usize,
                            tx_index,
                            batch_id,
                            offset,
                            appended as u64,
                        );
                    }
                }
                _ => {}
            }
        }

        let span_count = (self.span_entries.len() as u64) - first_span;
        self.tx_entries.push(TxEntry {
            tx_key,
            first_span,
            span_count,
        });
        self.last_committed = Some((self.current_filename.clone(), xid_end_pos));
        Ok(())
    }

    fn get_or_insert_batch(&mut self, plan: &Arc<DecodePlan>) -> u32 {
        let key = BatchKey {
            database: plan.database.clone(),
            table: plan.table.clone(),
            schema_id: plan.schema_id.clone(),
        };
        if let Some(&id) = self.batch_index.get(&key) {
            return id;
        }
        let id = u32::try_from(self.batch_builders.len()).expect("batch_id overflow");
        self.batch_builders
            .push(TableBatchBuilder::new(plan.clone(), 16));
        self.batch_index.insert(key, id);
        id
    }

    /// Seals all buffered committed transactions into a `CoreChangeSet` and resets buffers.
    pub fn seal(&mut self) -> Result<Option<CoreChangeSet>, BinflowError> {
        let Some((filename, end_pos)) = self.last_committed.take() else {
            return Ok(None);
        };

        let tx_entries = std::mem::take(&mut self.tx_entries);
        let span_entries = std::mem::take(&mut self.span_entries);
        let builders = std::mem::take(&mut self.batch_builders);
        self.batch_index.clear();
        self.total_rows = 0;

        let mut batches = Vec::with_capacity(builders.len());
        for b in builders {
            if b.num_rows() == 0 {
                continue;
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
            source_uuid: self.source_uuid.clone(),
            log_epoch: self.log_epoch.clone(),
            subscription_hash: self.subscription_hash,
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
) {
    if spans.len() > tx_first_span {
        if let Some(last) = spans.last_mut() {
            if last.tx_index == tx_index
                && last.batch_id == batch_id
                && last.offset + last.length == offset
            {
                last.length += length;
                return;
            }
        }
    }
    spans.push(SpanEntry {
        tx_index,
        batch_id,
        offset,
        length,
    });
}
