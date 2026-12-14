//! Full binlog transaction/DDL/ROTATE state machine with pre-allocation memory budget.

use std::collections::{BTreeMap, HashMap, VecDeque};

use crate::{
    budget::{check_builder_budget, estimate_staged_tx_arrow_bytes, BatchPolicy},
    changeset::{
        build_ddl_changeset, parse_query_event, parse_rotate_event, CoreChangeSet, CoreDdl,
        CoreTableBatch,
    },
    decode::{
        compile_table_action, decode_rows_into_builder, parse_rows_event, parse_table_map,
        DecodePlan, TableAction, TableBatchBuilder,
    },
    error::BinflowError,
    event::{event_type, VerifiedEvent},
    position::{BoundaryKind, PhysicalPosition, Subscription, TokenV1},
};

use std::sync::Arc;

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct BatchKey {
    database: String,
    table: String,
    schema_id: Vec<u8>,
}

/// Full binlog stream state machine handling transactions, standalone DDLs, `table_id` reuse,
/// `ROLLBACK`, empty-progress commits, `ROTATE`, and pre-allocation `BatchPolicy` budgets.
pub struct TransactionTracker {
    source_uuid: Vec<u8>,
    log_epoch: String,
    subscription: Subscription,
    subscription_hash: [u8; 32],
    policy: BatchPolicy,
    current_filename: String,
    table_actions: BTreeMap<u64, TableAction>,
    active_tx: Option<Vec<VerifiedEvent>>,
    batch_builders: Vec<TableBatchBuilder>,
    batch_index: HashMap<BatchKey, u32>,
    tx_keys: Vec<Vec<u8>>,
    tx_first_spans: Vec<u64>,
    tx_span_counts: Vec<u64>,
    span_tx_indices: Vec<u64>,
    span_batch_ids: Vec<u32>,
    span_offsets: Vec<u64>,
    span_lengths: Vec<u64>,
    total_rows: usize,
    tracked_bytes: usize,
    last_committed: Option<(String, u64)>,
    ready_queue: VecDeque<CoreChangeSet>,
}

impl TransactionTracker {
    pub fn new(
        source_uuid: Vec<u8>,
        log_epoch: String,
        subscription: Subscription,
        policy: BatchPolicy,
        initial_filename: String,
    ) -> Result<Self, BinflowError> {
        policy.validate()?;
        let subscription_hash = subscription.hash_v1();
        Ok(Self {
            source_uuid,
            log_epoch,
            subscription,
            subscription_hash,
            policy,
            current_filename: initial_filename,
            table_actions: BTreeMap::new(),
            active_tx: None,
            batch_builders: Vec::new(),
            batch_index: HashMap::new(),
            tx_keys: Vec::new(),
            tx_first_spans: Vec::new(),
            tx_span_counts: Vec::new(),
            span_tx_indices: Vec::new(),
            span_batch_ids: Vec::new(),
            span_offsets: Vec::new(),
            span_lengths: Vec::new(),
            total_rows: 0,
            tracked_bytes: 0,
            last_committed: None,
            ready_queue: VecDeque::new(),
        })
    }

    pub fn current_filename(&self) -> &str {
        &self.current_filename
    }

    pub fn in_transaction(&self) -> bool {
        self.active_tx.is_some()
    }

    pub fn has_pending_committed(&self) -> bool {
        self.last_committed.is_some()
    }

    pub fn committed_tx_count(&self) -> usize {
        self.tx_keys.len()
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn tracked_bytes(&self) -> usize {
        self.tracked_bytes
    }

    pub fn pop_ready(&mut self) -> Option<CoreChangeSet> {
        self.ready_queue.pop_front()
    }

    pub fn has_ready(&self) -> bool {
        !self.ready_queue.is_empty()
    }

    pub fn discard_uncommitted(&mut self) {
        self.active_tx = None;
    }

    fn reset_unsealed_on_error(&mut self) {
        self.active_tx = None;
        self.batch_builders.clear();
        self.batch_index.clear();
        self.tx_keys.clear();
        self.tx_first_spans.clear();
        self.tx_span_counts.clear();
        self.span_tx_indices.clear();
        self.span_batch_ids.clear();
        self.span_offsets.clear();
        self.span_lengths.clear();
        self.total_rows = 0;
        self.tracked_bytes = 0;
        self.last_committed = None;
    }

    /// Processes a single CRC-verified event, queueing any completed data or DDL `ChangeSet`s
    /// into `ready_queue`.
    pub fn push_event(&mut self, ev: VerifiedEvent) -> Result<(), BinflowError> {
        match ev.header.event_type {
            event_type::FORMAT_DESCRIPTION_EVENT
            | event_type::PREVIOUS_GTIDS_LOG_EVENT
            | event_type::GTID_LOG_EVENT
            | event_type::ANONYMOUS_GTID_LOG_EVENT
            | event_type::GTID_TAGGED_LOG_EVENT
            | event_type::HEARTBEAT_LOG_EVENT
            | event_type::HEARTBEAT_LOG_EVENT_V2
            | event_type::ROWS_QUERY_LOG_EVENT
            | event_type::IGNORABLE_LOG_EVENT => Ok(()),
            event_type::STOP_EVENT => {
                if self.active_tx.is_some() {
                    return Err(BinflowError::InvalidEvent(
                        "STOP_EVENT encountered inside active transaction".into(),
                    ));
                }
                Ok(())
            }
            event_type::ROTATE_EVENT => {
                let is_fake = ev.header.timestamp == 0 || ev.header.log_pos == 0;
                let (_pos, next_file) = parse_rotate_event(&ev.payload)?;
                if !is_fake {
                    if self.active_tx.is_some() {
                        return Err(BinflowError::InvalidEvent(
                            "ROTATE_EVENT encountered inside active transaction".into(),
                        ));
                    }
                    if !next_file.is_empty() && next_file != self.current_filename {
                        self.current_filename = next_file;
                        self.table_actions.clear();
                    }
                }
                Ok(())
            }
            event_type::QUERY_EVENT => self.handle_query_event(ev),
            event_type::TABLE_MAP_EVENT
            | event_type::WRITE_ROWS_EVENT_V2
            | event_type::UPDATE_ROWS_EVENT_V2
            | event_type::DELETE_ROWS_EVENT_V2 => {
                let buf = self.active_tx.as_mut().ok_or_else(|| {
                    BinflowError::InvalidEvent(format!(
                        "event type {} encountered outside active BEGIN..XID transaction",
                        ev.header.event_type
                    ))
                })?;
                buf.push(ev);
                Ok(())
            }
            event_type::PARTIAL_UPDATE_ROWS_EVENT => Err(BinflowError::UnsupportedEvent(
                "PARTIAL_UPDATE_ROWS_EVENT (type 39) is unsupported in v0.1".into(),
            )),
            event_type::XA_PREPARE_LOG_EVENT => Err(BinflowError::UnsupportedEvent(
                "XA_PREPARE_LOG_EVENT is unsupported in v0.1".into(),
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

    fn handle_query_event(&mut self, ev: VerifiedEvent) -> Result<(), BinflowError> {
        let q = parse_query_event(&ev.payload)?;
        let sql_str = std::str::from_utf8(&q.sql).map_err(|err| {
            BinflowError::InvalidEvent(format!("invalid UTF-8 in QUERY_EVENT SQL: {err}"))
        })?;
        let trimmed = sql_str.trim();

        if trimmed.eq_ignore_ascii_case("BEGIN") {
            if self.active_tx.is_some() {
                return Err(BinflowError::InvalidEvent(
                    "nested BEGIN encountered without XID".into(),
                ));
            }
            self.active_tx = Some(Vec::new());
            return Ok(());
        }

        if trimmed.eq_ignore_ascii_case("ROLLBACK") {
            self.active_tx = None;
            return Ok(());
        }

        if self.active_tx.is_some() {
            return Err(BinflowError::UnsupportedEvent(
                "unexpected QUERY_EVENT inside active transaction (non-transactional or XA statement unsupported)".into(),
            ));
        }

        if !is_allowed_standalone_ddl(trimmed) {
            // Never include SQL body in error message (may reference unsubscribed tables).
            return Err(BinflowError::UnsupportedEvent(format!(
                "unsupported non-DDL QUERY_EVENT at {}:{}",
                self.current_filename,
                ev.end_position()
            )));
        }

        // Flush any preceding committed data ChangeSet before delivering DDL alone.
        if let Some(data_cs) = self.flush()? {
            self.ready_queue.push_back(data_cs);
        }

        // Clear TableMap cache across DDL boundary.
        self.table_actions.clear();

        let ddl = CoreDdl {
            database: q.database,
            sql: q.sql,
            charset_id: q.charset_id,
            filename: self.current_filename.clone(),
            end_position: ev.end_position(),
        };
        let ddl_cs = build_ddl_changeset(
            ddl,
            &self.source_uuid,
            &self.log_epoch,
            &self.subscription_hash,
        )?;
        self.ready_queue.push_back(ddl_cs);
        Ok(())
    }

    fn commit_staged_tx(
        &mut self,
        staged: Vec<VerifiedEvent>,
        xid_end_pos: u64,
    ) -> Result<(), BinflowError> {
        // Pre-compile TableMaps staged in this transaction so budget estimation knows ignored vs subscribed tables.
        let mut preview_actions: BTreeMap<u64, TableAction> = BTreeMap::new();
        for ev in &staged {
            if ev.header.event_type == event_type::TABLE_MAP_EVENT {
                let schema = parse_table_map(&ev.payload)?;
                let action = compile_table_action(&schema, &self.subscription)?;
                preview_actions.insert(schema.table_id, action);
            }
        }

        let incoming_est = estimate_staged_tx_arrow_bytes(&staged, |tid| {
            preview_actions
                .get(&tid)
                .cloned()
                .or_else(|| self.table_actions.get(&tid).cloned())
        })?;

        if let Err(err) = check_builder_budget(
            &self.policy,
            self.tx_keys.len(),
            self.tracked_bytes,
            incoming_est,
        ) {
            self.reset_unsealed_on_error();
            return Err(err);
        }

        let tx_index = self.tx_keys.len() as u64;
        let first_span = self.span_tx_indices.len() as u64;
        let tx_key = PhysicalPosition::new(
            self.source_uuid.clone(),
            self.log_epoch.clone(),
            self.current_filename.clone(),
            xid_end_pos,
        )?
        .tx_key();
        let tx_key_len = tx_key.len();

        let mut added_bytes = tx_key_len + 16; // tx_key + 2 * u64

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
                    let raw_len = rows_ev.rows_data.len();
                    let batch_id = self.get_or_insert_batch(&plan);
                    let builder = &mut self.batch_builders[batch_id as usize];
                    let before_builder_bytes = builder.approx_bytes();
                    let offset = builder.num_rows() as u64;
                    let appended = decode_rows_into_builder(&rows_ev, &plan, builder)?;
                    let after_builder_bytes = builder.approx_bytes();
                    added_bytes = added_bytes.saturating_add(
                        after_builder_bytes
                            .saturating_sub(before_builder_bytes)
                            .max(raw_len),
                    );
                    if appended > 0 {
                        self.total_rows += appended;
                        if self.append_coalesced_span(
                            first_span as usize,
                            tx_index,
                            batch_id,
                            offset,
                            appended as u64,
                        ) {
                            added_bytes = added_bytes.saturating_add(28);
                        }
                    }
                }
                _ => {}
            }
        }

        let span_count = (self.span_tx_indices.len() as u64) - first_span;
        self.tx_keys.push(tx_key);
        self.tx_first_spans.push(first_span);
        self.tx_span_counts.push(span_count);
        self.tracked_bytes = self.tracked_bytes.saturating_add(added_bytes);
        self.last_committed = Some((self.current_filename.clone(), xid_end_pos));

        if self
            .policy
            .should_flush_soft(self.tx_keys.len(), self.total_rows, self.tracked_bytes)
        {
            if let Some(cs) = self.flush()? {
                self.ready_queue.push_back(cs);
            }
        }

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
        // Start with 0 pre-allocated rows when max_builder_bytes is tight so small-budget tests measure accurately.
        let init_cap = if self.policy.max_builder_bytes < 4096 {
            0
        } else {
            16
        };
        self.batch_builders
            .push(TableBatchBuilder::new(plan.clone(), init_cap));
        self.batch_index.insert(key, id);
        id
    }

    fn append_coalesced_span(
        &mut self,
        tx_first_span: usize,
        tx_index: u64,
        batch_id: u32,
        offset: u64,
        length: u64,
    ) -> bool {
        if self.span_tx_indices.len() > tx_first_span {
            let last = self.span_tx_indices.len() - 1;
            if self.span_tx_indices[last] == tx_index
                && self.span_batch_ids[last] == batch_id
                && self.span_offsets[last] + self.span_lengths[last] == offset
            {
                self.span_lengths[last] += length;
                return false;
            }
        }
        self.span_tx_indices.push(tx_index);
        self.span_batch_ids.push(batch_id);
        self.span_offsets.push(offset);
        self.span_lengths.push(length);
        true
    }

    /// Seals any currently buffered committed transactions (e.g. on linger timer or EOF)
    /// into a `CoreChangeSet` and returns it without disturbing `ready_queue`.
    pub fn flush(&mut self) -> Result<Option<CoreChangeSet>, BinflowError> {
        let Some((filename, end_pos)) = self.last_committed.take() else {
            return Ok(None);
        };

        let tx_keys = std::mem::take(&mut self.tx_keys);
        let tx_first_spans = std::mem::take(&mut self.tx_first_spans);
        let tx_span_counts = std::mem::take(&mut self.tx_span_counts);
        let span_tx_indices = std::mem::take(&mut self.span_tx_indices);
        let span_batch_ids = std::mem::take(&mut self.span_batch_ids);
        let span_offsets = std::mem::take(&mut self.span_offsets);
        let span_lengths = std::mem::take(&mut self.span_lengths);
        let builders = std::mem::take(&mut self.batch_builders);
        self.batch_index.clear();
        self.total_rows = 0;
        self.tracked_bytes = 0;

        let mut remap: Vec<Option<u32>> = vec![None; builders.len()];
        let mut batches = Vec::with_capacity(builders.len());
        for (old_id, b) in builders.into_iter().enumerate() {
            if b.num_rows() == 0 {
                continue;
            }
            let new_id = u32::try_from(batches.len()).expect("batch_id overflow");
            remap[old_id] = Some(new_id);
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

        let mut remapped_span_batch_ids = Vec::with_capacity(span_batch_ids.len());
        for old_id in span_batch_ids {
            let new_id = remap
                .get(old_id as usize)
                .and_then(|opt| *opt)
                .ok_or_else(|| {
                    BinflowError::InvalidEvent(format!(
                        "internal span references omitted or out-of-range batch_id {old_id}"
                    ))
                })?;
            remapped_span_batch_ids.push(new_id);
        }

        let transactions = build_tx_batch_from_vecs(tx_keys, tx_first_spans, tx_span_counts)?;
        let spans = build_spans_batch_from_vecs(
            span_tx_indices,
            remapped_span_batch_ids,
            span_offsets,
            span_lengths,
        )?;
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

    /// Checks EOF (must not be inside an active uncommitted tx) and flushes any remaining
    /// committed transactions to `ready_queue`.
    pub fn finish_eof(&mut self) -> Result<(), BinflowError> {
        if self.active_tx.is_some() {
            self.active_tx = None;
            return Err(BinflowError::InvalidEvent(
                "binlog stream ended inside uncommitted transaction (missing XID)".into(),
            ));
        }
        if let Some(cs) = self.flush()? {
            self.ready_queue.push_back(cs);
        }
        Ok(())
    }
}

fn build_tx_batch_from_vecs(
    tx_keys: Vec<Vec<u8>>,
    first_spans: Vec<u64>,
    span_counts: Vec<u64>,
) -> Result<arrow_array::RecordBatch, BinflowError> {
    use arrow_array::{
        builder::{BinaryBuilder, UInt64Builder},
        ArrayRef, RecordBatch,
    };

    let mut key_b = BinaryBuilder::with_capacity(tx_keys.len(), tx_keys.len() * 48);
    let mut fs_b = UInt64Builder::with_capacity(tx_keys.len());
    let mut sc_b = UInt64Builder::with_capacity(tx_keys.len());
    for ((k, fs), sc) in tx_keys.into_iter().zip(first_spans).zip(span_counts) {
        key_b.append_value(k);
        fs_b.append_value(fs);
        sc_b.append_value(sc);
    }
    RecordBatch::try_new(
        crate::changeset::transactions_schema(),
        vec![
            Arc::new(key_b.finish()) as ArrayRef,
            Arc::new(fs_b.finish()) as ArrayRef,
            Arc::new(sc_b.finish()) as ArrayRef,
        ],
    )
    .map_err(|err| BinflowError::InvalidEvent(format!("failed to build transactions batch: {err}")))
}

fn build_spans_batch_from_vecs(
    tx_indices: Vec<u64>,
    batch_ids: Vec<u32>,
    offsets: Vec<u64>,
    lengths: Vec<u64>,
) -> Result<arrow_array::RecordBatch, BinflowError> {
    use arrow_array::{
        builder::{UInt32Builder, UInt64Builder},
        ArrayRef, RecordBatch,
    };

    let n = tx_indices.len();
    let mut ti_b = UInt64Builder::with_capacity(n);
    let mut bi_b = UInt32Builder::with_capacity(n);
    let mut off_b = UInt64Builder::with_capacity(n);
    let mut len_b = UInt64Builder::with_capacity(n);
    for (((ti, bi), off), len) in tx_indices
        .into_iter()
        .zip(batch_ids)
        .zip(offsets)
        .zip(lengths)
    {
        ti_b.append_value(ti);
        bi_b.append_value(bi);
        off_b.append_value(off);
        len_b.append_value(len);
    }
    RecordBatch::try_new(
        crate::changeset::spans_schema(),
        vec![
            Arc::new(ti_b.finish()) as ArrayRef,
            Arc::new(bi_b.finish()) as ArrayRef,
            Arc::new(off_b.finish()) as ArrayRef,
            Arc::new(len_b.finish()) as ArrayRef,
        ],
    )
    .map_err(|err| BinflowError::InvalidEvent(format!("failed to build spans batch: {err}")))
}

/// Checks if a standalone `QUERY_EVENT` SQL statement belongs to the v0.1 DDL allowlist.
pub fn is_allowed_standalone_ddl(sql: &str) -> bool {
    let stripped = strip_leading_sql_comments(sql);
    let Some(first_word) = stripped.split_whitespace().next() else {
        return false;
    };
    matches!(
        first_word.to_ascii_uppercase().as_str(),
        "CREATE" | "ALTER" | "DROP" | "RENAME" | "TRUNCATE"
    )
}

fn strip_leading_sql_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("/*") {
            if let Some(end) = rest.find("*/") {
                s = &rest[end + 2..];
                continue;
            }
        }
        if let Some(rest) = s.strip_prefix("--") {
            if let Some(nl) = rest.find('\n') {
                s = &rest[nl + 1..];
                continue;
            }
            return "";
        }
        return s;
    }
}
