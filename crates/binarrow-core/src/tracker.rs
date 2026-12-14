//! Full binlog transaction/DDL/ROTATE state machine with pre-allocation memory budget.

use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    sync::Arc,
};

use crate::{
    budget::{
        accumulate_rows_event_arrow_bytes, check_builder_budget, BatchPolicy,
        TX_FIXED_OVERHEAD_BYTES,
    },
    changeset::{
        build_ddl_changeset, parse_query_event, parse_rotate_event, BatchAccumulator,
        CoreChangeSet, CoreDdl,
    },
    decode::{
        compile_table_action, measure_rows_event_prealloc, parse_rows_event, parse_table_map,
        verify_full_row_images, DecodePlan, TableAction,
    },
    error::BinarrowError,
    event::{event_type, VerifiedEvent},
    position::{
        validate_binlog_filename, validate_non_empty_epoch, PhysicalPosition, Subscription,
        BINLOG_START_POSITION,
    },
};

struct StagedRowsEvent {
    event_type: u8,
    payload: Vec<u8>,
    plan: Arc<DecodePlan>,
}

struct StagedTx {
    actions: BTreeMap<u64, TableAction>,
    ops: Vec<StagedRowsEvent>,
    estimated_arrow_bytes: usize,
    raw_payload_bytes: usize,
    seen_new_batches: HashSet<(String, String, Vec<u8>)>,
}

impl StagedTx {
    fn new() -> Self {
        Self {
            actions: BTreeMap::new(),
            ops: Vec::new(),
            estimated_arrow_bytes: TX_FIXED_OVERHEAD_BYTES,
            raw_payload_bytes: 0,
            seen_new_batches: HashSet::new(),
        }
    }
}

/// Full binlog stream state machine handling transactions, standalone DDLs, `table_id` reuse,
/// `ROLLBACK`, empty-progress commits, `ROTATE`, and pre-allocation `BatchPolicy` budgets.
pub struct TransactionTracker {
    source_uuid: Vec<u8>,
    log_epoch: String,
    subscription: Subscription,
    subscription_hash: [u8; 32],
    policy: BatchPolicy,
    allow_ddl: bool,
    current_filename: String,
    table_actions: BTreeMap<u64, TableAction>,
    active_tx: Option<StagedTx>,
    acc: BatchAccumulator,
    ready_queue: VecDeque<CoreChangeSet>,
}

impl TransactionTracker {
    pub fn new(
        source_uuid: Vec<u8>,
        log_epoch: String,
        subscription: Subscription,
        policy: BatchPolicy,
        initial_filename: String,
    ) -> Result<Self, BinarrowError> {
        policy.validate()?;
        validate_non_empty_epoch(&log_epoch)?;
        validate_binlog_filename(&initial_filename)?;
        u16::try_from(source_uuid.len()).map_err(|_| {
            BinarrowError::CheckpointError(format!(
                "source_uuid length {} exceeds maximum {}",
                source_uuid.len(),
                u16::MAX
            ))
        })?;

        let subscription_hash = subscription.hash_v1();
        Ok(Self {
            source_uuid,
            log_epoch,
            subscription,
            subscription_hash,
            policy,
            allow_ddl: true,
            current_filename: initial_filename,
            table_actions: BTreeMap::new(),
            active_tx: None,
            acc: BatchAccumulator::new(),
            ready_queue: VecDeque::new(),
        })
    }

    pub(crate) fn set_allow_ddl(&mut self, allow: bool) {
        self.allow_ddl = allow;
    }

    pub fn current_filename(&self) -> &str {
        &self.current_filename
    }

    pub fn in_transaction(&self) -> bool {
        self.active_tx.is_some()
    }

    pub fn committed_tx_count(&self) -> usize {
        self.acc.committed_tx_count()
    }

    pub fn has_pending_committed(&self) -> bool {
        self.acc.committed_tx_count() > 0
    }

    pub(crate) fn total_rows(&self) -> usize {
        self.acc.total_rows()
    }

    pub fn pop_ready(&mut self) -> Option<CoreChangeSet> {
        self.ready_queue.pop_front()
    }

    fn reset_unsealed_on_error(&mut self) {
        self.active_tx = None;
        self.acc.clear();
    }

    /// Processes a single CRC-verified event, queueing any completed data or DDL `ChangeSet`s
    /// into `ready_queue`. On any error, clears uncommitted and unsealed state atomically.
    pub fn push_event(&mut self, ev: VerifiedEvent) -> Result<(), BinarrowError> {
        let res = self.push_event_inner(ev);
        if res.is_err() {
            self.reset_unsealed_on_error();
        }
        res
    }

    fn push_event_inner(&mut self, ev: VerifiedEvent) -> Result<(), BinarrowError> {
        match ev.header.event_type {
            event_type::FORMAT_DESCRIPTION_EVENT
            | event_type::PREVIOUS_GTIDS_LOG_EVENT
            | event_type::GTID_LOG_EVENT
            | event_type::ANONYMOUS_GTID_LOG_EVENT
            | event_type::GTID_TAGGED_LOG_EVENT => {
                if self.active_tx.is_some() {
                    return Err(BinarrowError::InvalidEvent(format!(
                        "log/GTID boundary event type {} encountered inside active transaction",
                        ev.header.event_type
                    )));
                }
                Ok(())
            }
            event_type::HEARTBEAT_LOG_EVENT
            | event_type::HEARTBEAT_LOG_EVENT_V2
            | event_type::ROWS_QUERY_LOG_EVENT
            | event_type::IGNORABLE_LOG_EVENT => Ok(()),
            event_type::STOP_EVENT => {
                if self.active_tx.is_some() {
                    return Err(BinarrowError::InvalidEvent(
                        "STOP_EVENT encountered inside active transaction".into(),
                    ));
                }
                Ok(())
            }
            event_type::ROTATE_EVENT => self.handle_rotate_event(&ev),
            event_type::QUERY_EVENT => self.handle_query_event(&ev),
            event_type::TABLE_MAP_EVENT => {
                let staged = self.active_tx.as_mut().ok_or_else(|| {
                    BinarrowError::InvalidEvent(format!(
                        "event type {} encountered outside active BEGIN..XID transaction",
                        ev.header.event_type
                    ))
                })?;
                let schema = parse_table_map(&ev.payload)?;
                let action = compile_table_action(&schema, &self.subscription)?;
                staged.actions.insert(schema.table_id, action);
                Ok(())
            }
            event_type::WRITE_ROWS_EVENT_V2
            | event_type::UPDATE_ROWS_EVENT_V2
            | event_type::DELETE_ROWS_EVENT_V2 => self.stage_rows_event(ev),
            event_type::PARTIAL_UPDATE_ROWS_EVENT => Err(BinarrowError::UnsupportedEvent(
                "PARTIAL_UPDATE_ROWS_EVENT (type 39) is unsupported in v0.1".into(),
            )),
            event_type::XA_PREPARE_LOG_EVENT => Err(BinarrowError::UnsupportedEvent(
                "XA_PREPARE_LOG_EVENT is unsupported in v0.1".into(),
            )),
            event_type::XID_EVENT => {
                let end_pos = ev.end_position();
                let staged = self.active_tx.take().ok_or_else(|| {
                    BinarrowError::InvalidEvent(
                        "XID_EVENT encountered without preceding BEGIN".into(),
                    )
                })?;
                self.commit_staged_tx(staged, end_pos)
            }
            other => Err(BinarrowError::UnsupportedEvent(format!(
                "unsupported binlog event type {other}"
            ))),
        }
    }

    fn handle_rotate_event(&mut self, ev: &VerifiedEvent) -> Result<(), BinarrowError> {
        if self.active_tx.is_some() {
            return Err(BinarrowError::InvalidEvent(
                "ROTATE_EVENT encountered inside active transaction".into(),
            ));
        }
        let ts_zero = ev.header.timestamp == 0;
        let pos_zero = ev.header.log_pos == 0;
        if ts_zero != pos_zero {
            return Err(BinarrowError::InvalidEvent(
                "malformed ROTATE_EVENT mixing zero and non-zero fake-rotate header fields".into(),
            ));
        }
        let (next_pos, next_file) = parse_rotate_event(&ev.payload)?;
        validate_binlog_filename(&next_file)?;
        if next_pos < BINLOG_START_POSITION {
            return Err(BinarrowError::InvalidEvent(format!(
                "ROTATE_EVENT next_position {next_pos} must be >= {BINLOG_START_POSITION}"
            )));
        }
        if next_file != self.current_filename {
            if next_pos != BINLOG_START_POSITION {
                return Err(BinarrowError::InvalidEvent(format!(
                    "ROTATE_EVENT switching to {next_file} must start at position {BINLOG_START_POSITION}, got {next_pos}"
                )));
            }
            self.current_filename = next_file;
            self.table_actions.clear();
        }
        Ok(())
    }

    fn stage_rows_event(&mut self, ev: VerifiedEvent) -> Result<(), BinarrowError> {
        let Some(staged) = self.active_tx.as_mut() else {
            return Err(BinarrowError::InvalidEvent(format!(
                "event type {} encountered outside active BEGIN..XID transaction",
                ev.header.event_type
            )));
        };

        let rows_ev = parse_rows_event(ev.header.event_type, &ev.payload)?;

        let action = staged
            .actions
            .get(&rows_ev.table_id)
            .or_else(|| self.table_actions.get(&rows_ev.table_id))
            .ok_or_else(|| {
                BinarrowError::InvalidEvent(format!(
                    "RowsEvent references unknown table_id {}",
                    rows_ev.table_id
                ))
            })?;

        let TableAction::Decode(plan) = action else {
            verify_full_row_images(&rows_ev)?;
            return Ok(());
        };
        let plan = Arc::clone(plan);

        let (row_count, var_payload_bytes) = measure_rows_event_prealloc(&rows_ev, &plan)?;
        accumulate_rows_event_arrow_bytes(
            &mut staged.estimated_arrow_bytes,
            &mut staged.seen_new_batches,
            &plan,
            row_count,
            var_payload_bytes,
            |db, tbl, schema_id| self.acc.contains_batch(db, tbl, schema_id),
        );
        staged.raw_payload_bytes = staged.raw_payload_bytes.saturating_add(ev.payload.len());

        let bounded_bytes = staged.estimated_arrow_bytes.max(staged.raw_payload_bytes);
        check_builder_budget(
            &self.policy,
            self.acc.committed_tx_count(),
            self.acc.tracked_bytes(),
            bounded_bytes,
        )?;

        staged.ops.push(StagedRowsEvent {
            event_type: ev.header.event_type,
            payload: ev.payload,
            plan,
        });
        Ok(())
    }

    fn handle_query_event(&mut self, ev: &VerifiedEvent) -> Result<(), BinarrowError> {
        let q = parse_query_event(&ev.payload)?;
        let trimmed_bytes = trim_ascii_whitespace(&q.sql);

        if trimmed_bytes.eq_ignore_ascii_case(b"BEGIN") {
            if self.active_tx.is_some() {
                return Err(BinarrowError::InvalidEvent(
                    "nested BEGIN encountered without XID".into(),
                ));
            }
            self.active_tx = Some(StagedTx::new());
            return Ok(());
        }

        if trimmed_bytes.eq_ignore_ascii_case(b"ROLLBACK") {
            self.active_tx = None;
            return Ok(());
        }

        if self.active_tx.is_some() {
            return Err(BinarrowError::UnsupportedEvent(
                "unexpected QUERY_EVENT inside active transaction (non-transactional or XA statement unsupported)".into(),
            ));
        }

        if !self.allow_ddl || !is_allowed_standalone_ddl(&q.sql) {
            // Never include SQL body in error message (may reference unsubscribed tables or DCL).
            return Err(BinarrowError::UnsupportedEvent(format!(
                "unsupported non-DDL QUERY_EVENT at {}:{}",
                self.current_filename,
                ev.end_position()
            )));
        }

        let end_position = ev.end_position();
        if end_position < BINLOG_START_POSITION {
            return Err(BinarrowError::InvalidEvent(format!(
                "DDL QUERY_EVENT has invalid end_position {end_position} (< {BINLOG_START_POSITION})"
            )));
        }

        let ddl = CoreDdl {
            database: q.database,
            sql: q.sql,
            charset_id: q.charset_id,
            filename: self.current_filename.clone(),
            end_position,
        };
        let ddl_cs = build_ddl_changeset(
            ddl,
            &self.source_uuid,
            &self.log_epoch,
            &self.subscription_hash,
        )?;

        // Flush any preceding committed data ChangeSet before delivering DDL alone.
        if let Some(data_cs) = self.flush()? {
            self.ready_queue.push_back(data_cs);
        }

        // Clear TableMap cache across DDL boundary only after DDL validation succeeds.
        self.table_actions.clear();
        self.ready_queue.push_back(ddl_cs);
        Ok(())
    }

    fn commit_staged_tx(
        &mut self,
        staged: StagedTx,
        xid_end_pos: u64,
    ) -> Result<(), BinarrowError> {
        let tx_key = PhysicalPosition::new(
            self.source_uuid.clone(),
            self.log_epoch.clone(),
            self.current_filename.clone(),
            xid_end_pos,
        )?
        .tx_key();
        let added_meta_bytes = tx_key.len() + 16;

        let bounded_bytes = staged.estimated_arrow_bytes.max(staged.raw_payload_bytes);
        check_builder_budget(
            &self.policy,
            self.acc.committed_tx_count(),
            self.acc.tracked_bytes(),
            bounded_bytes,
        )?;

        let committed_tx_count = self.acc.committed_tx_count();
        let (tx_index, first_span) = self.acc.next_tx_coords()?;
        let mut added_bytes = added_meta_bytes;
        for op in staged.ops {
            let rows_ev = parse_rows_event(op.event_type, &op.payload)?;
            match self
                .acc
                .append_decoded_rows(&rows_ev, &op.plan, first_span, tx_index)
            {
                Ok((_appended, delta_bytes)) => {
                    added_bytes = added_bytes.saturating_add(delta_bytes);
                }
                Err(BinarrowError::BatchBudgetExceeded(msg)) if committed_tx_count == 0 => {
                    return Err(BinarrowError::TransactionTooLarge(msg));
                }
                Err(err) => return Err(err),
            }
        }

        for (tid, action) in staged.actions {
            self.table_actions.insert(tid, action);
        }
        self.acc.record_committed_tx(
            tx_key,
            first_span,
            self.current_filename.clone(),
            xid_end_pos,
            added_bytes,
        );

        if self.policy.should_flush_soft(
            self.acc.committed_tx_count(),
            self.acc.total_rows(),
            self.acc.tracked_bytes(),
        ) {
            if let Some(cs) = self.flush()? {
                self.ready_queue.push_back(cs);
            }
        }

        Ok(())
    }

    /// Seals any currently buffered committed transactions into a `CoreChangeSet`
    /// without disturbing `ready_queue`.
    pub fn flush(&mut self) -> Result<Option<CoreChangeSet>, BinarrowError> {
        self.acc
            .seal(&self.source_uuid, &self.log_epoch, &self.subscription_hash)
    }

    /// Checks EOF (must not be inside an active uncommitted tx) and flushes any remaining
    /// committed transactions to `ready_queue`.
    pub fn finish_eof(&mut self) -> Result<(), BinarrowError> {
        self.finish_eof_without_flushing()?;
        if let Some(cs) = self.flush()? {
            self.ready_queue.push_back(cs);
        }
        Ok(())
    }

    pub(crate) fn finish_eof_without_flushing(&mut self) -> Result<(), BinarrowError> {
        if self.active_tx.is_some() {
            self.reset_unsealed_on_error();
            return Err(BinarrowError::InvalidEvent(
                "binlog stream ended inside uncommitted transaction (missing XID)".into(),
            ));
        }
        Ok(())
    }
}

fn trim_ascii_whitespace(mut s: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = s.split_first() {
        if first.is_ascii_whitespace() {
            s = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = s.split_last() {
        if last.is_ascii_whitespace() {
            s = rest;
        } else {
            break;
        }
    }
    s
}

/// Checks if a standalone `QUERY_EVENT` SQL byte slice belongs to the v0.1 DDL allowlist,
/// allowing arbitrary SQL comment bytes while blocking account-management DCL (`USER`/`ROLE`/etc.).
fn is_allowed_standalone_ddl(sql: &[u8]) -> bool {
    let mut rest = sql;
    let Some((kw1, after1)) = next_sql_keyword(rest) else {
        return false;
    };
    rest = after1;

    let is_ddl_verb = kw1.eq_ignore_ascii_case(b"CREATE")
        || kw1.eq_ignore_ascii_case(b"ALTER")
        || kw1.eq_ignore_ascii_case(b"DROP")
        || kw1.eq_ignore_ascii_case(b"RENAME")
        || kw1.eq_ignore_ascii_case(b"TRUNCATE");
    if !is_ddl_verb {
        return false;
    }

    if let Some((kw2, _)) = next_sql_keyword(rest) {
        if kw2.eq_ignore_ascii_case(b"USER")
            || kw2.eq_ignore_ascii_case(b"ROLE")
            || kw2.eq_ignore_ascii_case(b"INSTANCE")
            || kw2.eq_ignore_ascii_case(b"SERVER")
        {
            return false;
        }
    }
    true
}

fn next_sql_keyword(mut s: &[u8]) -> Option<(&[u8], &[u8])> {
    loop {
        while let Some((&b, rest)) = s.split_first() {
            if b.is_ascii_whitespace() {
                s = rest;
            } else {
                break;
            }
        }
        if let Some(after_open) = s.strip_prefix(b"/*") {
            let close = after_open.windows(2).position(|w| w == b"*/")?;
            s = &after_open[close + 2..];
            continue;
        }
        if let Some(after_dash) = s.strip_prefix(b"--") {
            let nl = after_dash.iter().position(|&b| b == b'\n')?;
            s = &after_dash[nl + 1..];
            continue;
        }
        if let Some(after_hash) = s.strip_prefix(b"#") {
            let nl = after_hash.iter().position(|&b| b == b'\n')?;
            s = &after_hash[nl + 1..];
            continue;
        }
        break;
    }

    let len = s
        .iter()
        .position(|&b| !(b.is_ascii_alphanumeric() || b == b'_'))
        .unwrap_or(s.len());
    if len == 0 {
        None
    } else {
        Some((&s[..len], &s[len..]))
    }
}
