use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use arrow_array::{
    cast::AsArray,
    types::{
        Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    },
    Array, RecordBatch,
};
use binflow_core::{
    event_type, BatchPolicy, BinflowError, BoundaryKind, ColumnSelection, CoreChangeSet,
    Subscription, TokenV1, TransactionTracker, VerifiedEvent, BINLOG_CRC32_LEN, BINLOG_HEADER_LEN,
    BINLOG_START_POSITION,
};
use binflow_mysql::{verify_frame_to_event, BinlogFileReader, DEFAULT_MAX_EVENT_BYTES};

const FIXTURE_UUID: &[u8] = b"5ea1f352-f78c-11f1-9303-d26318ae1bcb";

fn fixture_binlog(series: &str, name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(series)
        .join("binlogs")
        .join(name)
}

fn sub_03_subscribed() -> Subscription {
    Subscription::new(BTreeMap::from([
        ("shop.orders".to_owned(), ColumnSelection::All),
        ("shop.order_items".to_owned(), ColumnSelection::All),
        ("shop.temp_reuse".to_owned(), ColumnSelection::All),
    ]))
    .unwrap()
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum NormVal {
    Null,
    I64(i64),
    U64(u64),
    Bytes(Vec<u8>),
    Str(String),
}

type NormImg = Vec<(String, NormVal)>;
type NormRow = (
    String,
    String,
    Vec<u8>,
    u8,
    Option<NormImg>,
    Option<NormImg>,
);
type ExtractedRow = (u8, Option<NormImg>, Option<NormImg>);

#[derive(Debug, Clone, PartialEq, Eq)]
enum LogicalItem {
    Tx {
        tx_key: Vec<u8>,
        rows: Vec<NormRow>,
    },
    Ddl {
        filename: String,
        end_position: u64,
        database: Option<String>,
        sql: Vec<u8>,
    },
}

fn extract_struct_row(st: &arrow_array::StructArray, row_idx: usize) -> NormImg {
    let mut row = Vec::with_capacity(st.num_columns());
    for (col_idx, field) in st.fields().iter().enumerate() {
        let arr = st.column(col_idx);
        let val = if arr.is_null(row_idx) {
            NormVal::Null
        } else {
            use arrow_schema::DataType::*;
            match field.data_type() {
                Int8 => NormVal::I64(i64::from(arr.as_primitive::<Int8Type>().value(row_idx))),
                UInt8 => NormVal::U64(u64::from(arr.as_primitive::<UInt8Type>().value(row_idx))),
                Int16 => NormVal::I64(i64::from(arr.as_primitive::<Int16Type>().value(row_idx))),
                UInt16 => NormVal::U64(u64::from(arr.as_primitive::<UInt16Type>().value(row_idx))),
                Int32 => NormVal::I64(i64::from(arr.as_primitive::<Int32Type>().value(row_idx))),
                UInt32 => NormVal::U64(u64::from(arr.as_primitive::<UInt32Type>().value(row_idx))),
                Int64 => NormVal::I64(arr.as_primitive::<Int64Type>().value(row_idx)),
                UInt64 => NormVal::U64(arr.as_primitive::<UInt64Type>().value(row_idx)),
                Binary => NormVal::Bytes(arr.as_binary::<i32>().value(row_idx).to_vec()),
                Utf8 => NormVal::Str(arr.as_string::<i32>().value(row_idx).to_owned()),
                other => panic!("unexpected arrow type in tracker test: {other:?}"),
            }
        };
        row.push((field.name().clone(), val));
    }
    row
}

fn extract_row_at(batch: &RecordBatch, row_idx: usize) -> ExtractedRow {
    let op = batch.column(0).as_primitive::<UInt8Type>().value(row_idx);
    let before_col = batch.column(1).as_struct();
    let after_col = batch.column(2).as_struct();
    let before = if before_col.is_null(row_idx) {
        None
    } else {
        Some(extract_struct_row(before_col, row_idx))
    };
    let after = if after_col.is_null(row_idx) {
        None
    } else {
        Some(extract_struct_row(after_col, row_idx))
    };
    (op, before, after)
}

fn unpack_changeset(cs: &CoreChangeSet) -> Vec<LogicalItem> {
    if let Some(ddl) = &cs.ddl {
        assert!(cs.batches.is_empty());
        assert_eq!(cs.transactions.num_rows(), 0);
        assert_eq!(cs.spans.num_rows(), 0);
        return vec![LogicalItem::Ddl {
            filename: ddl.filename.clone(),
            end_position: ddl.end_position,
            database: ddl.database.clone(),
            sql: ddl.sql.clone(),
        }];
    }

    let tx_keys = cs.transactions.column(0).as_binary::<i32>();
    let first_spans = cs.transactions.column(1).as_primitive::<UInt64Type>();
    let span_counts = cs.transactions.column(2).as_primitive::<UInt64Type>();

    let span_tx_idx = cs.spans.column(0).as_primitive::<UInt64Type>();
    let span_batch_id = cs.spans.column(1).as_primitive::<UInt32Type>();
    let span_offset = cs.spans.column(2).as_primitive::<UInt64Type>();
    let span_length = cs.spans.column(3).as_primitive::<UInt64Type>();

    let mut out = Vec::with_capacity(cs.transactions.num_rows());
    for tx_i in 0..cs.transactions.num_rows() {
        let fs = first_spans.value(tx_i) as usize;
        let sc = span_counts.value(tx_i) as usize;
        let mut rows = Vec::new();
        for sp_i in fs..fs + sc {
            assert_eq!(span_tx_idx.value(sp_i), tx_i as u64);
            let bid = span_batch_id.value(sp_i) as usize;
            let off = span_offset.value(sp_i) as usize;
            let len = span_length.value(sp_i) as usize;
            let tb = &cs.batches[bid];
            for r in off..off + len {
                let (op, before, after) = extract_row_at(&tb.data, r);
                rows.push((
                    tb.database.clone(),
                    tb.table.clone(),
                    tb.schema_id.clone(),
                    op,
                    before,
                    after,
                ));
            }
        }
        out.push(LogicalItem::Tx {
            tx_key: tx_keys.value(tx_i).to_vec(),
            rows,
        });
    }
    out
}

fn flatten_changesets(css: &[CoreChangeSet]) -> Vec<LogicalItem> {
    css.iter().flat_map(unpack_changeset).collect()
}

fn run_files_tracker(
    files: &[(&str, PathBuf)],
    start_filename: &str,
    start_position: u64,
    sub: &Subscription,
    log_epoch: &str,
    policy: BatchPolicy,
) -> Result<Vec<CoreChangeSet>, BinflowError> {
    let start_idx = files
        .iter()
        .position(|(name, _)| *name == start_filename)
        .ok_or_else(|| {
            BinflowError::CheckpointError(format!("unknown start file {start_filename}"))
        })?;

    let mut tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        log_epoch.to_owned(),
        sub.clone(),
        policy,
        start_filename.to_owned(),
    )?;

    let mut emitted = Vec::new();
    for (idx, (_name, path)) in files.iter().enumerate().skip(start_idx) {
        let pos = if idx == start_idx {
            start_position
        } else {
            BINLOG_START_POSITION
        };
        let mut reader = BinlogFileReader::open(path, pos, policy.max_event_bytes)?;
        while let Some(ev) = reader.next_event()? {
            tracker.push_event(ev)?;
            while let Some(cs) = tracker.pop_ready() {
                emitted.push(cs);
            }
        }
    }
    tracker.finish_eof()?;
    while let Some(cs) = tracker.pop_ready() {
        emitted.push(cs);
    }
    Ok(emitted)
}

fn build_verified_event(
    event_type_code: u8,
    timestamp: u32,
    server_id: u32,
    log_pos: u32,
    flags: u16,
    body: &[u8],
) -> VerifiedEvent {
    let event_size = (BINLOG_HEADER_LEN + body.len() + BINLOG_CRC32_LEN) as u32;
    let mut raw = Vec::with_capacity(event_size as usize);
    raw.extend_from_slice(&timestamp.to_le_bytes());
    raw.push(event_type_code);
    raw.extend_from_slice(&server_id.to_le_bytes());
    raw.extend_from_slice(&event_size.to_le_bytes());
    raw.extend_from_slice(&log_pos.to_le_bytes());
    raw.extend_from_slice(&flags.to_le_bytes());
    raw.extend_from_slice(body);
    let crc = crc32fast::hash(&raw);
    raw.extend_from_slice(&crc.to_le_bytes());
    let start_pos = u64::from(log_pos).saturating_sub(u64::from(event_size));
    verify_frame_to_event(start_pos, &raw, true).expect("crafted CRC32 event must verify")
}

fn build_query_event(db: &str, sql: &str, log_pos: u32, flags: u16) -> VerifiedEvent {
    let mut body = Vec::new();
    body.extend_from_slice(&1u32.to_le_bytes()); // thread_id
    body.extend_from_slice(&0u32.to_le_bytes()); // exec_time
    body.push(db.len() as u8);
    body.extend_from_slice(&0u16.to_le_bytes()); // error_code
    body.extend_from_slice(&0u16.to_le_bytes()); // status_vars_len
    body.extend_from_slice(db.as_bytes());
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    build_verified_event(
        event_type::QUERY_EVENT,
        1_700_000_000,
        1,
        log_pos,
        flags,
        &body,
    )
}

fn build_rotate_event(next_pos: u64, next_file: &str, log_pos: u32) -> VerifiedEvent {
    let mut body = Vec::with_capacity(8 + next_file.len());
    body.extend_from_slice(&next_pos.to_le_bytes());
    body.extend_from_slice(next_file.as_bytes());
    build_verified_event(
        event_type::ROTATE_EVENT,
        1_700_000_000,
        1,
        log_pos,
        0,
        &body,
    )
}

fn build_xid_event(xid: u64, log_pos: u32) -> VerifiedEvent {
    build_verified_event(
        event_type::XID_EVENT,
        1_700_000_000,
        1,
        log_pos,
        0,
        &xid.to_le_bytes(),
    )
}

fn patch_table_id(payload: &[u8], new_table_id: u64) -> Vec<u8> {
    let mut out = payload.to_vec();
    let tid_bytes = new_table_id.to_le_bytes();
    out[0..6].copy_from_slice(&tid_bytes[0..6]);
    out
}

#[test]
fn b09_multitable_ddl_rotate_excluded_commit_and_schema_mismatch_real_fixtures() {
    let sub = sub_03_subscribed();
    for series in ["mysql80", "mysql84"] {
        let files = [
            (
                "mysql-bin.000004",
                fixture_binlog(series, "mysql-bin.000004"),
            ),
            (
                "mysql-bin.000005",
                fixture_binlog(series, "mysql-bin.000005"),
            ),
        ];

        // Force flush on every tx so we inspect each boundary individually first.
        let per_tx_policy = BatchPolicy {
            target_transactions: 1,
            ..BatchPolicy::default()
        };
        let css = run_files_tracker(&files, "mysql-bin.000004", 4, &sub, "m2-b09", per_tx_policy)
            .unwrap();

        // Sequence in 03_multitable_ddl_rotate:
        // 0: Tx1 (orders -> order_items -> orders, 3 spans!)
        // 1: Tx2 (excluded_audit -> 0 spans empty-progress commit!)
        // 2: DDL1 (ALTER TABLE shop.orders ADD COLUMN note ...)
        // 3: Tx3 (orders after ALTER -> 4 columns including note)
        // 4: Tx4 (temp_reuse pre-DROP -> old_code)
        // 5: DDL2 (DROP TABLE temp_reuse)
        // 6: DDL3 (CREATE TABLE shop.temp_reuse)
        // 7: Tx5 (temp_reuse post-CREATE -> val)
        // 8: Tx6 (mysql-bin.000005: orders insert + update)
        assert_eq!(
            css.len(),
            9,
            "{series} expected 9 ChangeSets with target_tx=1"
        );

        // 0: A->B->A intra-tx ordering creates 3 spans for Tx1.
        assert_eq!(css[0].transactions.num_rows(), 1);
        assert_eq!(
            css[0]
                .transactions
                .column(2)
                .as_primitive::<UInt64Type>()
                .value(0),
            3
        );
        let span_batch_ids = css[0].spans.column(1).as_primitive::<UInt32Type>();
        assert_eq!(
            css[0].batches[span_batch_ids.value(0) as usize].table,
            "orders"
        );
        assert_eq!(
            css[0].batches[span_batch_ids.value(1) as usize].table,
            "order_items"
        );
        assert_eq!(
            css[0].batches[span_batch_ids.value(2) as usize].table,
            "orders"
        );
        assert_eq!(css[0].ddl, None);

        // 1: Excluded-only commit produces 1 tx row with span_count == 0 and empty batches.
        assert!(css[1].batches.is_empty());
        assert_eq!(css[1].transactions.num_rows(), 1);
        assert_eq!(
            css[1]
                .transactions
                .column(2)
                .as_primitive::<UInt64Type>()
                .value(0),
            0
        );
        assert_eq!(css[1].spans.num_rows(), 0);
        assert_eq!(css[1].ddl, None);

        // 2, 5, 6: Standalone DDLs delivered alone with BoundaryKind::Ddl.
        for ddl_idx in [2, 5, 6] {
            let cs = &css[ddl_idx];
            assert!(cs.ddl.is_some());
            assert!(cs.batches.is_empty());
            assert_eq!(cs.transactions.num_rows(), 0);
            assert_eq!(cs.spans.num_rows(), 0);
            let tok = TokenV1::decode_and_verify(
                &cs.next_checkpoint,
                FIXTURE_UUID,
                "m2-b09",
                &sub.hash_v1(),
            )
            .unwrap();
            assert_eq!(tok.boundary_kind, BoundaryKind::Ddl);
            assert_eq!(tok.filename, "mysql-bin.000004");
        }
        assert!(String::from_utf8_lossy(&css[2].ddl.as_ref().unwrap().sql)
            .contains("ALTER TABLE shop.orders ADD COLUMN note"));
        assert!(String::from_utf8_lossy(&css[5].ddl.as_ref().unwrap().sql).contains("DROP TABLE"));
        assert!(String::from_utf8_lossy(&css[6].ddl.as_ref().unwrap().sql)
            .contains("CREATE TABLE shop.temp_reuse"));

        // Verify schema_id changes across ALTER TABLE (orders) and DROP/CREATE (temp_reuse).
        let orders_pre_schema = css[0]
            .batches
            .iter()
            .find(|b| b.table == "orders")
            .unwrap()
            .schema_id
            .clone();
        let orders_post_schema = css[3].batches[0].schema_id.clone();
        assert_ne!(orders_pre_schema, orders_post_schema);

        let temp_pre_schema = css[4].batches[0].schema_id.clone();
        let temp_post_schema = css[7].batches[0].schema_id.clone();
        assert_ne!(temp_pre_schema, temp_post_schema);

        // 8: Crosses ROTATE_EVENT into mysql-bin.000005.
        let tok_last = TokenV1::decode_and_verify(
            &css[8].next_checkpoint,
            FIXTURE_UUID,
            "m2-b09",
            &sub.hash_v1(),
        )
        .unwrap();
        assert_eq!(tok_last.filename, "mysql-bin.000005");
        assert_eq!(tok_last.boundary_kind, BoundaryKind::Transaction);

        // Also test default BatchPolicy flushes buffered data BEFORE DDL, keeping temp_reuse
        // pre-DROP and post-CREATE completely separate.
        let default_css = run_files_tracker(
            &files,
            "mysql-bin.000004",
            4,
            &sub,
            "m2-b09",
            BatchPolicy::default(),
        )
        .unwrap();
        // Should be:
        // [0] Data(Tx1 + Tx2 buffered together until ALTER)
        // [1] DDL1
        // [2] Data(Tx3 + Tx4 buffered together until DROP)
        // [3] DDL2
        // [4] DDL3
        // [5] Data(Tx5 + ROTATE + Tx6 flushed at EOF!)
        assert_eq!(default_css.len(), 6, "{series} default batch count");
        assert_eq!(
            flatten_changesets(&default_css),
            flatten_changesets(&css),
            "{series} re-batching invariance failed"
        );

        // Post-DDL / pre-DDL SchemaMismatch check:
        // Subscribing to `shop.orders` with ["id", "note"] fails before ALTER (pos 4),
        // succeeds when started after ALTER (pos 1381)!
        let note_sub = Subscription::new(BTreeMap::from([(
            "shop.orders".to_owned(),
            ColumnSelection::Projected(vec!["id".into(), "note".into()]),
        )]))
        .unwrap();
        let err = run_files_tracker(
            &files,
            "mysql-bin.000004",
            4,
            &note_sub,
            "m2-b09",
            BatchPolicy::default(),
        )
        .unwrap_err();
        assert!(matches!(err, BinflowError::SchemaMismatch(_)));

        let ddl1_end_pos = css[2].ddl.as_ref().unwrap().end_position;
        let post_alter = run_files_tracker(
            &files,
            "mysql-bin.000004",
            ddl1_end_pos,
            &note_sub,
            "m2-b09",
            BatchPolicy::default(),
        )
        .unwrap();
        let post_alter_flat = flatten_changesets(&post_alter);
        assert_eq!(post_alter_flat.len(), 6); // Tx3 + empty-span Tx4 + DDL2 + DDL3 + empty-span Tx5 + Tx6
        let non_empty_tx_rows: Vec<_> = post_alter_flat
            .iter()
            .filter_map(|item| match item {
                LogicalItem::Tx { rows, .. } if !rows.is_empty() => Some(rows.len()),
                _ => None,
            })
            .collect();
        assert_eq!(non_empty_tx_rows, vec![1, 2]); // Tx3 (1 insert) + Tx6 (1 insert + 1 update)

        // Projected ["id", "old_code"] on temp_reuse succeeds before DROP, fails with
        // SchemaMismatch after CREATE TABLE temp_reuse (id, val).
        let old_code_sub = Subscription::new(BTreeMap::from([(
            "shop.temp_reuse".to_owned(),
            ColumnSelection::Projected(vec!["id".into(), "old_code".into()]),
        )]))
        .unwrap();
        let reuse_err = run_files_tracker(
            &files,
            "mysql-bin.000004",
            4,
            &old_code_sub,
            "m2-b09",
            BatchPolicy::default(),
        )
        .unwrap_err();
        assert!(matches!(reuse_err, BinflowError::SchemaMismatch(_)));
    }
}

#[test]
fn b09_rebatching_invariance_and_every_checkpoint_cut_resume() {
    let sub = sub_03_subscribed();
    for series in ["mysql80", "mysql84"] {
        let files = [
            (
                "mysql-bin.000004",
                fixture_binlog(series, "mysql-bin.000004"),
            ),
            (
                "mysql-bin.000005",
                fixture_binlog(series, "mysql-bin.000005"),
            ),
        ];

        let baseline = run_files_tracker(
            &files,
            "mysql-bin.000004",
            4,
            &sub,
            "m2-resume",
            BatchPolicy::default(),
        )
        .unwrap();
        let baseline_flat = flatten_changesets(&baseline);

        // Re-batch across varied target_rows, target_transactions, and target_bytes.
        let policies = [
            BatchPolicy {
                target_rows: 1,
                target_transactions: 1,
                target_bytes: 1,
                ..BatchPolicy::default()
            },
            BatchPolicy {
                target_rows: 2,
                target_transactions: 2,
                target_bytes: 256,
                ..BatchPolicy::default()
            },
            BatchPolicy {
                target_rows: 1,
                target_transactions: 1024,
                target_bytes: 8 * 1024 * 1024,
                ..BatchPolicy::default()
            },
            BatchPolicy {
                target_rows: 8192,
                target_transactions: 2,
                target_bytes: 128,
                ..BatchPolicy::default()
            },
        ];

        for policy in policies {
            let css = run_files_tracker(&files, "mysql-bin.000004", 4, &sub, "m2-resume", policy)
                .unwrap();
            assert_eq!(
                flatten_changesets(&css),
                baseline_flat,
                "{series} invariance failed for {policy:?}"
            );

            // Cut and resume at EVERY emitted checkpoint under this BatchPolicy!
            for cut_idx in 0..css.len() {
                let prefix_flat = flatten_changesets(&css[..=cut_idx]);
                let tok = TokenV1::decode_and_verify(
                    &css[cut_idx].next_checkpoint,
                    FIXTURE_UUID,
                    "m2-resume",
                    &sub.hash_v1(),
                )
                .unwrap();

                let suffix_css = run_files_tracker(
                    &files,
                    &tok.filename,
                    tok.next_position,
                    &sub,
                    "m2-resume",
                    policy,
                )
                .unwrap();
                let mut combined = prefix_flat;
                combined.extend(flatten_changesets(&suffix_css));
                assert_eq!(
                    combined, baseline_flat,
                    "{series} cut-and-resume mismatch at cut_idx={cut_idx}, token=({}, {})",
                    tok.filename, tok.next_position
                );
            }
        }
    }
}

#[test]
fn b09_synthetic_rollback_exact_table_id_reuse_non_ddl_redaction_and_t03_same_offset() {
    // Harvest real TableMap and WriteRows payloads from mysql80/mysql-bin.000004 (temp_reuse before and after DROP).
    let mut reader = BinlogFileReader::open(
        fixture_binlog("mysql80", "mysql-bin.000004"),
        4,
        DEFAULT_MAX_EVENT_BYTES,
    )
    .unwrap();
    let mut table_maps = Vec::new();
    let mut write_rows = Vec::new();
    while let Some(ev) = reader.next_event().unwrap() {
        if ev.header.event_type == event_type::TABLE_MAP_EVENT {
            let s = binflow_core::parse_table_map(&ev.payload).unwrap();
            if s.table == "temp_reuse" {
                table_maps.push(ev.payload);
            }
        } else if ev.header.event_type == event_type::WRITE_ROWS_EVENT_V2
            && table_maps.len() > write_rows.len()
        {
            write_rows.push(ev.payload);
        }
    }
    assert_eq!(table_maps.len(), 2);
    assert_eq!(write_rows.len(), 2);

    // Force IDENTICAL numeric table_id = 77 across DDL boundary (old temp_reuse vs new temp_reuse).
    let tmap_v1 = patch_table_id(&table_maps[0], 77);
    let rows_v1 = patch_table_id(&write_rows[0], 77);
    let tmap_v2 = patch_table_id(&table_maps[1], 77);
    let rows_v2 = patch_table_id(&write_rows[1], 77);

    let sub = Subscription::new(BTreeMap::from([(
        "shop.temp_reuse".to_owned(),
        ColumnSelection::All,
    )]))
    .unwrap();

    // 1. ROLLBACK discards uncommitted writes completely, even using valid CRC32 events.
    let mut tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "synth-epoch".into(),
        sub.clone(),
        BatchPolicy::default(),
        "mysql-bin.000001".into(),
    )
    .unwrap();

    tracker
        .push_event(build_query_event("shop", "BEGIN", 100, 8))
        .unwrap();
    tracker
        .push_event(build_verified_event(
            event_type::TABLE_MAP_EVENT,
            1_700_000_000,
            1,
            200,
            0,
            &tmap_v1,
        ))
        .unwrap();
    tracker
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            260,
            0,
            &rows_v1,
        ))
        .unwrap();
    tracker
        .push_event(build_query_event("shop", "ROLLBACK", 320, 0))
        .unwrap();
    assert!(!tracker.in_transaction());

    // Now committed tx with same table_id=77 in file 1 ending at pos 500,
    // DDL DROP + CREATE, ROTATE to file 2, and committed tx ending at SAME pos 500 in file 2!
    tracker
        .push_event(build_query_event("shop", "BEGIN", 360, 8))
        .unwrap();
    tracker
        .push_event(build_verified_event(
            event_type::TABLE_MAP_EVENT,
            1_700_000_000,
            1,
            420,
            0,
            &tmap_v1,
        ))
        .unwrap();
    tracker
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            469,
            0,
            &rows_v1,
        ))
        .unwrap();
    tracker.push_event(build_xid_event(1, 500)).unwrap();

    // DDL clearing table_actions for numeric table_id=77.
    tracker
        .push_event(build_query_event("shop", "DROP TABLE temp_reuse", 600, 0))
        .unwrap();
    tracker
        .push_event(build_query_event(
            "shop",
            "CREATE TABLE shop.temp_reuse (id INT UNSIGNED PRIMARY KEY, val VARCHAR(16))",
            700,
            0,
        ))
        .unwrap();

    // ROTATE from mysql-bin.000001 -> mysql-bin.000002.
    tracker
        .push_event(build_rotate_event(4, "mysql-bin.000002", 750))
        .unwrap();
    assert_eq!(tracker.current_filename(), "mysql-bin.000002");

    // Same xid_end_pos = 500 in mysql-bin.000002 (T03), reusing identical table_id = 77!
    tracker
        .push_event(build_query_event("shop", "BEGIN", 360, 8))
        .unwrap();
    tracker
        .push_event(build_verified_event(
            event_type::TABLE_MAP_EVENT,
            1_700_000_000,
            1,
            420,
            0,
            &tmap_v2,
        ))
        .unwrap();
    tracker
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            469,
            0,
            &rows_v2,
        ))
        .unwrap();
    tracker.push_event(build_xid_event(2, 500)).unwrap();
    tracker.finish_eof().unwrap();

    let mut out = Vec::new();
    while let Some(cs) = tracker.pop_ready() {
        out.push(cs);
    }
    // Expected: Data1 (pre-DROP tx, 1 row NOT 2 because ROLLBACK discarded), DDL DROP, DDL CREATE, Data2 (post-CREATE tx, 2 rows).
    assert_eq!(out.len(), 4);
    assert_eq!(out[0].batches[0].data.num_rows(), 1);
    assert!(out[1].ddl.is_some());
    assert!(out[2].ddl.is_some());
    assert_eq!(out[3].batches[0].data.num_rows(), 2);
    assert_ne!(out[0].batches[0].schema_id, out[3].batches[0].schema_id);

    // T03: Identical byte position 500 in mysql-bin.000001 vs mysql-bin.000002 yields distinct tx_keys & tokens.
    let key1 = out[0].transactions.column(0).as_binary::<i32>().value(0);
    let key2 = out[3].transactions.column(0).as_binary::<i32>().value(0);
    assert_ne!(key1, key2);
    assert_ne!(out[0].next_checkpoint, out[3].next_checkpoint);

    // Also prove SchemaMismatch when projecting `old_code` and reusing table_id=77 post-DROP.
    let proj_old_sub = Subscription::new(BTreeMap::from([(
        "shop.temp_reuse".to_owned(),
        ColumnSelection::Projected(vec!["id".into(), "old_code".into()]),
    )]))
    .unwrap();
    let mut err_tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "synth-epoch".into(),
        proj_old_sub,
        BatchPolicy::default(),
        "mysql-bin.000001".into(),
    )
    .unwrap();
    err_tracker
        .push_event(build_query_event("shop", "DROP TABLE temp_reuse", 600, 0))
        .unwrap();
    err_tracker
        .push_event(build_query_event("shop", "BEGIN", 700, 8))
        .unwrap();
    err_tracker
        .push_event(build_verified_event(
            event_type::TABLE_MAP_EVENT,
            1_700_000_000,
            1,
            750,
            0,
            &tmap_v2,
        ))
        .unwrap();
    let mismatch = err_tracker.push_event(build_xid_event(3, 800)).unwrap_err();
    assert!(matches!(mismatch, BinflowError::SchemaMismatch(_)));

    // 2. Non-DDL standalone QUERY_EVENT & XA rejection never leak SQL body in errors.
    for secret_sql in [
        "GRANT SELECT ON secret_salary_table TO 'mallory'",
        "XA START 'secret_xid_99'",
    ] {
        let mut t = TransactionTracker::new(
            FIXTURE_UUID.to_vec(),
            "synth-epoch".into(),
            sub.clone(),
            BatchPolicy::default(),
            "mysql-bin.000001".into(),
        )
        .unwrap();
        let err = t
            .push_event(build_query_event("secret_db", secret_sql, 200, 0))
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            matches!(err, BinflowError::UnsupportedEvent(_)),
            "got {err:?}"
        );
        assert!(!msg.contains("secret_salary_table"), "SQL leaked: {msg}");
        assert!(!msg.contains("mallory"), "SQL leaked: {msg}");
        assert!(!msg.contains("secret_xid_99"), "SQL leaked: {msg}");
    }

    // In-tx unexpected QUERY_EVENT and XA_PREPARE_LOG_EVENT also fail with UnsupportedEvent without SQL leakage.
    let mut t = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "synth-epoch".into(),
        sub.clone(),
        BatchPolicy::default(),
        "mysql-bin.000001".into(),
    )
    .unwrap();
    t.push_event(build_query_event("shop", "BEGIN", 100, 8))
        .unwrap();
    let in_tx_err = t
        .push_event(build_query_event(
            "shop",
            "INSERT INTO secret_tbl VALUES (1)",
            150,
            0,
        ))
        .unwrap_err();
    assert!(matches!(in_tx_err, BinflowError::UnsupportedEvent(_)));
    assert!(!in_tx_err.to_string().contains("secret_tbl"));

    let xa_err = t
        .push_event(build_verified_event(
            event_type::XA_PREPARE_LOG_EVENT,
            1_700_000_000,
            1,
            180,
            0,
            &[0u8; 8],
        ))
        .unwrap_err();
    assert!(matches!(xa_err, BinflowError::UnsupportedEvent(_)));
}

#[test]
fn b10_preallocation_budget_distinguishes_tx_too_large_and_recovers_with_target_tx_1() {
    let sub = Subscription::new(BTreeMap::from([(
        "shop.items_basic".to_owned(),
        ColumnSelection::All,
    )]))
    .unwrap();

    // 1. Single huge/oversized transaction when committed_tx_count == 0 -> TransactionTooLarge BEFORE allocation.
    let tiny_policy = BatchPolicy {
        target_transactions: 10,
        max_builder_bytes: 120, // Even empty metadata + 1 row exceeds 120 bytes!
        ..BatchPolicy::default()
    };
    let mut t_huge = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-huge".into(),
        sub.clone(),
        tiny_policy,
        "mysql-bin.000002".into(),
    )
    .unwrap();
    let mut reader = BinlogFileReader::open(
        fixture_binlog("mysql80", "mysql-bin.000002"),
        4,
        DEFAULT_MAX_EVENT_BYTES,
    )
    .unwrap();
    let mut got_huge = false;
    while let Some(ev) = reader.next_event().unwrap() {
        match t_huge.push_event(ev) {
            Ok(()) => {}
            Err(BinflowError::TransactionTooLarge(_)) => {
                got_huge = true;
                assert_eq!(t_huge.committed_tx_count(), 0);
                assert_eq!(t_huge.tracked_bytes(), 0);
                break;
            }
            Err(other) => panic!("expected TransactionTooLarge, got {other:?}"),
        }
    }
    assert!(
        got_huge,
        "must return TransactionTooLarge on tiny max_builder_bytes"
    );

    // 2. Multi-transaction BatchBudgetExceeded when committed_tx_count >= 1,
    // followed by clean recovery from last valid checkpoint with target_transactions=1!
    // Use 02_types_and_mutations (6 transactions: 1, 1, 2, 1, 1, 1 rows) with target_transactions=2:
    // Tx1+Tx2 emit ChangeSet 0, then Tx3 fits alone while Tx3+Tx4 exceeds max_builder_bytes!
    let sub_02 = Subscription::new(BTreeMap::from([(
        "shop.all_types".to_owned(),
        ColumnSelection::All,
    )]))
    .unwrap();
    let files_02 = [(
        "mysql-bin.000003",
        fixture_binlog("mysql80", "mysql-bin.000003"),
    )];
    let baseline = run_files_tracker(
        &files_02,
        "mysql-bin.000003",
        4,
        &sub_02,
        "b10-recover",
        BatchPolicy::default(),
    )
    .unwrap();
    let baseline_flat = flatten_changesets(&baseline);

    // Measure exact pre-allocation estimates and `init_cap=0` tracked_bytes on 02_types_and_mutations (`shop.all_types`).
    let mut r_probe = BinlogFileReader::open(
        fixture_binlog("mysql80", "mysql-bin.000003"),
        BINLOG_START_POSITION,
        DEFAULT_MAX_EVENT_BYTES,
    )
    .unwrap();
    let mut est_per_tx = Vec::new();
    let mut current_staged = Vec::new();
    let mut actions = BTreeMap::new();
    let mut tracked_after_tx1 = None;
    let mut tracked_after_tx3 = None;
    let probe_policy = BatchPolicy {
        max_builder_bytes: 2048,
        ..BatchPolicy::default()
    };
    let mut tx1_tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-m1".into(),
        sub_02.clone(),
        probe_policy,
        "mysql-bin.000003".into(),
    )
    .unwrap();
    let mut tx3_tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-m3".into(),
        sub_02.clone(),
        probe_policy,
        "mysql-bin.000003".into(),
    )
    .unwrap();
    while let Some(ev) = r_probe.next_event().unwrap() {
        let tx_idx = est_per_tx.len();
        if tx_idx == 0 {
            tx1_tracker.push_event(ev.clone()).unwrap();
            if tx1_tracker.committed_tx_count() == 1 {
                tracked_after_tx1 = Some(tx1_tracker.tracked_bytes());
            }
        } else if tx_idx == 2 {
            tx3_tracker.push_event(ev.clone()).unwrap();
            if tx3_tracker.committed_tx_count() == 1 {
                tracked_after_tx3 = Some(tx3_tracker.tracked_bytes());
            }
        }
        match ev.header.event_type {
            event_type::QUERY_EVENT => {
                let q = binflow_core::parse_query_event(&ev.payload).unwrap();
                if std::str::from_utf8(&q.sql)
                    .unwrap()
                    .trim()
                    .eq_ignore_ascii_case("BEGIN")
                {
                    current_staged.clear();
                }
            }
            event_type::TABLE_MAP_EVENT
            | event_type::WRITE_ROWS_EVENT_V2
            | event_type::UPDATE_ROWS_EVENT_V2
            | event_type::DELETE_ROWS_EVENT_V2 => {
                if ev.header.event_type == event_type::TABLE_MAP_EVENT {
                    let s = binflow_core::parse_table_map(&ev.payload).unwrap();
                    let a = binflow_core::compile_table_action(&s, &sub_02).unwrap();
                    actions.insert(s.table_id, a);
                }
                current_staged.push(ev);
            }
            event_type::XID_EVENT => {
                let est = binflow_core::estimate_staged_tx_arrow_bytes(&current_staged, |tid| {
                    actions.get(&tid).cloned()
                })
                .unwrap();
                est_per_tx.push(est);
                current_staged.clear();
            }
            _ => {}
        }
    }
    assert_eq!(est_per_tx.len(), 6);
    let max_single = *est_per_tx.iter().max().unwrap();

    // 2a. Batch-0 BatchBudgetExceeded (target_transactions=6, max_builder_bytes=max_single):
    // single txs fit, multi-tx hits BatchBudgetExceeded, retry from pos 4 with target_transactions=1 succeeds.
    let policy_b0 = BatchPolicy {
        target_rows: 1000,
        target_bytes: 1024 * 1024,
        target_transactions: 6,
        linger_ms: 100,
        max_event_bytes: DEFAULT_MAX_EVENT_BYTES,
        max_builder_bytes: max_single,
    };
    let mut b0_tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-recover".into(),
        sub_02.clone(),
        policy_b0,
        "mysql-bin.000003".into(),
    )
    .unwrap();
    let mut r_b0 = BinlogFileReader::open(
        &files_02[0].1,
        BINLOG_START_POSITION,
        DEFAULT_MAX_EVENT_BYTES,
    )
    .unwrap();
    let mut hit_b0 = false;
    while let Some(ev) = r_b0.next_event().unwrap() {
        match b0_tracker.push_event(ev) {
            Ok(()) => {}
            Err(BinflowError::BatchBudgetExceeded(msg)) => {
                assert!(
                    msg.contains("target_transactions=1"),
                    "unexpected msg: {msg}"
                );
                assert_eq!(b0_tracker.committed_tx_count(), 0);
                hit_b0 = true;
                break;
            }
            Err(other) => panic!("unexpected err in 2a: {other:?}"),
        }
    }
    assert!(hit_b0);
    let recovered_b0 = run_files_tracker(
        &files_02,
        "mysql-bin.000003",
        BINLOG_START_POSITION,
        &sub_02,
        "b10-recover",
        BatchPolicy {
            target_transactions: 1,
            ..policy_b0
        },
    )
    .unwrap();
    assert_eq!(flatten_changesets(&recovered_b0), baseline_flat);

    // 2b. Non-initial checkpoint recovery: emit ChangeSet 0 (Tx1+Tx2) first, then hit
    // BatchBudgetExceeded on Tx4, then recover from emitted checkpoint with target_transactions=1!
    let pair12_check = tracked_after_tx1.unwrap() + est_per_tx[1];
    let pair34_check = tracked_after_tx3.unwrap() + est_per_tx[3];
    assert!(
        pair34_check > pair12_check && pair34_check > max_single,
        "expected pair34_check={pair34_check} > pair12_check={pair12_check} and > max_single={max_single}"
    );
    let mid_budget = pair34_check - 1;
    let mid_policy = BatchPolicy {
        target_rows: 1000,
        target_bytes: 1024 * 1024,
        target_transactions: 2,
        linger_ms: 100,
        max_event_bytes: DEFAULT_MAX_EVENT_BYTES,
        max_builder_bytes: mid_budget,
    };
    let mut mid_tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-mid".into(),
        sub_02.clone(),
        mid_policy,
        "mysql-bin.000003".into(),
    )
    .unwrap();
    let mut mid_prefix = Vec::new();
    let mut mid_hit = false;
    let mut r_mid = BinlogFileReader::open(
        fixture_binlog("mysql80", "mysql-bin.000003"),
        BINLOG_START_POSITION,
        DEFAULT_MAX_EVENT_BYTES,
    )
    .unwrap();
    while let Some(ev) = r_mid.next_event().unwrap() {
        match mid_tracker.push_event(ev) {
            Ok(()) => {
                while let Some(cs) = mid_tracker.pop_ready() {
                    mid_prefix.push(cs);
                }
            }
            Err(BinflowError::BatchBudgetExceeded(_)) => {
                mid_hit = true;
                break;
            }
            Err(other) => panic!("unexpected mid err: {other:?}"),
        }
    }
    assert!(mid_hit && !mid_prefix.is_empty());
    let tok = TokenV1::decode_and_verify(
        &mid_prefix.last().unwrap().next_checkpoint,
        FIXTURE_UUID,
        "b10-mid",
        &sub_02.hash_v1(),
    )
    .unwrap();
    let mid_suffix = run_files_tracker(
        &files_02,
        &tok.filename,
        tok.next_position,
        &sub_02,
        "b10-mid",
        BatchPolicy {
            target_transactions: 1,
            ..mid_policy
        },
    )
    .unwrap();
    let mut mid_combined = flatten_changesets(&mid_prefix);
    mid_combined.extend(flatten_changesets(&mid_suffix));
    let mid_base = run_files_tracker(
        &files_02,
        "mysql-bin.000003",
        4,
        &sub_02,
        "b10-mid",
        BatchPolicy::default(),
    )
    .unwrap();
    assert_eq!(mid_combined, flatten_changesets(&mid_base));
}
