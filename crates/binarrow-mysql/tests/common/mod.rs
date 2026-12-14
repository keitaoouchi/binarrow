#![allow(dead_code)]

pub mod synth;

use std::path::{Path, PathBuf};

use arrow_array::{
    cast::AsArray,
    types::{
        Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    },
    Array, RecordBatch,
};
use binarrow_core::{
    event_type, BatchPolicy, BinarrowError, CoreChangeSet, Subscription, TransactionTracker,
    VerifiedEvent, BINLOG_CRC32_LEN, BINLOG_HEADER_LEN, BINLOG_START_POSITION,
};
use binarrow_mysql::{verify_frame_to_event, BinlogFileReader, DEFAULT_MAX_EVENT_BYTES};

pub const FIXTURE_UUID: &[u8] = b"5ea1f352-f78c-11f1-9303-d26318ae1bcb";

pub fn fixture_binlog(series: &str, name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(series)
        .join("binlogs")
        .join(name)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NormVal {
    Null,
    I64(i64),
    U64(u64),
    Bytes(Vec<u8>),
    Str(String),
}

pub type NormImg = Vec<(String, NormVal)>;
pub type NormRow = (
    String,
    String,
    Vec<u8>,
    u8,
    Option<NormImg>,
    Option<NormImg>,
);
pub type ExtractedRow = (u8, Option<NormImg>, Option<NormImg>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogicalItem {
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

pub fn extract_struct_row(st: &arrow_array::StructArray, row_idx: usize) -> NormImg {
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
                other => panic!("unexpected arrow type in test helper: {other:?}"),
            }
        };
        row.push((field.name().clone(), val));
    }
    row
}

pub fn extract_row_at(batch: &RecordBatch, row_idx: usize) -> ExtractedRow {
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

pub fn unpack_changeset(cs: &CoreChangeSet) -> Vec<LogicalItem> {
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

pub fn flatten_changesets(css: &[CoreChangeSet]) -> Vec<LogicalItem> {
    css.iter().flat_map(unpack_changeset).collect()
}

pub fn run_files_tracker(
    files: &[(&str, PathBuf)],
    start_filename: &str,
    start_position: u64,
    sub: &Subscription,
    log_epoch: &str,
    policy: BatchPolicy,
) -> Result<Vec<CoreChangeSet>, BinarrowError> {
    let start_idx = files
        .iter()
        .position(|(name, _)| *name == start_filename)
        .ok_or_else(|| {
            BinarrowError::CheckpointError(format!("unknown start file {start_filename}"))
        })?;

    let mut tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        log_epoch.to_owned(),
        sub.clone(),
        policy,
        start_filename.to_owned(),
    )?;

    let mut emitted = Vec::new();
    for (idx, (expected_name, path)) in files.iter().enumerate().skip(start_idx) {
        assert_eq!(tracker.current_filename(), *expected_name);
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

pub fn build_verified_event(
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

pub fn build_query_event_bytes(db: &str, sql: &[u8], log_pos: u32, flags: u16) -> VerifiedEvent {
    let mut body = Vec::new();
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.push(db.len() as u8);
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(db.as_bytes());
    body.push(0);
    body.extend_from_slice(sql);
    build_verified_event(
        event_type::QUERY_EVENT,
        1_700_000_000,
        1,
        log_pos,
        flags,
        &body,
    )
}

pub fn build_query_event(db: &str, sql: &str, log_pos: u32, flags: u16) -> VerifiedEvent {
    build_query_event_bytes(db, sql.as_bytes(), log_pos, flags)
}

pub fn build_rotate_event(
    next_pos: u64,
    next_file: &str,
    timestamp: u32,
    log_pos: u32,
) -> VerifiedEvent {
    let mut body = Vec::with_capacity(8 + next_file.len());
    body.extend_from_slice(&next_pos.to_le_bytes());
    body.extend_from_slice(next_file.as_bytes());
    build_verified_event(event_type::ROTATE_EVENT, timestamp, 1, log_pos, 0, &body)
}

pub fn build_xid_event(xid: u64, log_pos: u32) -> VerifiedEvent {
    build_verified_event(
        event_type::XID_EVENT,
        1_700_000_000,
        1,
        log_pos,
        0,
        &xid.to_le_bytes(),
    )
}

pub fn patch_table_id(payload: &[u8], new_table_id: u64) -> Vec<u8> {
    let mut out = payload.to_vec();
    let tid_bytes = new_table_id.to_le_bytes();
    out[0..6].copy_from_slice(&tid_bytes[0..6]);
    out
}

/// Builds a real `items_basic` WRITE_ROWS_EVENT_V2 payload `(id, blob_payload, status)` using
/// `len_bytes` width (2 for BLOB in mysql-bin.000002, 4 for LONGBLOB).
pub fn build_items_basic_write_rows(
    table_id: u64,
    blob_len_bytes: u8,
    id: u32,
    blob: &[u8],
    status: u32,
) -> Vec<u8> {
    let mut payload = Vec::with_capacity(32 + blob.len());
    payload.extend_from_slice(&table_id.to_le_bytes()[0..6]);
    payload.extend_from_slice(&1u16.to_le_bytes()); // STMT_END_F
    payload.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len = 2 (no extra data)
    payload.push(3); // num_columns (lenenc = 3)
    payload.push(0x07); // after_image cols_present bitmap (all 3 bits)
    payload.push(0x00); // row null_bitmap (none null)
    payload.extend_from_slice(&id.to_le_bytes());
    match blob_len_bytes {
        2 => payload.extend_from_slice(&(blob.len() as u16).to_le_bytes()),
        4 => payload.extend_from_slice(&(blob.len() as u32).to_le_bytes()),
        other => panic!("unsupported test blob_len_bytes {other}"),
    }
    payload.extend_from_slice(blob);
    payload.extend_from_slice(&status.to_le_bytes());
    payload
}

pub fn harvest_first_table_map(series: &str, binlog: &str, table: &str) -> (u64, Vec<u8>) {
    let mut reader =
        BinlogFileReader::open(fixture_binlog(series, binlog), 4, DEFAULT_MAX_EVENT_BYTES).unwrap();
    while let Some(ev) = reader.next_event().unwrap() {
        if ev.header.event_type == event_type::TABLE_MAP_EVENT {
            let schema = binarrow_core::parse_table_map(&ev.payload).unwrap();
            if schema.table == table {
                return (schema.table_id, ev.payload);
            }
        }
    }
    panic!("TableMap for {table} not found in {series}/{binlog}");
}
