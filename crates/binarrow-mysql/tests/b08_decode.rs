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
use binarrow_core::{
    compile_table_action, decode_rows_into_builder, event_type, parse_rows_event, parse_table_map,
    BinarrowError, ColumnSelection, DecodePlan, Subscription, TableAction, TableBatchBuilder,
    OP_DELETE, OP_INSERT, OP_UPDATE,
};
use binarrow_mysql::{BinlogFileReader, DEFAULT_MAX_EVENT_BYTES};
use mysql_common::{
    binlog::{
        consts::BinlogVersion,
        events::{
            DeleteRowsEvent, FormatDescriptionEvent, TableMapEvent, UpdateRowsEvent, WriteRowsEvent,
        },
        value::BinlogValue,
        BinlogCtx,
    },
    constants::{ColumnFlags, ColumnType},
    io::ParseBuf,
    proto::MyDeserialize,
    value::Value,
};

fn fixture_binlog(series: &str, name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(series)
        .join("binlogs")
        .join(name)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum NormVal {
    Null,
    I64(i64),
    U64(u64),
    Bytes(Vec<u8>),
    Str(String),
}

type NormImage = Vec<(String, NormVal)>;
type NormRow = (u8, Option<NormImage>, Option<NormImage>);

type DecodedTable = (String, String, Vec<String>, RecordBatch);

fn decode_binlog_file_with_plans(
    path: &Path,
    sub: &Subscription,
) -> Result<Vec<DecodedTable>, BinarrowError> {
    let mut reader = BinlogFileReader::open(path, 4, DEFAULT_MAX_EVENT_BYTES)?;
    let mut plans: BTreeMap<u64, TableAction> = BTreeMap::new();
    let mut builders: Vec<(String, String, Vec<String>, TableBatchBuilder)> = Vec::new();
    let mut builder_by_tid: BTreeMap<u64, usize> = BTreeMap::new();

    // Note: 02_types_and_mutations has a trailing ROLLBACK transaction with no XID or with ROLLBACK;
    // in this B08 decode test we check decoded rows per RowsEvent inside committed transactions only.
    let mut in_tx = false;
    let mut staged_rows: Vec<(u64, u8, Vec<u8>)> = Vec::new();
    let mut staged_maps: Vec<(u64, TableAction)> = Vec::new();

    while let Some(ev) = reader.next_event()? {
        match ev.header.event_type {
            event_type::QUERY_EVENT => {
                let parsed = binarrow_core::parse_query_event(&ev.payload)?;
                let sql = std::str::from_utf8(&parsed.sql).unwrap().trim();
                if sql.eq_ignore_ascii_case("BEGIN") {
                    in_tx = true;
                    staged_rows.clear();
                    staged_maps.clear();
                } else if sql.eq_ignore_ascii_case("ROLLBACK") {
                    in_tx = false;
                    staged_rows.clear();
                    staged_maps.clear();
                }
            }
            event_type::TABLE_MAP_EVENT => {
                let schema = parse_table_map(&ev.payload)?;
                let tid = schema.table_id;
                let action = compile_table_action(&schema, sub)?;
                if in_tx {
                    staged_maps.push((tid, action));
                } else {
                    plans.insert(tid, action);
                }
            }
            event_type::WRITE_ROWS_EVENT_V2
            | event_type::UPDATE_ROWS_EVENT_V2
            | event_type::DELETE_ROWS_EVENT_V2 => {
                let rows_ev = parse_rows_event(ev.header.event_type, &ev.payload)?;
                let tid = rows_ev.table_id;
                if in_tx {
                    staged_rows.push((tid, ev.header.event_type, ev.payload));
                }
            }
            event_type::PARTIAL_UPDATE_ROWS_EVENT => {
                return Err(BinarrowError::UnsupportedEvent(
                    "PARTIAL_UPDATE_ROWS_EVENT".into(),
                ));
            }
            event_type::XID_EVENT => {
                for (tid, action) in staged_maps.drain(..) {
                    plans.insert(tid, action);
                }
                for (tid, ev_type, payload) in staged_rows.drain(..) {
                    let action = plans.get(&tid).unwrap();
                    if let TableAction::Decode(plan) = action {
                        let b_idx = if let Some(&i) = builder_by_tid.get(&tid) {
                            i
                        } else {
                            let i = builders.len();
                            builders.push((
                                plan.database.clone(),
                                plan.table.clone(),
                                plan.primary_key.clone(),
                                TableBatchBuilder::new(plan.clone(), 16),
                            ));
                            builder_by_tid.insert(tid, i);
                            i
                        };
                        let rows_ev = parse_rows_event(ev_type, &payload)?;
                        decode_rows_into_builder(&rows_ev, plan, &mut builders[b_idx].3)?;
                    }
                }
                in_tx = false;
            }
            _ => {}
        }
    }

    builders
        .into_iter()
        .map(|(db, tbl, pk, b)| Ok((db, tbl, pk, b.finish()?)))
        .collect()
}

fn extract_norm_rows_from_batch(batch: &RecordBatch) -> Vec<NormRow> {
    let op_col = batch.column(0).as_primitive::<UInt8Type>();
    let before_col = batch.column(1).as_struct();
    let after_col = batch.column(2).as_struct();

    let mut out = Vec::with_capacity(batch.num_rows());
    for r in 0..batch.num_rows() {
        let op = op_col.value(r);
        let before = if before_col.is_null(r) {
            None
        } else {
            Some(extract_struct_row(before_col, r))
        };
        let after = if after_col.is_null(r) {
            None
        } else {
            Some(extract_struct_row(after_col, r))
        };
        out.push((op, before, after));
    }
    out
}

fn extract_struct_row(st: &arrow_array::StructArray, row_idx: usize) -> NormImage {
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
                other => panic!("unexpected arrow type in B08 test: {other:?}"),
            }
        };
        row.push((field.name().clone(), val));
    }
    row
}

/// Independent reference decoder using `mysql_common` Row API (`RowsEventRows`).
fn decode_with_mysql_common_row_api(path: &Path) -> Vec<NormRow> {
    let mut reader = BinlogFileReader::open(path, 4, DEFAULT_MAX_EVENT_BYTES).unwrap();
    let fde = FormatDescriptionEvent::new(BinlogVersion::Version4);
    let mut tmes: BTreeMap<u64, TableMapEvent<'static>> = BTreeMap::new();
    let mut in_tx = false;
    let mut staged = Vec::new();
    let mut out = Vec::new();

    while let Some(ev) = reader.next_event().unwrap() {
        match ev.header.event_type {
            event_type::QUERY_EVENT => {
                let q = binarrow_core::parse_query_event(&ev.payload).unwrap();
                let sql = std::str::from_utf8(&q.sql).unwrap().trim();
                if sql.eq_ignore_ascii_case("BEGIN") {
                    in_tx = true;
                    staged.clear();
                } else if sql.eq_ignore_ascii_case("ROLLBACK") {
                    in_tx = false;
                    staged.clear();
                }
            }
            event_type::TABLE_MAP_EVENT
            | event_type::WRITE_ROWS_EVENT_V2
            | event_type::UPDATE_ROWS_EVENT_V2
            | event_type::DELETE_ROWS_EVENT_V2
                if in_tx =>
            {
                staged.push(ev);
            }
            event_type::XID_EVENT => {
                for sev in staged.drain(..) {
                    let ctx = BinlogCtx::new(sev.payload.len(), &fde, sev.header.event_type);
                    let mut pb = ParseBuf(&sev.payload);
                    match sev.header.event_type {
                        event_type::TABLE_MAP_EVENT => {
                            let tme = TableMapEvent::deserialize(ctx, &mut pb)
                                .unwrap()
                                .into_owned();
                            tmes.insert(tme.table_id(), tme);
                        }
                        event_type::WRITE_ROWS_EVENT_V2 => {
                            let re = WriteRowsEvent::deserialize(ctx, &mut pb).unwrap();
                            let tme = &tmes[&re.table_id()];
                            for row in re.rows(tme) {
                                let (_b, a) = row.unwrap();
                                out.push((OP_INSERT, None, Some(binlog_row_to_norm(&a.unwrap()))));
                            }
                        }
                        event_type::UPDATE_ROWS_EVENT_V2 => {
                            let re = UpdateRowsEvent::deserialize(ctx, &mut pb).unwrap();
                            let tme = &tmes[&re.table_id()];
                            for row in re.rows(tme) {
                                let (b, a) = row.unwrap();
                                out.push((
                                    OP_UPDATE,
                                    Some(binlog_row_to_norm(&b.unwrap())),
                                    Some(binlog_row_to_norm(&a.unwrap())),
                                ));
                            }
                        }
                        event_type::DELETE_ROWS_EVENT_V2 => {
                            let re = DeleteRowsEvent::deserialize(ctx, &mut pb).unwrap();
                            let tme = &tmes[&re.table_id()];
                            for row in re.rows(tme) {
                                let (b, _a) = row.unwrap();
                                out.push((OP_DELETE, Some(binlog_row_to_norm(&b.unwrap())), None));
                            }
                        }
                        _ => {}
                    }
                }
                in_tx = false;
            }
            _ => {}
        }
    }
    out
}

fn binlog_row_to_norm(row: &mysql_common::binlog::row::BinlogRow) -> NormImage {
    let mut out = Vec::with_capacity(row.len());
    for (idx, col) in row.columns_ref().iter().enumerate() {
        let name = col.name_str().to_string();
        let is_unsigned = col.flags().contains(ColumnFlags::UNSIGNED_FLAG);
        let val = match row.as_ref(idx) {
            None | Some(BinlogValue::Value(Value::NULL)) => NormVal::Null,
            Some(BinlogValue::Value(Value::Int(i))) => {
                if is_unsigned {
                    NormVal::U64(*i as u64)
                } else if col.column_type() == ColumnType::MYSQL_TYPE_INT24 {
                    // mysql_common 0.37.3 LeI24 leaves upper sign bits zeroed; sign-extend 24-bit int.
                    let sign_extended = ((*i as i32) << 8) >> 8;
                    NormVal::I64(i64::from(sign_extended))
                } else {
                    NormVal::I64(*i)
                }
            }
            Some(BinlogValue::Value(Value::UInt(u))) => NormVal::U64(*u),
            Some(BinlogValue::Value(Value::Bytes(bytes))) => {
                if col.character_set() == 63 {
                    NormVal::Bytes(bytes.clone())
                } else {
                    NormVal::Str(String::from_utf8(bytes.clone()).unwrap())
                }
            }
            other => panic!("unexpected BinlogValue {other:?}"),
        };
        out.push((name, val));
    }
    out
}

#[test]
fn d01_decodes_all_int_widths_utf8mb4_varbinary_update_pk_change_and_delete() {
    let sub = Subscription::new([("shop.all_types", ColumnSelection::All)]).unwrap();

    for series in ["mysql80", "mysql84"] {
        let path = fixture_binlog(series, "mysql-bin.000003");
        let batches = decode_binlog_file_with_plans(&path, &sub).unwrap();
        assert_eq!(batches.len(), 1);
        let (db, tbl, pk, batch) = &batches[0];
        assert_eq!((db.as_str(), tbl.as_str()), ("shop", "all_types"));
        assert_eq!(pk, &vec!["id".to_string()]);
        assert_eq!(batch.num_rows(), 7); // 4 inserts + 2 updates + 1 delete (ROLLBACK excluded!)

        let direct_rows = extract_norm_rows_from_batch(batch);
        let ref_rows = decode_with_mysql_common_row_api(&path);
        assert_eq!(direct_rows.len(), ref_rows.len());
        assert_eq!(
            direct_rows, ref_rows,
            "{series}: mismatch vs mysql_common Row API"
        );

        // Spot check boundary values, utf8mb4 Tokyo/sushi, embedded NUL VARBINARY, PK update, DELETE.
        // Row 0: MIN signed/unsigned ints, empty utf8mb4, empty VARBINARY.
        let r0_after = direct_rows[0].2.as_ref().unwrap();
        assert_eq!(r0_after[0], ("id".into(), NormVal::U64(0)));
        assert_eq!(r0_after[1], ("i8".into(), NormVal::I64(-128)));
        assert_eq!(r0_after[3], ("i16".into(), NormVal::I64(-32768)));
        assert_eq!(r0_after[5], ("i24".into(), NormVal::I64(-8_388_608)));
        assert_eq!(r0_after[7], ("i32".into(), NormVal::I64(-2_147_483_648)));
        assert_eq!(r0_after[9], ("i64".into(), NormVal::I64(i64::MIN)));
        assert_eq!(r0_after[11], ("txt".into(), NormVal::Str("".into())));
        assert_eq!(r0_after[12], ("bin".into(), NormVal::Bytes(vec![])));

        // Row 1: MAX signed/unsigned ints, "東京", b"a\x00b".
        let r1_after = direct_rows[1].2.as_ref().unwrap();
        assert_eq!(r1_after[0], ("id".into(), NormVal::U64(u64::MAX)));
        assert_eq!(r1_after[1], ("i8".into(), NormVal::I64(127)));
        assert_eq!(r1_after[2], ("u8".into(), NormVal::U64(255)));
        assert_eq!(r1_after[4], ("u16".into(), NormVal::U64(65535)));
        assert_eq!(r1_after[6], ("u24".into(), NormVal::U64(16_777_215)));
        assert_eq!(r1_after[8], ("u32".into(), NormVal::U64(u32::MAX as u64)));
        assert_eq!(r1_after[9], ("i64".into(), NormVal::I64(i64::MAX)));
        assert_eq!(r1_after[10], ("u64".into(), NormVal::U64(u64::MAX)));
        assert_eq!(r1_after[11], ("txt".into(), NormVal::Str("東京".into())));
        assert_eq!(
            r1_after[12],
            ("bin".into(), NormVal::Bytes(b"a\x00b".to_vec()))
        );

        // Row 2: SQL NULLs across every nullable column.
        let r2_after = direct_rows[2].2.as_ref().unwrap();
        assert_eq!(r2_after[0], ("id".into(), NormVal::U64(10)));
        for item in &r2_after[1..] {
            assert_eq!(item.1, NormVal::Null);
        }

        // Row 3: "🍣"
        let r3_after = direct_rows[3].2.as_ref().unwrap();
        assert_eq!(r3_after[11], ("txt".into(), NormVal::Str("🍣".into())));

        // Row 5: Primary key UPDATE 20 -> 21 (op=2, both before & after).
        assert_eq!(direct_rows[5].0, OP_UPDATE);
        assert_eq!(
            direct_rows[5].1.as_ref().unwrap()[0],
            ("id".into(), NormVal::U64(20))
        );
        assert_eq!(
            direct_rows[5].2.as_ref().unwrap()[0],
            ("id".into(), NormVal::U64(21))
        );

        // Row 6: DELETE id=10 (op=3, before valid, after None; child non-nullable id still has 0 nulls!).
        assert_eq!(direct_rows[6].0, OP_DELETE);
        assert_eq!(
            direct_rows[6].1.as_ref().unwrap()[0],
            ("id".into(), NormVal::U64(10))
        );
        assert!(direct_rows[6].2.is_none());
        assert_eq!(batch.column(2).as_struct().column(0).null_count(), 0);
    }
}

#[test]
fn d02_wide_100col_projection_matches_full_decode_and_rejects_omitted_pk_or_unknown_col() {
    let full_sub = Subscription::new([("shop.wide_100cols", ColumnSelection::All)]).unwrap();
    // Reverse projection order (c99 before c00) to test user column ordering!
    let proj_sub = Subscription::new([(
        "shop.wide_100cols",
        ColumnSelection::Projected(vec!["c99".into(), "c00".into()]),
    )])
    .unwrap();

    for series in ["mysql80", "mysql84"] {
        let path = fixture_binlog(series, "mysql-bin.000009");
        let full_batches = decode_binlog_file_with_plans(&path, &full_sub).unwrap();
        let proj_batches = decode_binlog_file_with_plans(&path, &proj_sub).unwrap();
        assert_eq!(full_batches.len(), 1);
        assert_eq!(proj_batches.len(), 1);

        let full_rows = extract_norm_rows_from_batch(&full_batches[0].3);
        let proj_rows = extract_norm_rows_from_batch(&proj_batches[0].3);
        assert_eq!(full_rows.len(), 8);
        assert_eq!(proj_rows.len(), 8);

        for (full_r, proj_r) in full_rows.iter().zip(&proj_rows) {
            assert_eq!(proj_r.0, full_r.0);
            let full_a = full_r.2.as_ref().unwrap();
            let proj_a = proj_r.2.as_ref().unwrap();
            assert_eq!(proj_a.len(), 2);
            assert_eq!(proj_a[0], full_a[99]); // c99 first
            assert_eq!(proj_a[1], full_a[0]); // c00 second
        }

        // Omitting primary key c00 -> SchemaMismatch.
        let missing_pk_sub = Subscription::new([(
            "shop.wide_100cols",
            ColumnSelection::Projected(vec!["c01".into(), "c99".into()]),
        )])
        .unwrap();
        let err = decode_binlog_file_with_plans(&path, &missing_pk_sub).unwrap_err();
        assert!(
            matches!(err, BinarrowError::SchemaMismatch(_)),
            "got {err:?}"
        );

        // Unknown column -> SchemaMismatch.
        let unknown_col_sub = Subscription::new([(
            "shop.wide_100cols",
            ColumnSelection::Projected(vec!["c00".into(), "nonexistent".into()]),
        )])
        .unwrap();
        let err = decode_binlog_file_with_plans(&path, &unknown_col_sub).unwrap_err();
        assert!(
            matches!(err, BinarrowError::SchemaMismatch(_)),
            "got {err:?}"
        );
    }
}

#[test]
fn t04_rejects_unsupported_types_partial_json_and_non_utf8mb4_explicitly() {
    let sub_extra = Subscription::new([("shop.extra_types", ColumnSelection::All)]).unwrap();
    for series in ["mysql80", "mysql84"] {
        let path = fixture_binlog(series, "mysql-bin.000008"); // 04c_unsupported_types
        let err = decode_binlog_file_with_plans(&path, &sub_extra).unwrap_err();
        assert!(
            matches!(err, BinarrowError::UnsupportedEvent(_)),
            "{series}: expected UnsupportedEvent, got {err:?}"
        );
    }

    // Check DecodePlan rejects TINYINT(1) as Int8/UInt8 (NEVER Boolean) and rejects non-utf8mb4 charset (latin1 = 8).
    let schema_latin1 = binarrow_core::TableSchema {
        table_id: 1,
        database: "shop".into(),
        table: "legacy".into(),
        columns: vec![
            binarrow_core::ColumnSchema {
                name: "id".into(),
                raw_type: mysql_common::constants::ColumnType::MYSQL_TYPE_TINY as u8,
                col_type: mysql_common::constants::ColumnType::MYSQL_TYPE_TINY,
                meta: [0, 0],
                meta_len: 0,
                is_unsigned: false,
                charset_id: None,
                nullable: false,
            },
            binarrow_core::ColumnSchema {
                name: "s".into(),
                raw_type: mysql_common::constants::ColumnType::MYSQL_TYPE_VARCHAR as u8,
                col_type: mysql_common::constants::ColumnType::MYSQL_TYPE_VARCHAR,
                meta: [64, 0],
                meta_len: 2,
                is_unsigned: false,
                charset_id: Some(8), // latin1_swedish_ci
                nullable: true,
            },
        ],
        primary_key: vec!["id".into()],
        schema_id: vec![0; 32],
    };

    let sub_id_only =
        Subscription::new([("shop.legacy", ColumnSelection::Projected(vec!["id".into()]))])
            .unwrap();
    let TableAction::Decode(plan_id) = compile_table_action(&schema_latin1, &sub_id_only).unwrap()
    else {
        panic!("expected decode");
    };
    let _: &DecodePlan = &plan_id;
    assert_eq!(
        plan_id.row_fields[0].data_type(),
        &arrow_schema::DataType::Int8
    );

    let sub_all = Subscription::new([("shop.legacy", ColumnSelection::All)]).unwrap();
    assert!(matches!(
        compile_table_action(&schema_latin1, &sub_all),
        Err(BinarrowError::UnsupportedEvent(_))
    ));

    // Also verify PARTIAL_UPDATE_ROWS_EVENT (type 39) in mysql-bin.000008 is explicitly rejected even
    // when shop.extra_types is NOT subscribed, and decoding a row skipping a latin1 column succeeds.
    let sub_unrelated = Subscription::new([("shop.orders", ColumnSelection::All)]).unwrap();
    for series in ["mysql80", "mysql84"] {
        let path = fixture_binlog(series, "mysql-bin.000008");
        let err = decode_binlog_file_with_plans(&path, &sub_unrelated).unwrap_err();
        assert!(
            matches!(err, BinarrowError::UnsupportedEvent(ref m) if m.contains("PARTIAL_UPDATE")),
            "{series}: expected PARTIAL_UPDATE_ROWS_EVENT rejection, got {err:?}"
        );
    }

    let mut row_bytes = vec![
        1, 0, 0, 0, 0, 0, // table_id = 1
        1, 0, // flags
        2, 0,    // extra_data_len
        2,    // col_count = 2
        0x03, // cols_present
        0x00, // null_bitmap (none null)
        7u8,  // id = 7 (i8)
        5u8, b'h', b'e', b'l', b'l', b'o', // s = "hello" (latin1 skipped!)
    ];
    let parsed_re = parse_rows_event(event_type::WRITE_ROWS_EVENT_V2, &row_bytes).unwrap();
    let mut b = TableBatchBuilder::new(plan_id.clone(), 4);
    assert_eq!(
        decode_rows_into_builder(&parsed_re, &plan_id, &mut b).unwrap(),
        1
    );
    let rb = b.finish().unwrap();
    assert_eq!(rb.num_rows(), 1);
    let _ = &mut row_bytes;
}
