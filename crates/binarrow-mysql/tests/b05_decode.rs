use std::path::{Path, PathBuf};

use arrow_array::{
    cast::AsArray,
    types::{UInt32Type, UInt8Type},
    Array,
};
use arrow_schema::DataType;
use binarrow_core::{
    compile_table_action, decode_rows_into_builder, event_type, parse_rows_event, parse_table_map,
    BinarrowError, ColumnSelection, Subscription, TableAction, TableBatchBuilder, OP_INSERT,
};
use binarrow_mysql::{BinlogFileReader, DEFAULT_MAX_EVENT_BYTES};

fn fixture_binlog(series: &str, name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(series)
        .join("binlogs")
        .join(name)
}

fn expected_basic_payload(row_id: u32) -> Option<Vec<u8>> {
    if row_id == 11 {
        return None;
    }
    if row_id == 2 {
        return Some(Vec::new());
    }
    let count = 1 + (row_id as usize % 16);
    let mut out = vec![0x00, (row_id & 0xff) as u8, 0xff];
    for j in 0..count {
        out.push(((row_id as usize * 19 + j * 29) & 0xff) as u8);
    }
    Some(out)
}

#[test]
fn d01_decodes_real_mysql80_and_84_basic_insert_with_zero_dto() {
    let sub = Subscription::new([("shop.items_basic", ColumnSelection::All)]).unwrap();

    for series in ["mysql80", "mysql84"] {
        let path = fixture_binlog(series, "mysql-bin.000002");
        let mut reader = BinlogFileReader::open(&path, 4, DEFAULT_MAX_EVENT_BYTES).unwrap();

        let mut plan = None;
        let mut builder = None;

        while let Some(ev) = reader.next_event().unwrap() {
            match ev.header.event_type {
                event_type::TABLE_MAP_EVENT => {
                    let schema = parse_table_map(&ev.payload).unwrap();
                    assert_eq!(schema.database, "shop");
                    assert_eq!(schema.table, "items_basic");
                    assert_eq!(schema.primary_key, vec!["id".to_string()]);
                    match compile_table_action(&schema, &sub).unwrap() {
                        TableAction::Decode(p) => {
                            if builder.is_none() {
                                builder = Some(TableBatchBuilder::new(p.clone(), 16));
                            }
                            plan = Some(p);
                        }
                        TableAction::Ignored => panic!("shop.items_basic must not be ignored"),
                    }
                }
                event_type::WRITE_ROWS_EVENT_V2 => {
                    let rows_ev = parse_rows_event(ev.header.event_type, &ev.payload).unwrap();
                    let p = plan.as_ref().expect("TableMap must precede WriteRows");
                    let b = builder.as_mut().expect("builder initialized");
                    let count = decode_rows_into_builder(&rows_ev, p, b).unwrap();
                    assert_eq!(count, 16, "{series}: expected 16 rows");
                }
                _ => {}
            }
        }

        let batch = builder.unwrap().finish().unwrap();
        assert_eq!(batch.num_rows(), 16);
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["op", "before", "after"]
        );

        let op_col = batch.column(0).as_primitive::<UInt8Type>();
        let before_col = batch.column(1).as_struct();
        let after_col = batch.column(2).as_struct();

        assert_eq!(before_col.null_count(), 16);
        assert_eq!(after_col.null_count(), 0);
        // Non-nullable child field `id` under NULL `before` struct must still have null_count == 0.
        assert_eq!(before_col.column(0).null_count(), 0);
        assert_eq!(after_col.column(0).data_type(), &DataType::UInt32);
        assert_eq!(after_col.column(1).data_type(), &DataType::Binary);
        assert_eq!(after_col.column(2).data_type(), &DataType::UInt32);

        let id_arr = after_col.column(0).as_primitive::<UInt32Type>();
        let payload_arr = after_col.column(1).as_binary::<i32>();
        let status_arr = after_col.column(2).as_primitive::<UInt32Type>();

        for idx in 0..16usize {
            let expected_id = (idx + 1) as u32;
            assert_eq!(op_col.value(idx), OP_INSERT);
            assert!(before_col.is_null(idx));
            assert!(!after_col.is_null(idx));
            assert_eq!(id_arr.value(idx), expected_id);
            assert_eq!(status_arr.value(idx), expected_id % 5);

            match expected_basic_payload(expected_id) {
                None => assert!(
                    payload_arr.is_null(idx),
                    "{series} id={expected_id} should be NULL"
                ),
                Some(bytes) => {
                    assert!(
                        !payload_arr.is_null(idx),
                        "{series} id={expected_id} non-NULL"
                    );
                    assert_eq!(payload_arr.value(idx), bytes.as_slice());
                }
            }
        }
    }
}

#[test]
fn d01_rejects_minimal_row_image_and_missing_column_name_metadata() {
    let sub = Subscription::new([("shop.items_basic", ColumnSelection::All)]).unwrap();

    for series in ["mysql80", "mysql84"] {
        let path = fixture_binlog(series, "mysql-bin.000007");
        let mut reader = BinlogFileReader::open(&path, 4, DEFAULT_MAX_EVENT_BYTES).unwrap();
        let mut plan = None;
        let mut saw_minimal_err = false;
        while let Some(ev) = reader.next_event().unwrap() {
            match ev.header.event_type {
                event_type::TABLE_MAP_EVENT => {
                    let schema = parse_table_map(&ev.payload).unwrap();
                    if let TableAction::Decode(p) = compile_table_action(&schema, &sub).unwrap() {
                        plan = Some(p);
                    }
                }
                event_type::WRITE_ROWS_EVENT_V2 | event_type::UPDATE_ROWS_EVENT_V2 => {
                    let rows_ev = parse_rows_event(ev.header.event_type, &ev.payload).unwrap();
                    let p = plan.as_ref().unwrap();
                    let mut b = TableBatchBuilder::new(p.clone(), 4);
                    let err = decode_rows_into_builder(&rows_ev, p, &mut b).unwrap_err();
                    assert!(
                        matches!(err, BinarrowError::UnsupportedEvent(_)),
                        "{series}: expected UnsupportedEvent, got {err:?}"
                    );
                    saw_minimal_err = true;
                    break;
                }
                _ => {}
            }
        }
        assert!(saw_minimal_err, "{series}: did not hit MINIMAL rows event");
    }

    let minimal_tme_payload: Vec<u8> = vec![
        101, 0, 0, 0, 0, 0, 0, 0, 4, b's', b'h', b'o', b'p', 0, 1, b't', 0, 1, 3, 0, 0,
    ];
    let err = parse_table_map(&minimal_tme_payload).unwrap_err();
    assert!(
        matches!(err, BinarrowError::UnsupportedEvent(_)),
        "got {err:?}"
    );
}
