mod common;

use std::{fs, io::Cursor, path::Path, sync::Arc};

use binarrow_core::{
    compile_table_action, decode::measure_rows_event_prealloc, decode_rows_into_builder,
    event_type, parse_rows_event, parse_table_map, BatchPolicy, BinarrowError, ColumnSelection,
    Subscription, TableAction, TableBatchBuilder, TokenV1, TransactionTracker,
};
use binarrow_mysql::{AsyncBinlogTransport, BinlogFileReader, DEFAULT_MAX_EVENT_BYTES};
use common::{flatten_changesets, LogicalItem, NormVal, FIXTURE_UUID};

fn replay_file_through_tracker(
    path: &Path,
    table: &str,
) -> Result<Vec<LogicalItem>, BinarrowError> {
    let sub = Subscription::new([(table.to_owned(), ColumnSelection::All)])?;
    let mut reader = BinlogFileReader::open(path, 4, DEFAULT_MAX_EVENT_BYTES)?;
    let mut tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "reg".into(),
        sub,
        BatchPolicy {
            target_transactions: 1,
            ..BatchPolicy::default()
        },
        "mysql-bin.000001".into(),
    )?;
    let mut css = Vec::new();
    while let Some(ev) = reader.next_event()? {
        tracker.push_event(ev)?;
        while let Some(cs) = tracker.pop_ready() {
            css.push(cs);
        }
    }
    tracker.finish_eof()?;
    while let Some(cs) = tracker.pop_ready() {
        css.push(cs);
    }
    Ok(flatten_changesets(&css))
}

#[test]
fn b17_replay_saved_regressions() {
    let reg_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/regressions");

    // 1. Truncated varlen rows payload -> InvalidEvent
    {
        let raw = fs::read(reg_dir.join("reg01_truncated_rows_varlen.bin")).unwrap();
        let tm_len = u32::from_le_bytes(raw[..4].try_into().unwrap()) as usize;
        let tm_payload = &raw[4..4 + tm_len];
        let wr_payload = &raw[4 + tm_len..];
        let schema = parse_table_map(tm_payload).unwrap();
        let sub = Subscription::new([("shop.reg01", ColumnSelection::All)]).unwrap();
        let TableAction::Decode(plan) = compile_table_action(&schema, &sub).unwrap() else {
            panic!("expected Decode plan");
        };
        let parsed = parse_rows_event(event_type::WRITE_ROWS_EVENT_V2, wr_payload).unwrap();
        let mut builder = TableBatchBuilder::new(Arc::clone(&plan), 4);
        let err = decode_rows_into_builder(&parsed, &plan, &mut builder).unwrap_err();
        assert!(matches!(err, BinarrowError::InvalidEvent(_)), "{err:?}");
    }

    // 2. Compressed TRANSACTION_PAYLOAD_EVENT header + trailing 128B -> UnsupportedEvent pre-read
    {
        let wire = fs::read(reg_dir.join("reg02_compressed_payload_hdr.bin")).unwrap();
        assert!(wire.len() > 24);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut transport = AsyncBinlogTransport::new(Cursor::new(wire), DEFAULT_MAX_EVENT_BYTES)
            .with_expected_seq_id(1);
        let err = rt.block_on(transport.next_raw_event()).unwrap_err();
        assert!(matches!(err, BinarrowError::UnsupportedEvent(_)), "{err:?}");
        assert_eq!(transport.stats().peak_event_buffer_capacity, 0);
        assert!(transport.stats().bytes_read <= 24);
    }

    // 3. Oversized event header + trailing 128B -> UnsupportedEvent pre-allocation
    {
        let wire = fs::read(reg_dir.join("reg03_oversized_event_hdr.bin")).unwrap();
        assert!(wire.len() > 24);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut transport =
            AsyncBinlogTransport::new(Cursor::new(wire), 1024).with_expected_seq_id(1);
        let err = rt.block_on(transport.next_raw_event()).unwrap_err();
        assert!(matches!(err, BinarrowError::UnsupportedEvent(_)), "{err:?}");
        assert_eq!(transport.stats().peak_event_buffer_capacity, 0);
        assert!(transport.stats().bytes_read <= 24);
    }

    // 4. Corrupt TokenV1 carrying real BAC1 magic -> CheckpointError
    {
        let tok_bytes = fs::read(reg_dir.join("reg04_corrupt_token_v1.bin")).unwrap();
        assert_eq!(&tok_bytes[..4], b"BAC1");
        let sub = Subscription::new([("shop.reg01", ColumnSelection::All)]).unwrap();
        let err =
            TokenV1::decode_and_verify(&tok_bytes, b"uuid-1", "ep-1", &sub.hash_v1()).unwrap_err();
        assert!(matches!(err, BinarrowError::CheckpointError(_)), "{err:?}");
    }

    // 5. Non-synthetic QUERY_EVENT with log_pos == 0 -> InvalidEvent in BinlogFileReader
    {
        let path = reg_dir.join("reg05_log_pos_zero_query.bin");
        let mut reader = BinlogFileReader::open(&path, 4, DEFAULT_MAX_EVENT_BYTES).unwrap();
        let _fde = reader.next_event().unwrap().unwrap();
        let err = reader.next_event().unwrap_err();
        assert!(matches!(err, BinarrowError::InvalidEvent(_)), "{err:?}");
    }

    // 6. Missing XID transaction truncated at EOF -> 0 rows emitted
    {
        let err = replay_file_through_tracker(
            &reg_dir.join("reg06_missing_xid_binlog.bin"),
            "shop.reg06",
        )
        .unwrap_err();
        assert!(matches!(err, BinarrowError::InvalidEvent(_)), "{err:?}");
    }

    // 7. Signed MEDIUMINT LeI24 boundary values (-8388608, -1, 0, 8388607)
    {
        let items = replay_file_through_tracker(
            &reg_dir.join("reg07_lei24_neg_boundary.bin"),
            "shop.reg07",
        )
        .unwrap();
        assert_eq!(items.len(), 1);
        let LogicalItem::Tx { rows, .. } = &items[0] else {
            panic!("expected Tx");
        };
        let got_vals: Vec<NormVal> = rows
            .iter()
            .map(|r| r.5.as_ref().unwrap()[1].1.clone())
            .collect();
        assert_eq!(
            got_vals,
            vec![
                NormVal::I64(-8_388_608),
                NormVal::I64(-1),
                NormVal::I64(0),
                NormVal::I64(8_388_607),
            ]
        );
    }

    // 8. MINIMAL row image bitmap in UPDATE_ROWS_EVENT_V2 -> UnsupportedEvent
    {
        let err =
            replay_file_through_tracker(&reg_dir.join("reg08_minimal_row_image.bin"), "shop.reg08")
                .unwrap_err();
        assert!(matches!(err, BinarrowError::UnsupportedEvent(_)), "{err:?}");
    }

    // 9. XA_PREPARE_LOG_EVENT (38) in binlog stream -> UnsupportedEvent
    {
        let err =
            replay_file_through_tracker(&reg_dir.join("reg09_xa_prepare_event.bin"), "shop.reg08")
                .unwrap_err();
        assert!(matches!(err, BinarrowError::UnsupportedEvent(_)), "{err:?}");
    }

    // 10. Row null-bitmap setting NULL on NOT NULL column -> InvalidEvent (no Arrow StructArray panic)
    {
        let raw = fs::read(reg_dir.join("reg10_null_on_not_null_col.bin")).unwrap();
        let tm_len = u32::from_le_bytes(raw[..4].try_into().unwrap()) as usize;
        let tm_payload = &raw[4..4 + tm_len];
        let wr_payload = &raw[4 + tm_len..];
        let schema = parse_table_map(tm_payload).unwrap();
        let sub = Subscription::new([("shop.reg10", ColumnSelection::All)]).unwrap();
        let TableAction::Decode(plan) = compile_table_action(&schema, &sub).unwrap() else {
            panic!("expected Decode plan");
        };
        let parsed = parse_rows_event(event_type::WRITE_ROWS_EVENT_V2, wr_payload).unwrap();
        let prealloc_err = measure_rows_event_prealloc(&parsed, &plan).unwrap_err();
        assert!(
            matches!(prealloc_err, BinarrowError::InvalidEvent(_)),
            "{prealloc_err:?}"
        );
        let mut builder = TableBatchBuilder::new(Arc::clone(&plan), 4);
        let decode_err = decode_rows_into_builder(&parsed, &plan, &mut builder).unwrap_err();
        assert!(
            matches!(decode_err, BinarrowError::InvalidEvent(_)),
            "{decode_err:?}"
        );
        drop(builder);
    }
}
