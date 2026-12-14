use std::{
    fs,
    path::{Path, PathBuf},
};

use arrow_array::{
    cast::AsArray,
    types::{UInt32Type, UInt64Type},
};
use binarrow_core::{
    event_type, BinarrowError, BoundaryKind, ChangeSetAssembler, ColumnSelection, Subscription,
    TokenV1,
};
use binarrow_mysql::{BinlogFileReader, DEFAULT_MAX_EVENT_BYTES};
use tempfile::TempDir;

fn fixture_binlog(series: &str, name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(series)
        .join("binlogs")
        .join(name)
}

#[test]
fn t01_assembles_committed_changeset_and_verifies_token_v1() {
    let sub = Subscription::new([("shop.items_basic", ColumnSelection::All)]).unwrap();
    let sub_hash = sub.hash_v1();
    let source_uuid = b"5ea1f352-f78c-11f1-9303-d26318ae1bcb".to_vec();
    let log_epoch = "fixture-m1".to_string();

    for series in ["mysql80", "mysql84"] {
        let path = fixture_binlog(series, "mysql-bin.000002");
        let mut reader = BinlogFileReader::open(&path, 4, DEFAULT_MAX_EVENT_BYTES).unwrap();
        let mut assembler = ChangeSetAssembler::new(
            source_uuid.clone(),
            log_epoch.clone(),
            sub.clone(),
            "mysql-bin.000002".into(),
        )
        .unwrap();

        while let Some(ev) = reader.next_event().unwrap() {
            assembler.push_event(ev).unwrap();
        }
        assembler.finish_eof().unwrap();
        assert_eq!(assembler.committed_tx_count(), 1);
        assert_eq!(assembler.total_rows(), 16);

        let cs = assembler.seal().unwrap().expect("must emit 1 ChangeSet");
        assert!(cs.ddl.is_none());
        assert_eq!(cs.batches.len(), 1);
        assert_eq!(cs.batches[0].database, "shop");
        assert_eq!(cs.batches[0].table, "items_basic");
        assert_eq!(cs.batches[0].primary_key, vec!["id".to_string()]);
        assert_eq!(cs.batches[0].data.num_rows(), 16);

        assert_eq!(cs.transactions.num_rows(), 1);
        assert_eq!(
            cs.transactions
                .column(1)
                .as_primitive::<UInt64Type>()
                .value(0),
            0
        );
        assert_eq!(
            cs.transactions
                .column(2)
                .as_primitive::<UInt64Type>()
                .value(0),
            1
        );

        assert_eq!(cs.spans.num_rows(), 1);
        assert_eq!(cs.spans.column(0).as_primitive::<UInt64Type>().value(0), 0);
        assert_eq!(cs.spans.column(1).as_primitive::<UInt32Type>().value(0), 0);
        assert_eq!(cs.spans.column(2).as_primitive::<UInt64Type>().value(0), 0);
        assert_eq!(cs.spans.column(3).as_primitive::<UInt64Type>().value(0), 16);

        let tok =
            TokenV1::decode_and_verify(&cs.next_checkpoint, &source_uuid, &log_epoch, &sub_hash)
                .unwrap();
        assert_eq!(tok.boundary_kind, BoundaryKind::Transaction);
        assert_eq!(tok.filename, "mysql-bin.000002");
        assert!(tok.next_position > 800 && tok.next_position < 890);

        assert!(assembler.seal().unwrap().is_none());
    }
}

#[test]
fn r01_missing_xid_discards_uncommitted_rows_without_leaking() {
    let orig = fs::read(fixture_binlog("mysql80", "mysql-bin.000002")).unwrap();
    // Truncate right before XID (offset 812 in mysql80/mysql-bin.000002: Write_rows ended at 812).
    let td = TempDir::new().unwrap();
    let no_xid_path = td.path().join("no_xid.bin");
    fs::write(&no_xid_path, &orig[..812]).unwrap();

    let sub = Subscription::new([("shop.items_basic", ColumnSelection::All)]).unwrap();
    let mut reader = BinlogFileReader::open(&no_xid_path, 4, DEFAULT_MAX_EVENT_BYTES).unwrap();
    let mut assembler = ChangeSetAssembler::new(
        b"uuid-test".to_vec(),
        "epoch-1".into(),
        sub,
        "mysql-bin.000002".into(),
    )
    .unwrap();

    while let Some(ev) = reader.next_event().unwrap() {
        assert_ne!(ev.header.event_type, event_type::XID_EVENT);
        assembler.push_event(ev).unwrap();
    }
    assert!(assembler.in_transaction());
    let err = assembler.finish_eof().unwrap_err();
    assert!(matches!(err, BinarrowError::InvalidEvent(_)));
    assert_eq!(assembler.committed_tx_count(), 0);
    assert_eq!(assembler.total_rows(), 0);
    assert!(assembler.seal().unwrap().is_none());
}
