mod common;

use std::collections::BTreeMap;

use arrow_array::{
    cast::AsArray,
    types::{UInt32Type, UInt64Type},
};
use binarrow_core::{
    event_type, BatchPolicy, BinarrowError, BoundaryKind, ColumnSelection, Subscription, TokenV1,
    TransactionTracker,
};
use binarrow_mysql::{BinlogFileReader, DEFAULT_MAX_EVENT_BYTES};
use common::{
    build_items_basic_write_rows, build_query_event, build_query_event_bytes, build_rotate_event,
    build_verified_event, build_xid_event, fixture_binlog, flatten_changesets,
    harvest_first_table_map, patch_table_id, run_files_tracker, LogicalItem, FIXTURE_UUID,
};

fn sub_03_subscribed() -> Subscription {
    Subscription::new(BTreeMap::from([
        ("shop.orders".to_owned(), ColumnSelection::All),
        ("shop.order_items".to_owned(), ColumnSelection::All),
        ("shop.temp_reuse".to_owned(), ColumnSelection::All),
    ]))
    .unwrap()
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

        let per_tx_policy = BatchPolicy {
            target_transactions: 1,
            ..BatchPolicy::default()
        };
        let css = run_files_tracker(&files, "mysql-bin.000004", 4, &sub, "m2-b09", per_tx_policy)
            .unwrap();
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
        assert_ne!(
            css[0]
                .batches
                .iter()
                .find(|b| b.table == "orders")
                .unwrap()
                .schema_id,
            css[3].batches[0].schema_id
        );
        assert_ne!(css[4].batches[0].schema_id, css[7].batches[0].schema_id);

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

        // Default BatchPolicy matches logical stream identically.
        let default_css = run_files_tracker(
            &files,
            "mysql-bin.000004",
            4,
            &sub,
            "m2-b09",
            BatchPolicy::default(),
        )
        .unwrap();
        assert_eq!(default_css.len(), 6);
        assert_eq!(flatten_changesets(&default_css), flatten_changesets(&css));

        // SchemaMismatch before ALTER vs success after ALTER (using exact fixture DDL end_position).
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
        assert!(matches!(err, BinarrowError::SchemaMismatch(_)));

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
        assert_eq!(post_alter_flat.len(), 6);
        let non_empty_tx_rows: Vec<_> = post_alter_flat
            .iter()
            .filter_map(|item| match item {
                LogicalItem::Tx { rows, .. } if !rows.is_empty() => Some(rows.len()),
                _ => None,
            })
            .collect();
        assert_eq!(non_empty_tx_rows, vec![1, 2]);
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
            assert_eq!(flatten_changesets(&css), baseline_flat);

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
                assert_eq!(combined, baseline_flat);
            }
        }
    }
}

#[test]
fn b09_synthetic_rollback_exact_table_id_reuse_dcl_non_utf8_ddl_and_t03() {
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
            let s = binarrow_core::parse_table_map(&ev.payload).unwrap();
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

    let tmap_v1 = patch_table_id(&table_maps[0], 77);
    let rows_v1 = patch_table_id(&write_rows[0], 77);
    let tmap_v2 = patch_table_id(&table_maps[1], 77);
    let rows_v2 = patch_table_id(&write_rows[1], 77);

    let sub = Subscription::new(BTreeMap::from([(
        "shop.temp_reuse".to_owned(),
        ColumnSelection::All,
    )]))
    .unwrap();

    let mut tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "synth-epoch".into(),
        sub.clone(),
        BatchPolicy::default(),
        "mysql-bin.000001".into(),
    )
    .unwrap();

    // ROLLBACK discards uncommitted writes cleanly.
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

    // Tx1 ending at pos 500 in mysql-bin.000001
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

    // DDL clearing table_actions + allowing non-UTF8 comment bytes in CREATE TABLE DDL
    tracker
        .push_event(build_query_event("shop", "DROP TABLE temp_reuse", 600, 0))
        .unwrap();
    tracker
        .push_event(build_query_event_bytes(
            "shop",
            b"CREATE TABLE shop.temp_reuse (id INT UNSIGNED PRIMARY KEY, val VARCHAR(16)) COMMENT 'caf\xe9'",
            700,
            0,
        ))
        .unwrap();

    // Fake cross-file ROTATE (timestamp=0, log_pos=0) to mysql-bin.000002 (e.g. after STOP_EVENT in M3).
    tracker
        .push_event(build_rotate_event(4, "mysql-bin.000002", 0, 0))
        .unwrap();
    assert_eq!(tracker.current_filename(), "mysql-bin.000002");

    // Tx2 ending at SAME pos 500 in mysql-bin.000002 (T03), reusing table_id=77.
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
    assert_eq!(out.len(), 4);
    assert_eq!(out[0].batches[0].data.num_rows(), 1);
    assert!(out[1].ddl.is_some());
    assert!(out[2].ddl.is_some());
    assert_eq!(out[3].batches[0].data.num_rows(), 2);
    assert_ne!(out[0].batches[0].schema_id, out[3].batches[0].schema_id);
    assert_ne!(
        out[0].transactions.column(0).as_binary::<i32>().value(0),
        out[3].transactions.column(0).as_binary::<i32>().value(0)
    );

    // Reject DCL & non-DDL statements without leaking SQL text in errors.
    for blocked_sql in [
        "GRANT SELECT ON secret_salary_table TO 'mallory'",
        "CREATE USER 'alice'@'%' IDENTIFIED BY 'super_secret_pw'",
        "ALTER USER 'alice' IDENTIFIED BY 'super_secret_pw'",
        "DROP USER 'alice'",
        "RENAME USER 'alice' TO 'bob'",
        "CREATE ROLE 'secret_role'",
        "ALTER INSTANCE ROTATE INNODB MASTER KEY",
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
            .push_event(build_query_event("secret_db", blocked_sql, 200, 0))
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            matches!(err, BinarrowError::UnsupportedEvent(_)),
            "got {err:?}"
        );
        for secret in [
            "secret_salary_table",
            "mallory",
            "alice",
            "super_secret_pw",
            "secret_role",
            "secret_xid_99",
        ] {
            assert!(!msg.contains(secret), "SQL leaked {secret} in {msg}");
        }
    }
}

#[test]
fn b09_tracker_error_atomicity_and_boundary_guards() {
    let (_, tmap_items) = harvest_first_table_map("mysql80", "mysql-bin.000002", "items_basic");
    let tmap_sub = patch_table_id(&tmap_items, 88);
    let rows_sub = build_items_basic_write_rows(88, 2, 1, b"ok", 10);
    let mut rows_bad_col = rows_sub.clone();
    rows_bad_col[10] = 99; // corrupt col_count to force mid-tx SchemaMismatch!

    let sub = Subscription::new(BTreeMap::from([(
        "shop.items_basic".to_owned(),
        ColumnSelection::All,
    )]))
    .unwrap();

    // Validate eager constructor checks.
    assert!(matches!(
        TransactionTracker::new(
            FIXTURE_UUID.to_vec(),
            "".into(),
            sub.clone(),
            BatchPolicy::default(),
            "mysql-bin.000001".into(),
        ),
        Err(BinarrowError::CheckpointError(_))
    ));
    assert!(matches!(
        TransactionTracker::new(
            FIXTURE_UUID.to_vec(),
            "epoch".into(),
            sub.clone(),
            BatchPolicy::default(),
            "../bad".into(),
        ),
        Err(BinarrowError::CheckpointError(_))
    ));

    // Commit Tx1, then fail Tx2 mid-decode -> atomically clears active & unsealed state without panic/corruption.
    let mut tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "atomic-epoch".into(),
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
            &tmap_sub,
        ))
        .unwrap();
    tracker
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            260,
            0,
            &rows_sub,
        ))
        .unwrap();
    tracker.push_event(build_xid_event(1, 300)).unwrap();
    assert_eq!(tracker.committed_tx_count(), 1);

    tracker
        .push_event(build_query_event("shop", "BEGIN", 340, 8))
        .unwrap();
    tracker
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            400,
            0,
            &rows_sub,
        ))
        .unwrap();
    let err = tracker
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            450,
            0,
            &rows_bad_col,
        ))
        .unwrap_err();
    assert!(matches!(err, BinarrowError::SchemaMismatch(_)));
    assert_eq!(tracker.committed_tx_count(), 0);
    assert!(!tracker.in_transaction());
    assert!(tracker.flush().unwrap().is_none());

    // Mixed zero/non-zero fake ROTATE and GTID inside active tx must fail with InvalidEvent.
    let err_rot = tracker
        .push_event(build_rotate_event(4, "mysql-bin.000002", 0, 500))
        .unwrap_err();
    assert!(matches!(err_rot, BinarrowError::InvalidEvent(_)));

    tracker
        .push_event(build_query_event("shop", "BEGIN", 550, 8))
        .unwrap();
    let err_gtid = tracker
        .push_event(build_verified_event(
            event_type::GTID_LOG_EVENT,
            1_700_000_000,
            1,
            600,
            0,
            &[0u8; 40],
        ))
        .unwrap_err();
    assert!(matches!(err_gtid, BinarrowError::InvalidEvent(_)));
    assert!(!tracker.in_transaction());
}

#[test]
fn b09_rejects_minimal_row_image_on_ignored_table_and_atomic_bad_ddl() {
    let (_, tmap_items) = harvest_first_table_map("mysql80", "mysql-bin.000002", "items_basic");
    let tmap_sub = patch_table_id(&tmap_items, 88);
    let rows_sub = build_items_basic_write_rows(88, 2, 1, b"ok", 10);

    // M-3: unsubscribed table with MINIMAL row-image bitmap must still fail with UnsupportedEvent.
    let sub_other = Subscription::new([("shop.orders", ColumnSelection::All)]).unwrap();
    let mut t_min = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "ep-m3".into(),
        sub_other,
        BatchPolicy::default(),
        "mysql-bin.000001".into(),
    )
    .unwrap();
    t_min
        .push_event(build_query_event("shop", "BEGIN", 100, 8))
        .unwrap();
    t_min
        .push_event(build_verified_event(
            event_type::TABLE_MAP_EVENT,
            1_700_000_000,
            1,
            200,
            0,
            &tmap_sub,
        ))
        .unwrap();
    let mut rows_minimal = build_items_basic_write_rows(88, 2, 1, b"ok", 10);
    rows_minimal[11] = 0x05; // MINIMAL after_image bitmap (cols 0 and 2 present; col 1 omitted)
    let min_err = t_min
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            260,
            0,
            &rows_minimal,
        ))
        .unwrap_err();
    assert!(
        matches!(min_err, BinarrowError::UnsupportedEvent(_)),
        "expected UnsupportedEvent for ignored MINIMAL row image, got {min_err:?}"
    );

    // L-2: failed DDL QUERY_EVENT (end_position < 4) must NOT leak buffered data into ready_queue.
    let sub_items = Subscription::new([("shop.items_basic", ColumnSelection::All)]).unwrap();
    let mut t_ddl = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "ep-l2".into(),
        sub_items,
        BatchPolicy {
            target_transactions: 10,
            ..BatchPolicy::default()
        },
        "mysql-bin.000001".into(),
    )
    .unwrap();
    t_ddl
        .push_event(build_query_event("shop", "BEGIN", 100, 8))
        .unwrap();
    t_ddl
        .push_event(build_verified_event(
            event_type::TABLE_MAP_EVENT,
            1_700_000_000,
            1,
            200,
            0,
            &tmap_sub,
        ))
        .unwrap();
    t_ddl
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            260,
            0,
            &rows_sub,
        ))
        .unwrap();
    t_ddl.push_event(build_xid_event(1, 300)).unwrap();
    assert_eq!(t_ddl.committed_tx_count(), 1);

    let ddl_err = t_ddl
        .push_event(build_query_event(
            "shop",
            "ALTER TABLE shop.items_basic COMMENT = 'x'",
            2,
            0,
        ))
        .unwrap_err();
    assert!(
        matches!(ddl_err, BinarrowError::InvalidEvent(_)),
        "{ddl_err:?}"
    );
    assert!(t_ddl.pop_ready().is_none());
    assert_eq!(t_ddl.committed_tx_count(), 0);
}
