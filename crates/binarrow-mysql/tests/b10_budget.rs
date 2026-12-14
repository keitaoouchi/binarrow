mod common;

use std::collections::BTreeMap;

use binarrow_core::{
    event_type, BatchPolicy, BinarrowError, ColumnSelection, Subscription, TokenV1,
    TransactionTracker,
};
use common::{
    build_items_basic_write_rows, build_query_event, build_verified_event, build_xid_event,
    flatten_changesets, harvest_first_table_map, patch_table_id, LogicalItem, FIXTURE_UUID,
};

#[test]
fn b10_preallocation_budget_distinguishes_tx_too_large_and_recovers_with_target_tx_1() {
    let (_, tmap_orig) = harvest_first_table_map("mysql80", "mysql-bin.000002", "items_basic");
    let tmap = patch_table_id(&tmap_orig, 101);
    let sub = Subscription::new(BTreeMap::from([(
        "shop.items_basic".to_owned(),
        ColumnSelection::All,
    )]))
    .unwrap();

    // Helper to build a deterministic BLOB transaction with a payload of `blob_size` bytes.
    let mk_tx_events = |xid: u64, id: u32, blob_size: usize, base_pos: u32| {
        let blob = vec![(id as u8).wrapping_add(0x41); blob_size];
        let rows = build_items_basic_write_rows(101, 2, id, &blob, id * 10);
        vec![
            build_query_event("shop", "BEGIN", base_pos + 40, 8),
            build_verified_event(
                event_type::TABLE_MAP_EVENT,
                1_700_000_000,
                1,
                base_pos + 140,
                0,
                &tmap,
            ),
            build_verified_event(
                event_type::WRITE_ROWS_EVENT_V2,
                1_700_000_000,
                1,
                base_pos + 240,
                0,
                &rows,
            ),
            build_xid_event(xid, base_pos + 280),
        ]
    };

    // 1. Single oversized tx when committed_tx_count == 0 -> TransactionTooLarge BEFORE allocation.
    let single_32k_cap = BatchPolicy {
        target_transactions: 10,
        max_builder_bytes: 24 * 1024,
        ..BatchPolicy::default()
    };
    let mut t_huge = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-huge".into(),
        sub.clone(),
        single_32k_cap,
        "mysql-bin.000001".into(),
    )
    .unwrap();
    let big_tx = mk_tx_events(1, 1, 32 * 1024, 100);
    for ev in &big_tx[..2] {
        t_huge.push_event(ev.clone()).unwrap();
    }
    let err = t_huge.push_event(big_tx[2].clone()).unwrap_err();
    assert!(matches!(err, BinarrowError::TransactionTooLarge(_)));
    assert_eq!(t_huge.committed_tx_count(), 0);
    assert!(!t_huge.in_transaction());

    // 2. Multi-transaction stream with deterministic 40 KiB BLOBs against max_builder_bytes = 96 KiB:
    // - Tx1 (8 KiB) + Tx2 (8 KiB) fit target_transactions=2 -> ChangeSet 0 emitted cleanly!
    // - Tx3 (48 KiB) fits alone (< 96 KiB), then Tx4 (48 KiB) exceeds 96 KiB -> BatchBudgetExceeded!
    // - Reopen from ChangeSet 0's checkpoint with target_transactions=1 and SAME 96 KiB cap -> full recovery!
    let stream_txs = [
        mk_tx_events(1, 1, 8 * 1024, 100),
        mk_tx_events(2, 2, 8 * 1024, 10_000),
        mk_tx_events(3, 3, 48 * 1024, 20_000),
        mk_tx_events(4, 4, 48 * 1024, 80_000),
        mk_tx_events(5, 5, 16 * 1024, 140_000),
    ];

    let baseline_tracker = &mut TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-recover".into(),
        sub.clone(),
        BatchPolicy::default(),
        "mysql-bin.000001".into(),
    )
    .unwrap();
    for tx in &stream_txs {
        for ev in tx {
            baseline_tracker.push_event(ev.clone()).unwrap();
        }
    }
    baseline_tracker.finish_eof().unwrap();
    let mut baseline_css = Vec::new();
    while let Some(cs) = baseline_tracker.pop_ready() {
        baseline_css.push(cs);
    }
    let baseline_flat = flatten_changesets(&baseline_css);
    assert_eq!(baseline_flat.len(), 5);

    let budget_policy = BatchPolicy {
        target_rows: 1000,
        target_bytes: 1024 * 1024,
        target_transactions: 2,
        linger_ms: 100,
        max_event_bytes: 64 * 1024 * 1024,
        max_builder_bytes: 96 * 1024,
    };
    let mut tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-recover".into(),
        sub.clone(),
        budget_policy,
        "mysql-bin.000001".into(),
    )
    .unwrap();

    let mut emitted_prefix = Vec::new();
    let mut hit_budget_exceeded = false;
    'outer: for tx in &stream_txs {
        for ev in tx {
            match tracker.push_event(ev.clone()) {
                Ok(()) => {
                    while let Some(cs) = tracker.pop_ready() {
                        emitted_prefix.push(cs);
                    }
                }
                Err(BinarrowError::BatchBudgetExceeded(msg)) => {
                    assert!(
                        msg.contains("target_transactions=1"),
                        "unexpected msg: {msg}"
                    );
                    assert_eq!(tracker.committed_tx_count(), 0);
                    hit_budget_exceeded = true;
                    break 'outer;
                }
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
    }
    assert!(hit_budget_exceeded);
    assert_eq!(emitted_prefix.len(), 1); // ChangeSet 0 (Tx1 + Tx2) already emitted!

    let tok = TokenV1::decode_and_verify(
        &emitted_prefix[0].next_checkpoint,
        FIXTURE_UUID,
        "b10-recover",
        &sub.hash_v1(),
    )
    .unwrap();
    assert_eq!(tok.next_position, stream_txs[1][3].end_position());

    let mut recovery_tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-recover".into(),
        sub.clone(),
        BatchPolicy {
            target_transactions: 1,
            ..budget_policy
        },
        tok.filename,
    )
    .unwrap();
    for tx in &stream_txs[2..] {
        for ev in tx {
            recovery_tracker.push_event(ev.clone()).unwrap();
        }
    }
    recovery_tracker.finish_eof().unwrap();
    let mut suffix_css = Vec::new();
    while let Some(cs) = recovery_tracker.pop_ready() {
        suffix_css.push(cs);
    }

    let mut combined = flatten_changesets(&emitted_prefix);
    combined.extend(flatten_changesets(&suffix_css));
    assert_eq!(combined, baseline_flat);
}

#[test]
fn b10_budget_catches_wide_all_null_amplification_and_allows_large_single_blob() {
    // 1. Wide nullable table (`shop.all_types`: id BIGINT + 12 nullable columns):
    // 20,000 all-NULL rows (~200 KiB wire event) expands past max_builder_bytes=2 MiB due to
    // Arrow child columns + before/after placeholders -> caught as TransactionTooLarge BEFORE alloc.
    let (_, tmap_all) = harvest_first_table_map("mysql80", "mysql-bin.000003", "all_types");
    let tmap_all = patch_table_id(&tmap_all, 202);
    let mut rows_null = Vec::with_capacity(16 + 20_000 * 10);
    rows_null.extend_from_slice(&202u64.to_le_bytes()[0..6]);
    rows_null.extend_from_slice(&1u16.to_le_bytes()); // STMT_END_F
    rows_null.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len
    rows_null.push(13); // 13 columns
    rows_null.extend_from_slice(&[0xff, 0x1f]); // all 13 columns present
    for id in 1u64..=20_000 {
        // col 0 (`id`) NOT null (bit 0 = 0), cols 1..=12 NULL (bits 1..=12 set) -> 0xfe, 0x1f
        rows_null.extend_from_slice(&[0xfe, 0x1f]);
        rows_null.extend_from_slice(&id.to_le_bytes());
    }

    let sub_null = Subscription::new(BTreeMap::from([(
        "shop.all_types".to_owned(),
        ColumnSelection::All,
    )]))
    .unwrap();
    let mut t_null = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-null".into(),
        sub_null,
        BatchPolicy {
            max_builder_bytes: 2 * 1024 * 1024,
            ..BatchPolicy::default()
        },
        "mysql-bin.000001".into(),
    )
    .unwrap();
    t_null
        .push_event(build_query_event("shop", "BEGIN", 100, 8))
        .unwrap();
    t_null
        .push_event(build_verified_event(
            event_type::TABLE_MAP_EVENT,
            1_700_000_000,
            1,
            200,
            0,
            &tmap_all,
        ))
        .unwrap();
    let null_err = t_null
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            200_500,
            0,
            &rows_null,
        ))
        .unwrap_err();
    assert!(matches!(null_err, BinarrowError::TransactionTooLarge(_)));

    // 2. Single 17 MiB LONGBLOB row (using MYSQL_TYPE_BLOB meta[0]=4) fits comfortably under
    // default max_builder_bytes (256 MiB) and must NOT trigger false TransactionTooLarge.
    let (_, mut tmap_blob) = harvest_first_table_map("mysql80", "mysql-bin.000002", "items_basic");
    // In items_basic TABLE_MAP payload, column_meta_def is [len=1, meta0=2]. Replace meta0=2 with 4 (LONGBLOB).
    let idx = tmap_blob
        .windows(3)
        .position(|w| w == [0x01, 0x02, 0x06]) // meta_len=1, blob_len_bytes=2, followed by null_bitmap 0b110=0x06? Verify via parse_table_map!
        .or_else(|| tmap_blob.windows(2).position(|w| w == [0x01, 0x02]))
        .expect("items_basic BLOB metadata [len=1, 2]");
    tmap_blob[idx + 1] = 4;
    let parsed_blob_map = binarrow_core::parse_table_map(&tmap_blob).unwrap();
    assert_eq!(parsed_blob_map.columns[1].meta[0], 4);

    let sub_blob = Subscription::new(BTreeMap::from([(
        "shop.items_basic".to_owned(),
        ColumnSelection::All,
    )]))
    .unwrap();
    let big_blob = vec![0xabu8; 17 * 1024 * 1024];
    let big_rows = build_items_basic_write_rows(parsed_blob_map.table_id, 4, 42, &big_blob, 7);

    let mut t_big = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-17m".into(),
        sub_blob,
        BatchPolicy::default(),
        "mysql-bin.000001".into(),
    )
    .unwrap();
    t_big
        .push_event(build_query_event("shop", "BEGIN", 100, 8))
        .unwrap();
    t_big
        .push_event(build_verified_event(
            event_type::TABLE_MAP_EVENT,
            1_700_000_000,
            1,
            200,
            0,
            &tmap_blob,
        ))
        .unwrap();
    t_big
        .push_event(build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            18_000_000,
            0,
            &big_rows,
        ))
        .unwrap();
    t_big.push_event(build_xid_event(9, 18_000_040)).unwrap();
    t_big.finish_eof().unwrap();
    let cs = t_big
        .pop_ready()
        .expect("17 MiB LONGBLOB ChangeSet emitted");
    let flat = flatten_changesets(&[cs]);
    assert_eq!(flat.len(), 1);
    let LogicalItem::Tx { rows, .. } = &flat[0] else {
        panic!("expected Tx");
    };
    assert_eq!(rows.len(), 1);
    let after = rows[0].5.as_ref().unwrap();
    assert_eq!(after[1].1, common::NormVal::Bytes(big_blob));
}

#[test]
fn b10_incremental_tx_staging_blocks_oversized_rollback_and_drops_ignored_tables() {
    let (_, tmap_items) = harvest_first_table_map("mysql80", "mysql-bin.000002", "items_basic");
    let tmap_sub = patch_table_id(&tmap_items, 301);
    let tmap_ign = patch_table_id(&tmap_items, 302);

    // 1. Bounded incremental staging catches 4 x 20 KiB events BEFORE XID/ROLLBACK when cap is 64 KiB.
    let sub = Subscription::new([("shop.items_basic", ColumnSelection::All)]).unwrap();
    let policy = BatchPolicy {
        max_event_bytes: 32 * 1024,
        max_builder_bytes: 64 * 1024,
        ..BatchPolicy::default()
    };
    let mut tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-h2".into(),
        sub,
        policy,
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

    let chunk = vec![0x5a; 20 * 1024];
    let mut hit_err = None;
    for i in 0..4u32 {
        let rows = build_items_basic_write_rows(301, 2, i + 1, &chunk, 1);
        let ev = build_verified_event(
            event_type::WRITE_ROWS_EVENT_V2,
            1_700_000_000,
            1,
            1000 + i * 21_000,
            0,
            &rows,
        );
        if let Err(err) = tracker.push_event(ev) {
            hit_err = Some((i, err));
            break;
        }
    }
    let (failed_at, err) = hit_err.expect("must abort mid-transaction before XID/ROLLBACK");
    assert!(failed_at <= 3);
    assert!(
        matches!(err, BinarrowError::TransactionTooLarge(_)),
        "{err:?}"
    );
    assert!(!tracker.in_transaction());

    // 2. Unsubscribed (ignored) table payloads are discarded immediately after FULL row-image verification.
    let other_sub = Subscription::new([("shop.orders", ColumnSelection::All)]).unwrap();
    let mut ign_tracker = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "b10-h2-ign".into(),
        other_sub,
        policy,
        "mysql-bin.000001".into(),
    )
    .unwrap();
    ign_tracker
        .push_event(build_query_event("shop", "BEGIN", 100, 8))
        .unwrap();
    ign_tracker
        .push_event(build_verified_event(
            event_type::TABLE_MAP_EVENT,
            1_700_000_000,
            1,
            200,
            0,
            &tmap_ign,
        ))
        .unwrap();
    for i in 0..20u32 {
        let rows = build_items_basic_write_rows(302, 2, i + 1, &chunk, 1);
        ign_tracker
            .push_event(build_verified_event(
                event_type::WRITE_ROWS_EVENT_V2,
                1_700_000_000,
                1,
                1000 + i * 21_000,
                0,
                &rows,
            ))
            .unwrap();
    }
    ign_tracker.push_event(build_xid_event(1, 500_000)).unwrap();
    ign_tracker.finish_eof().unwrap();
    let cs = ign_tracker
        .pop_ready()
        .expect("empty-progress ChangeSet emitted");
    assert_eq!(cs.transactions.num_rows(), 1);
    assert!(cs.batches.is_empty());
}
