mod common;

use std::{
    env, fs,
    io::Cursor,
    panic::{self, AssertUnwindSafe},
    sync::Arc,
    time::{Duration, Instant},
};

use arrow_array::{cast::AsArray, types::UInt64Type};
use binarrow_core::{
    compile_table_action, decode::measure_rows_event_prealloc, decode_rows_into_builder,
    event_type, parse_rows_event, parse_table_map, BatchPolicy, BinarrowError, BoundaryKind,
    ColumnSelection, CoreChangeSet, DecodePlan, Subscription, TableAction, TableBatchBuilder,
    TokenV1, TransactionTracker, VerifiedEvent, BINLOG_HEADER_LEN,
};
use binarrow_mysql::{
    verify_frame_to_event, AsyncBinlogTransport, BinlogFileReader, BUFFER_RESERVE_STEP_BYTES,
    DEFAULT_MAX_EVENT_BYTES,
};
use common::{
    fixture_binlog,
    synth::{
        encode_order_row, fixture_fde_event_bytes, make_query_raw, make_rotate_raw, make_rows_raw,
        make_rows_raw_with_bitmaps, make_table_map_raw, make_xa_prepare_raw, make_xid_raw,
        split_binlog_frames, OrderRowImage, SplitMix64, SynthColSpec,
        EVENT_TYPE_PARTIAL_UPDATE_ROWS, ORDERS_COLS,
    },
    FIXTURE_UUID,
};
use mysql_common::proto::codec::packet_to_chunks;
use tempfile::TempDir;

fn mutate_bytes(rng: &mut SplitMix64, seed: &[u8], max_out: usize) -> Vec<u8> {
    if seed.is_empty() {
        let len = rng.gen_range(64);
        return rng.gen_bytes(len);
    }
    let mut out = seed.to_vec();
    match rng.gen_range(5) {
        0 => {
            let cut = rng.gen_range(out.len());
            out.truncate(cut);
        }
        1 => {
            let flips = 1 + rng.gen_range(8);
            for _ in 0..flips {
                let idx = rng.gen_range(out.len());
                out[idx] ^= (1 + rng.gen_range(255)) as u8;
            }
        }
        2 => {
            let extra_len = 1 + rng.gen_range(64);
            let extra = rng.gen_bytes(extra_len);
            let pos = rng.gen_range(out.len());
            out.splice(pos..pos, extra);
        }
        3 => {
            if out.len() >= 17 {
                let off = if rng.gen_range(2) == 0 { 9 } else { 13 };
                let val: u32 = match rng.gen_range(5) {
                    0 => 0,
                    1 => 18,
                    2 => 19,
                    3 => u32::MAX,
                    _ => rng.next_u64() as u32,
                };
                out[off..off + 4].copy_from_slice(&val.to_le_bytes());
            }
        }
        _ => {
            let a = rng.gen_range(out.len());
            let mut tmp = out[a..].to_vec();
            tmp.truncate(max_out);
            out = tmp;
        }
    }
    out.truncate(max_out);
    out
}

struct CorpusData {
    file_blobs: Vec<Vec<u8>>,
    raw_events: Vec<Vec<u8>>,
    table_maps: Vec<Vec<u8>>,
}

fn harvest_corpus_events() -> CorpusData {
    let mut file_blobs = Vec::new();
    let mut raw_events = Vec::new();
    let mut table_maps = Vec::new();
    for series in ["mysql80", "mysql84"] {
        for name in [
            "mysql-bin.000002",
            "mysql-bin.000003",
            "mysql-bin.000004",
            "mysql-bin.000008",
            "mysql-bin.000009",
        ] {
            let path = fixture_binlog(series, name);
            file_blobs.push(fs::read(&path).unwrap());
            let frames = split_binlog_frames(file_blobs.last().unwrap());
            let mut reader = BinlogFileReader::open(&path, 4, DEFAULT_MAX_EVENT_BYTES).unwrap();
            let mut idx = 0usize;
            while let Ok(Some(ev)) = reader.next_event() {
                if ev.header.event_type == event_type::TABLE_MAP_EVENT {
                    table_maps.push(ev.payload.clone());
                }
                if let Some(raw) = frames.get(idx) {
                    raw_events.push(raw.clone());
                }
                idx += 1;
            }
        }
    }
    CorpusData {
        file_blobs,
        raw_events,
        table_maps,
    }
}

fn fuzz_target1_transport(
    rng: &mut SplitMix64,
    rt: &tokio::runtime::Runtime,
    raw_events: &[Vec<u8>],
    budget: Duration,
) -> u64 {
    let mut iters = 0u64;
    let start = Instant::now();
    while start.elapsed() < budget || iters < 50 {
        let base_ev = &raw_events[rng.gen_range(raw_events.len())];
        let mut mut_ev = mutate_bytes(rng, base_ev, 8192);
        let mut pkt = Vec::with_capacity(1 + mut_ev.len());
        pkt.push(match rng.gen_range(8) {
            0 => 0xfe,
            1 => 0xff,
            2 => 0x77,
            _ => 0x00,
        });
        pkt.append(&mut mut_ev);
        let mut wire = bytes::BytesMut::new();
        let mut s = pkt.as_slice();
        let _ = packet_to_chunks(1, &mut s, &mut wire);
        let wire_mut = if rng.gen_range(4) == 0 {
            mutate_bytes(rng, &wire, 8192)
        } else {
            wire.to_vec()
        };
        let cap = 19 + rng.gen_range(4096);
        let res = panic::catch_unwind(AssertUnwindSafe(|| {
            let mut tr = AsyncBinlogTransport::new(Cursor::new(wire_mut), cap);
            for _ in 0..8 {
                match rt.block_on(tr.next_raw_event()) {
                    Ok(Some(_)) => {}
                    Ok(None) | Err(_) => break,
                }
            }
            assert!(tr.stats().peak_event_buffer_capacity <= cap.max(BUFFER_RESERVE_STEP_BYTES));
        }));
        assert!(res.is_ok(), "Target 1 panic at iter {iters}");
        iters += 1;
    }
    iters
}

fn fuzz_target2_file_reader(rng: &mut SplitMix64, file_blobs: &[Vec<u8>], budget: Duration) -> u64 {
    let tmp = TempDir::new().unwrap();
    let fuzz_file = tmp.path().join("fuzz.bin");
    let mut iters = 0u64;
    let start = Instant::now();
    while start.elapsed() < budget || iters < 50 {
        let base = &file_blobs[rng.gen_range(file_blobs.len())];
        let mut_blob = mutate_bytes(rng, base, 65_536);
        fs::write(&fuzz_file, &mut_blob).unwrap();
        let seek_pos = match rng.gen_range(4) {
            0 => 4,
            1 => rng.gen_range(mut_blob.len() + 16) as u64,
            2 => 0,
            _ => 126,
        };
        let res = panic::catch_unwind(AssertUnwindSafe(|| {
            if let Ok(mut reader) = BinlogFileReader::open(&fuzz_file, seek_pos, 65_536) {
                for _ in 0..256 {
                    match reader.next_event() {
                        Ok(Some(_)) => {}
                        Ok(None) | Err(_) => break,
                    }
                }
            }
        }));
        assert!(res.is_ok(), "Target 2 panic at iter {iters}");
        iters += 1;
    }
    iters
}

fn fuzz_target3_table_map_and_rows(
    rng: &mut SplitMix64,
    corpus: &CorpusData,
    sub_any: &Subscription,
    budget: Duration,
) -> u64 {
    let mut seed_plans: Vec<Arc<DecodePlan>> = Vec::new();
    for tm in &corpus.table_maps {
        if let Ok(s) = parse_table_map(tm) {
            if let Ok(TableAction::Decode(plan)) = compile_table_action(&s, sub_any) {
                seed_plans.push(plan);
            }
        }
    }
    let mut iters = 0u64;
    let start = Instant::now();
    while start.elapsed() < budget || iters < 50 {
        let tm_base = &corpus.table_maps[rng.gen_range(corpus.table_maps.len())];
        let tm_mut = if rng.gen_range(4) == 0 {
            tm_base.clone()
        } else {
            mutate_bytes(rng, tm_base, 4096)
        };
        let ev_bytes = &corpus.raw_events[rng.gen_range(corpus.raw_events.len())];
        let payload_slice = ev_bytes
            .get(BINLOG_HEADER_LEN..ev_bytes.len().saturating_sub(4))
            .unwrap_or(ev_bytes);
        let payload_mut = mutate_bytes(rng, payload_slice, 4096);
        let seed_plan = Arc::clone(&seed_plans[rng.gen_range(seed_plans.len())]);
        let rtype = [
            event_type::WRITE_ROWS_EVENT_V2,
            event_type::UPDATE_ROWS_EVENT_V2,
            event_type::DELETE_ROWS_EVENT_V2,
            EVENT_TYPE_PARTIAL_UPDATE_ROWS,
        ][rng.gen_range(4)];

        let res = panic::catch_unwind(AssertUnwindSafe(|| {
            let active_plan = if let Ok(schema) = parse_table_map(&tm_mut) {
                if let Ok(TableAction::Decode(mut_plan)) = compile_table_action(&schema, sub_any) {
                    mut_plan
                } else {
                    seed_plan
                }
            } else {
                seed_plan
            };
            if rtype == EVENT_TYPE_PARTIAL_UPDATE_ROWS {
                let err = parse_rows_event(rtype, &payload_mut).unwrap_err();
                assert!(matches!(err, BinarrowError::UnsupportedEvent(_)));
                return;
            }
            if let Ok(parsed) = parse_rows_event(rtype, &payload_mut) {
                let _ = measure_rows_event_prealloc(&parsed, &active_plan);
                let mut builder = TableBatchBuilder::new(Arc::clone(&active_plan), 4);
                if decode_rows_into_builder(&parsed, &active_plan, &mut builder).is_ok() {
                    let _ = builder.finish();
                }
            }
        }));
        assert!(res.is_ok(), "Target 3 panic at iter {iters}");
        iters += 1;
    }
    iters
}

fn fuzz_target4_token_v1(rng: &mut SplitMix64, sub_any: &Subscription, budget: Duration) -> u64 {
    let valid_tok = TokenV1 {
        boundary_kind: BoundaryKind::Transaction,
        source_uuid: FIXTURE_UUID.to_vec(),
        log_epoch: "ep".into(),
        subscription_hash: sub_any.hash_v1(),
        filename: "mysql-bin.000004".into(),
        next_position: 512,
    }
    .encode()
    .unwrap();
    let mut iters = 0u64;
    let start = Instant::now();
    while start.elapsed() < budget || iters < 200 {
        let mutated = mutate_bytes(rng, &valid_tok, 1024);
        let res = panic::catch_unwind(AssertUnwindSafe(|| {
            if let Ok(decoded) =
                TokenV1::decode_and_verify(&mutated, FIXTURE_UUID, "ep", &sub_any.hash_v1())
            {
                assert_eq!(mutated, valid_tok);
                assert_eq!(decoded.next_position, 512);
            }
        }));
        assert!(res.is_ok(), "Target 4 panic at iter {iters}");
        iters += 1;
    }
    iters
}

fn assert_changeset_invariants(cs: &CoreChangeSet) {
    if cs.ddl.is_some() {
        assert!(cs.batches.is_empty());
        assert_eq!(cs.transactions.num_rows(), 0);
        assert_eq!(cs.spans.num_rows(), 0);
        return;
    }
    let first_spans = cs.transactions.column(1).as_primitive::<UInt64Type>();
    let span_counts = cs.transactions.column(2).as_primitive::<UInt64Type>();
    let span_bid = cs
        .spans
        .column(1)
        .as_primitive::<arrow_array::types::UInt32Type>();
    let span_off = cs.spans.column(2).as_primitive::<UInt64Type>();
    let span_len = cs.spans.column(3).as_primitive::<UInt64Type>();
    for tx_i in 0..cs.transactions.num_rows() {
        let fs = first_spans.value(tx_i) as usize;
        let sc = span_counts.value(tx_i) as usize;
        assert!(fs + sc <= cs.spans.num_rows());
        for sp_i in fs..fs + sc {
            let bid = span_bid.value(sp_i) as usize;
            let off = span_off.value(sp_i) as usize;
            let len = span_len.value(sp_i) as usize;
            assert!(bid < cs.batches.len());
            assert!(off + len <= cs.batches[bid].data.num_rows());
        }
    }
}

fn build_target5_event_pool() -> (Vec<VerifiedEvent>, Vec<VerifiedEvent>, VerifiedEvent) {
    let fde_raw = fixture_fde_event_bytes();
    let q_begin_raw = make_query_raw(b"shop", b"BEGIN", 4);
    let q_rollback_raw = make_query_raw(b"shop", b"ROLLBACK", 40);
    let q_ddl_raw = make_query_raw(b"shop", b"ALTER TABLE shop.orders COMMENT = 'fz'", 80);
    let rot_raw = make_rotate_raw(4, "mysql-bin.000002", 120);
    let xa_raw = make_xa_prepare_raw(160);
    let tm_raw = make_table_map_raw(200, 42, "shop", "orders", ORDERS_COLS, &[0]);

    let bad_cols = [
        ORDERS_COLS[0],
        SynthColSpec {
            name: "amt",
            col_type: 246, // NEWDECIMAL
            meta: &[10, 2],
            is_unsigned: false,
            nullable: true,
            charset_id: None,
        },
    ];
    let tm_bad_raw = make_table_map_raw(260, 43, "shop", "orders", &bad_cols, &[0]);

    let mut rb = Vec::new();
    encode_order_row(
        &OrderRowImage {
            id: 1,
            tiny_s: Some(-1),
            tiny_u: Some(2),
            med_s: Some(-2),
            med_u: Some(3),
            int_s: Some(-4),
            big_s: Some(-5),
            big_u: Some(6),
            tag: Some("ok".into()),
            tag_wide: Some("wide".into()),
            tiny_blob: Some(b"tb".to_vec()),
            long_blob: Some(b"lb".to_vec()),
        },
        &mut rb,
    );
    let wr_raw = make_rows_raw(
        event_type::WRITE_ROWS_EVENT_V2,
        320,
        42,
        ORDERS_COLS.len(),
        &rb,
    );
    let ur_minimal_raw = make_rows_raw_with_bitmaps(
        event_type::UPDATE_ROWS_EVENT_V2,
        400,
        42,
        ORDERS_COLS.len(),
        &[0x01, 0x00],
        Some(&[0x02, 0x00]),
        &rb,
    );
    let pr_raw = make_rows_raw(
        EVENT_TYPE_PARTIAL_UPDATE_ROWS,
        450,
        42,
        ORDERS_COLS.len(),
        &rb,
    );
    let xid_raw = make_xid_raw(99, 500);

    let decode_raw = |raw: &[u8]| -> VerifiedEvent {
        let start = u64::from(u32::from_le_bytes(raw[13..17].try_into().unwrap()))
            .saturating_sub(raw.len() as u64);
        verify_frame_to_event(start, raw, true).unwrap()
    };

    let mut non_xid_pool = Vec::new();
    for raw in [
        &fde_raw,
        &q_begin_raw,
        &q_rollback_raw,
        &q_ddl_raw,
        &rot_raw,
        &xa_raw,
        &tm_raw,
        &tm_bad_raw,
        &wr_raw,
        &ur_minimal_raw,
        &pr_raw,
    ] {
        non_xid_pool.push(decode_raw(raw));
    }
    let mut full_pool = non_xid_pool.clone();
    let xid_ev = decode_raw(&xid_raw);
    full_pool.push(xid_ev.clone());
    (non_xid_pool, full_pool, xid_ev)
}

fn fuzz_target5_tracker_state_machine(
    rng: &mut SplitMix64,
    sub_any: &Subscription,
    budget: Duration,
) -> u64 {
    let (non_xid_pool, full_pool, _xid_ev) = build_target5_event_pool();
    let mut iters = 0u64;
    let start = Instant::now();
    while start.elapsed() < budget || iters < 50 {
        let xid_free_mode = iters.is_multiple_of(2);
        let pool = if xid_free_mode {
            &non_xid_pool
        } else {
            &full_pool
        };
        let seq_len = 2 + rng.gen_range(9);
        let mut seq = Vec::with_capacity(seq_len);
        for step in 0..seq_len {
            let mut ev = if step == 0 && rng.gen_range(2) == 0 {
                non_xid_pool[1].clone() // start with BEGIN half the time
            } else {
                pool[rng.gen_range(pool.len())].clone()
            };
            if rng.gen_range(4) == 0
                && !(xid_free_mode && ev.header.event_type == event_type::XID_EVENT)
            {
                ev.payload = mutate_bytes(rng, &ev.payload, 2048);
            }
            seq.push(ev);
        }

        let res = panic::catch_unwind(AssertUnwindSafe(|| {
            let mut tr = TransactionTracker::new(
                FIXTURE_UUID.to_vec(),
                "ep".into(),
                sub_any.clone(),
                BatchPolicy {
                    target_transactions: 1,
                    max_builder_bytes: 65_536,
                    ..BatchPolicy::default()
                },
                "mysql-bin.000001".into(),
            )
            .unwrap();
            for ev in &seq {
                if tr.push_event(ev.clone()).is_err() {
                    return;
                }
                while let Some(cs) = tr.pop_ready() {
                    assert_changeset_invariants(&cs);
                    if xid_free_mode {
                        assert!(
                            cs.batches.is_empty(),
                            "uncommitted rows emitted without XID_EVENT"
                        );
                    }
                }
            }
            if tr.finish_eof().is_ok() {
                while let Some(cs) = tr.pop_ready() {
                    assert_changeset_invariants(&cs);
                    if xid_free_mode {
                        assert!(
                            cs.batches.is_empty(),
                            "uncommitted rows emitted on finish_eof without XID_EVENT"
                        );
                    }
                }
            }
        }));
        assert!(res.is_ok(), "Target 5 panic at iter {iters}");
        iters += 1;
    }
    iters
}

fn run_all_fuzz_targets(default_secs: u64) {
    let total_secs: u64 = env::var("BINARROW_FUZZ_SECONDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default_secs)
        .max(1);
    let seed: u64 = env::var("BINARROW_FUZZ_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x5EED_B17F_2026);
    let mut rng = SplitMix64(seed);
    let per_target = Duration::from_secs_f64(total_secs as f64 / 5.0);

    let corpus = harvest_corpus_events();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let sub_any = Subscription::new([
        ("shop.items_basic".to_owned(), ColumnSelection::All),
        ("shop.orders".to_owned(), ColumnSelection::All),
        ("shop.wide100".to_owned(), ColumnSelection::All),
    ])
    .unwrap();

    let it1 = fuzz_target1_transport(&mut rng, &rt, &corpus.raw_events, per_target);
    let it2 = fuzz_target2_file_reader(&mut rng, &corpus.file_blobs, per_target);
    let it3 = fuzz_target3_table_map_and_rows(&mut rng, &corpus, &sub_any, per_target);
    let it4 = fuzz_target4_token_v1(&mut rng, &sub_any, per_target);
    let it5 = fuzz_target5_tracker_state_machine(&mut rng, &sub_any, per_target);

    eprintln!(
        "B17 mutation fuzzing finished ({total_secs}s budget): targets=[{it1}, {it2}, {it3}, {it4}, {it5}] iterations"
    );
}

#[test]
fn b17_offline_mutation_fuzz_all_targets() {
    run_all_fuzz_targets(2);
}

#[test]
#[ignore]
fn b17_nightly_soak_mutation_fuzz() {
    run_all_fuzz_targets(900);
}
