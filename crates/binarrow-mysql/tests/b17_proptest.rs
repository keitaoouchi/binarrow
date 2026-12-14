mod common;

use std::{fs, path::PathBuf, sync::OnceLock};

use binarrow_core::{
    compile_table_action, event_type, parse_table_map, BatchPolicy, BinarrowError, ColumnSelection,
    CoreChangeSet, Subscription, TokenV1, TransactionTracker, VerifiedEvent, BINLOG_FILE_MAGIC,
    BINLOG_HEADER_LEN,
};
use binarrow_mysql::{
    verify_frame_to_event, AsyncBinlogTransport, BinlogFileReader, BUFFER_RESERVE_STEP_BYTES,
    DEFAULT_MAX_EVENT_BYTES,
};
use common::{
    flatten_changesets, run_files_tracker,
    synth::{
        encode_item_row, encode_order_row, fixture_fde_event_bytes, make_query_raw,
        make_raw_binlog_event, make_rows_raw, make_rows_raw_with_bitmaps, make_table_map_raw,
        make_xa_prepare_raw, make_xid_raw, split_binlog_frames, ChunkedAsyncReader, OrderRowImage,
        SynthColSpec, SynthStreamState, EVENT_TYPE_PARTIAL_UPDATE_ROWS, ITEMS_COLS, ORDERS_COLS,
    },
    unpack_changeset, LogicalItem, NormVal, FIXTURE_UUID,
};
use mysql_common::proto::codec::packet_to_chunks;
use proptest::prelude::*;
use tempfile::TempDir;

fn shared_rt() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("build tokio runtime")
    })
}

#[derive(Debug, Clone)]
enum PropOp {
    OrderInsert(OrderRowImage),
    OrderUpdate(OrderRowImage, OrderRowImage),
    ItemDelete {
        id: u32,
        small_s: Option<i16>,
        small_u: Option<u16>,
        code_ch: Option<String>,
        med_blob: Option<Vec<u8>>,
    },
    RollbackTx(OrderRowImage),
    ExcludedOnlyTx(u32),
    ExcludedDdl(String),
    SubscribedDdl(String),
    Rotate,
}

fn order_row_strategy() -> impl Strategy<Value = OrderRowImage> {
    let basic = (
        1u32..100_000u32,
        prop::option::of(any::<i8>()),
        prop::option::of(any::<u8>()),
        prop::option::of(-8_388_608i32..=8_388_607i32),
        prop::option::of(0u32..=16_777_215u32),
        prop::option::of(any::<i32>()),
        prop::option::of(any::<i64>()),
        prop::option::of(any::<u64>()),
    );
    let varlen = (
        prop::option::of(prop::collection::vec(prop::char::any(), 0..24)),
        prop::option::of("[a-zA-Z0-9_ ]{0,310}"),
        prop::option::of(prop::collection::vec(any::<u8>(), 0..48)),
        prop::option::of(prop::collection::vec(any::<u8>(), 0..96)),
    );
    (basic, varlen).prop_map(
        |(
            (id, tiny_s, tiny_u, med_s, med_u, int_s, big_s, big_u),
            (tag_chars, tag_wide, tiny_blob, long_blob),
        )| OrderRowImage {
            id,
            tiny_s,
            tiny_u,
            med_s,
            med_u,
            int_s,
            big_s,
            big_u,
            tag: tag_chars.map(|cs| cs.into_iter().collect()),
            tag_wide,
            tiny_blob,
            long_blob,
        },
    )
}

fn op_strategy() -> impl Strategy<Value = PropOp> {
    prop_oneof![
        4 => order_row_strategy().prop_map(PropOp::OrderInsert),
        2 => (order_row_strategy(), order_row_strategy()).prop_map(|(b, a)| PropOp::OrderUpdate(b, a)),
        2 => (
            1u32..100_000u32,
            prop::option::of(any::<i16>()),
            prop::option::of(any::<u16>()),
            prop::option::of("[A-Z0-9]{0,20}"),
            prop::option::of(prop::collection::vec(any::<u8>(), 0..48)),
        ).prop_map(|(id, small_s, small_u, code_ch, med_blob)| PropOp::ItemDelete {
            id,
            small_s,
            small_u,
            code_ch,
            med_blob,
        }),
        1 => order_row_strategy().prop_map(PropOp::RollbackTx),
        1 => (1u32..10_000u32).prop_map(PropOp::ExcludedOnlyTx),
        1 => "[a-z_]{3,10}".prop_map(|col| PropOp::ExcludedDdl(format!("ALTER TABLE shop.audit ADD COLUMN {col} INT"))),
        1 => "[a-z]{3,10}".prop_map(|c| PropOp::SubscribedDdl(format!("ALTER TABLE shop.orders COMMENT = '{c}'"))),
        1 => Just(PropOp::Rotate),
    ]
}

fn filter_projected_items(
    items: &[LogicalItem],
    orders_keep: &[&str],
    items_keep: &[&str],
) -> Vec<LogicalItem> {
    items
        .iter()
        .map(|it| match it {
            LogicalItem::Ddl { .. } => it.clone(),
            LogicalItem::Tx { tx_key, rows } => {
                let filtered_rows = rows
                    .iter()
                    .map(|(db, tbl, _schema_id, op, before, after)| {
                        let keep = if tbl == "orders" {
                            orders_keep
                        } else {
                            items_keep
                        };
                        let filter_img = |img: &Option<Vec<(String, NormVal)>>| {
                            img.as_ref().map(|cols| {
                                keep.iter()
                                    .map(|name| {
                                        cols.iter()
                                            .find(|(k, _)| k == name)
                                            .cloned()
                                            .expect("col in full image")
                                    })
                                    .collect()
                            })
                        };
                        (
                            db.clone(),
                            tbl.clone(),
                            Vec::new(),
                            *op,
                            filter_img(before),
                            filter_img(after),
                        )
                    })
                    .collect();
                LogicalItem::Tx {
                    tx_key: tx_key.clone(),
                    rows: filtered_rows,
                }
            }
        })
        .collect()
}

fn run_in_memory_tracker(
    events: &[(String, VerifiedEvent)],
    sub: &Subscription,
    policy: BatchPolicy,
) -> Vec<CoreChangeSet> {
    let mut tr = TransactionTracker::new(
        FIXTURE_UUID.to_vec(),
        "prop-ep".into(),
        sub.clone(),
        policy,
        "mysql-bin.000001".into(),
    )
    .unwrap();
    let mut out = Vec::new();
    for (_f, ev) in events {
        tr.push_event(ev.clone()).unwrap();
        while let Some(cs) = tr.pop_ready() {
            out.push(cs);
        }
    }
    tr.finish_eof().unwrap();
    while let Some(cs) = tr.pop_ready() {
        out.push(cs);
    }
    out
}

#[derive(Debug, Clone)]
enum UnsupportedCase {
    MinimalRowImage,
    PartialUpdateRows,
    XaPrepareEvent,
    DmlWithoutBegin,
    UnsupportedCol {
        col_type: u8,
        meta: &'static [u8],
        charset_id: Option<u16>,
        projectable: bool,
    },
}

fn unsupported_case_strategy() -> impl Strategy<Value = UnsupportedCase> {
    prop_oneof![
        Just(UnsupportedCase::MinimalRowImage),
        Just(UnsupportedCase::PartialUpdateRows),
        Just(UnsupportedCase::XaPrepareEvent),
        Just(UnsupportedCase::DmlWithoutBegin),
        Just(UnsupportedCase::UnsupportedCol {
            col_type: 246, // MYSQL_TYPE_NEWDECIMAL
            meta: &[10, 2],
            charset_id: None,
            projectable: false,
        }),
        Just(UnsupportedCase::UnsupportedCol {
            col_type: 18, // MYSQL_TYPE_DATETIME2
            meta: &[0],
            charset_id: None,
            projectable: true,
        }),
        Just(UnsupportedCase::UnsupportedCol {
            col_type: 4, // MYSQL_TYPE_FLOAT
            meta: &[4],
            charset_id: None,
            projectable: true,
        }),
        Just(UnsupportedCase::UnsupportedCol {
            col_type: 245, // MYSQL_TYPE_JSON
            meta: &[4],
            charset_id: None,
            projectable: true,
        }),
        Just(UnsupportedCase::UnsupportedCol {
            col_type: 15, // MYSQL_TYPE_VARCHAR latin1
            meta: &[120, 0],
            charset_id: Some(8),
            projectable: true,
        }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 36,
        failure_persistence: None,
        .. ProptestConfig::default()
    })]

    #[test]
    fn prop_tracker_projection_batch_chunk_and_resume_invariance(
        ops in prop::collection::vec(op_strategy(), 2..10),
        target_tx in 1usize..6,
        target_rows in 1usize..20,
        target_bytes in 64usize..4096,
        proj_idx in prop::collection::vec(0usize..11, 1..5),
        chunks in prop::collection::vec(1usize..128, 1..16),
    ) {
        let fde = fixture_fde_event_bytes();
        let mut st = SynthStreamState::new(fde.clone());

        for op in &ops {
            match op {
                PropOp::OrderInsert(row) => {
                    let mut rows_data = Vec::new();
                    encode_order_row(row, &mut rows_data);
                    st.append_tx(
                        "shop", "orders", ORDERS_COLS, event_type::WRITE_ROWS_EVENT_V2, &rows_data, true,
                    );
                }
                PropOp::OrderUpdate(before, after) => {
                    let mut rows_data = Vec::new();
                    encode_order_row(before, &mut rows_data);
                    encode_order_row(after, &mut rows_data);
                    st.append_tx(
                        "shop", "orders", ORDERS_COLS, event_type::UPDATE_ROWS_EVENT_V2, &rows_data, true,
                    );
                }
                PropOp::ItemDelete { id, small_s, small_u, code_ch, med_blob } => {
                    let mut rows_data = Vec::new();
                    encode_item_row(*id, *small_s, *small_u, code_ch.as_deref(), med_blob.as_deref(), &mut rows_data);
                    st.append_tx(
                        "shop", "items", ITEMS_COLS, event_type::DELETE_ROWS_EVENT_V2, &rows_data, true,
                    );
                }
                PropOp::RollbackTx(row) => {
                    let mut rows_data = Vec::new();
                    encode_order_row(row, &mut rows_data);
                    st.append_tx(
                        "shop", "orders", ORDERS_COLS, event_type::WRITE_ROWS_EVENT_V2, &rows_data, false,
                    );
                }
                PropOp::ExcludedOnlyTx(id) => {
                    let mut rows_data = vec![0u8];
                    rows_data.extend_from_slice(&id.to_le_bytes());
                    st.append_tx(
                        "shop", "audit", &[ORDERS_COLS[0]], event_type::WRITE_ROWS_EVENT_V2, &rows_data, true,
                    );
                }
                PropOp::ExcludedDdl(sql) | PropOp::SubscribedDdl(sql) => {
                    st.append_ddl("shop", sql);
                }
                PropOp::Rotate => {
                    st.rotate();
                }
            }
        }
        let files = st.finish();

        let dir = TempDir::new().unwrap();
        let mut all_events: Vec<(String, VerifiedEvent)> = Vec::new();
        let mut all_raw_frames: Vec<Vec<u8>> = Vec::new();
        let mut wire_bytes = bytes::BytesMut::new();
        let mut seq_id = 1u8;
        let mut file_refs: Vec<(&str, PathBuf)> = Vec::with_capacity(files.len());

        for (fname, fbytes) in &files {
            let p = dir.path().join(fname);
            fs::write(&p, fbytes).unwrap();
            let raw_frames = split_binlog_frames(fbytes);
            for raw_frame in raw_frames {
                let mut pkt_payload = Vec::with_capacity(1 + raw_frame.len());
                pkt_payload.push(0x00);
                pkt_payload.extend_from_slice(&raw_frame);
                let mut slice = pkt_payload.as_slice();
                seq_id = packet_to_chunks(seq_id, &mut slice, &mut wire_bytes);
                all_raw_frames.push(raw_frame);
            }
            let mut reader = BinlogFileReader::open(&p, 4, DEFAULT_MAX_EVENT_BYTES).unwrap();
            while let Some(ev) = reader.next_event().unwrap() {
                all_events.push((fname.clone(), ev));
            }
        }
        for (fname, _) in &files {
            file_refs.push((fname.as_str(), dir.path().join(fname)));
        }

        let eof = [0xfe];
        let mut eof_slice = eof.as_slice();
        let _ = packet_to_chunks(seq_id, &mut eof_slice, &mut wire_bytes);

        let chunked = ChunkedAsyncReader {
            data: wire_bytes.to_vec(),
            pos: 0,
            chunks: chunks.clone(),
            chunk_idx: 0,
            pending_budget: 64,
        };
        let mut transport = AsyncBinlogTransport::new(chunked, DEFAULT_MAX_EVENT_BYTES).with_expected_seq_id(1);
        let mut wire_idx = 0usize;
        while let Some(frame) = shared_rt().block_on(transport.next_raw_event()).unwrap() {
            prop_assert_eq!(&frame.bytes, &all_raw_frames[wire_idx]);
            let verified = verify_frame_to_event(all_events[wire_idx].1.start_position, &frame.bytes, true).unwrap();
            prop_assert_eq!(verified.payload, all_events[wire_idx].1.payload.as_slice());
            wire_idx += 1;
        }
        prop_assert_eq!(wire_idx, all_events.len());

        let sub_all = Subscription::new([
            ("shop.orders".to_owned(), ColumnSelection::All),
            ("shop.items".to_owned(), ColumnSelection::All),
        ]).unwrap();

        let policy_1 = BatchPolicy { target_transactions: 1, ..BatchPolicy::default() };
        let css_1 = run_in_memory_tracker(&all_events, &sub_all, policy_1);

        let policy_gen = BatchPolicy {
            target_transactions: target_tx,
            target_rows,
            target_bytes,
            ..BatchPolicy::default()
        };
        let css_gen = run_in_memory_tracker(&all_events, &sub_all, policy_gen);

        let flat_1 = flatten_changesets(&css_1);
        let flat_gen = flatten_changesets(&css_gen);
        prop_assert_eq!(&flat_1, &flat_gen);

        let opt_names = [
            "tiny_s", "tiny_u", "med_s", "med_u", "int_s", "big_s", "big_u",
            "tag", "tag_wide", "tiny_blob", "long_blob",
        ];
        let mut order_cols: Vec<&str> = vec!["id"];
        for idx in &proj_idx {
            let candidate = opt_names[*idx];
            if !order_cols.contains(&candidate) {
                order_cols.push(candidate);
            }
        }
        let item_cols = vec!["id", "small_s", "small_u", "code_ch", "med_blob"];
        let sub_proj = Subscription::new([
            ("shop.orders".to_owned(), ColumnSelection::Projected(order_cols.iter().map(|s| (*s).to_owned()).collect())),
            ("shop.items".to_owned(), ColumnSelection::Projected(item_cols.iter().map(|s| (*s).to_owned()).collect())),
        ]).unwrap();
        let css_proj = run_in_memory_tracker(&all_events, &sub_proj, policy_gen);
        let flat_proj = filter_projected_items(&flatten_changesets(&css_proj), &order_cols, &item_cols);
        let flat_expected_proj = filter_projected_items(&flat_1, &order_cols, &item_cols);
        prop_assert_eq!(flat_proj, flat_expected_proj);

        // Resume invariance from real disk BinlogFileReader for every emitted TokenV1 checkpoint.
        let mut emitted_prefix_items = 0usize;
        for (cs_idx, cs) in css_gen.iter().enumerate() {
            emitted_prefix_items += unpack_changeset(cs).len();
            let tok = TokenV1::decode_and_verify(
                &cs.next_checkpoint,
                FIXTURE_UUID,
                "prop-ep",
                &sub_all.hash_v1(),
            ).unwrap();
            if cs_idx + 1 < css_gen.len() {
                prop_assert!(
                    all_events.iter().any(|(fname, ev)| {
                        fname == &tok.filename && ev.start_position == tok.next_position
                    }),
                    "non-final checkpoint must align to an event boundary"
                );
            }
            let resumed = run_files_tracker(
                &file_refs,
                &tok.filename,
                tok.next_position,
                &sub_all,
                "prop-ep",
                policy_1,
            ).unwrap();
            let resumed_flat = flatten_changesets(&resumed);
            prop_assert_eq!(resumed_flat, flat_gen[emitted_prefix_items..].to_vec());
        }
    }

    #[test]
    fn prop_frame_decoder_never_exceeds_max_event_bytes(
        event_size in 19usize..16_384,
        max_event_bytes in 19usize..16_384,
        compressed in any::<bool>(),
        chunks in prop::collection::vec(1usize..1024, 1..8),
    ) {
        let ev_type = if compressed {
            40u8
        } else {
            event_type::WRITE_ROWS_EVENT_V2
        };
        let body_len = event_size - BINLOG_HEADER_LEN - 4.min(event_size - BINLOG_HEADER_LEN);
        let body = vec![0xab; body_len];
        let mut adjusted = make_raw_binlog_event(ev_type, (event_size + 4) as u32, &body);
        adjusted.resize(event_size, 0xcd);
        adjusted[9..13].copy_from_slice(&(event_size as u32).to_le_bytes());

        let mut payload = Vec::with_capacity(1 + adjusted.len());
        payload.push(0x00);
        payload.extend_from_slice(&adjusted);
        let mut wire = bytes::BytesMut::new();
        let mut s = payload.as_slice();
        let _ = packet_to_chunks(1, &mut s, &mut wire);

        let reader = ChunkedAsyncReader {
            data: wire.to_vec(),
            pos: 0,
            chunks,
            chunk_idx: 0,
            pending_budget: 32,
        };
        let mut transport = AsyncBinlogTransport::new(reader, max_event_bytes).with_expected_seq_id(1);
        let res = shared_rt().block_on(transport.next_raw_event());
        if compressed || event_size > max_event_bytes {
            prop_assert!(matches!(res, Err(BinarrowError::UnsupportedEvent(_))));
            prop_assert_eq!(transport.stats().peak_event_buffer_capacity, 0);
        } else {
            prop_assert!(res.is_ok());
            let max_reserved = event_size.div_ceil(BUFFER_RESERVE_STEP_BYTES) * BUFFER_RESERVE_STEP_BYTES;
            prop_assert!(transport.stats().peak_event_buffer_capacity <= max_reserved);
        }
    }

    #[test]
    fn prop_unsupported_events_and_types_rejected(case in unsupported_case_strategy()) {
        let fde = fixture_fde_event_bytes();
        let sub_all = Subscription::new([("shop.t04".to_owned(), ColumnSelection::All)]).unwrap();
        let dir = TempDir::new().unwrap();
        let bin_path = dir.path().join("t04.bin");

        let mut f = BINLOG_FILE_MAGIC.to_vec();
        f.extend_from_slice(&fde);
        let mut pos = f.len() as u32;

        let cols = [
            ORDERS_COLS[0],
            SynthColSpec {
                name: "x",
                col_type: 3,
                meta: &[],
                is_unsigned: false,
                nullable: true,
                charset_id: None,
            },
        ];

        match case {
            UnsupportedCase::MinimalRowImage => {
                let q = make_query_raw(b"shop", b"BEGIN", pos);
                pos += q.len() as u32;
                f.extend_from_slice(&q);
                let tm = make_table_map_raw(pos, 1, "shop", "t04", &cols, &[0]);
                pos += tm.len() as u32;
                f.extend_from_slice(&tm);
                let mut rows = vec![0x00];
                rows.extend_from_slice(&1u32.to_le_bytes());
                rows.push(0x00);
                rows.extend_from_slice(&2i32.to_le_bytes());
                let ur = make_rows_raw_with_bitmaps(
                    event_type::UPDATE_ROWS_EVENT_V2, pos, 1, 2, &[0x01], Some(&[0x02]), &rows,
                );
                pos += ur.len() as u32;
                f.extend_from_slice(&ur);
                let xid = make_xid_raw(1, pos);
                f.extend_from_slice(&xid);
                fs::write(&bin_path, &f).unwrap();
                let err = run_files_tracker(&[("t04.bin", bin_path)], "t04.bin", 4, &sub_all, "ep", BatchPolicy::default()).unwrap_err();
                prop_assert!(matches!(err, BinarrowError::UnsupportedEvent(_)), "{err:?}");
            }
            UnsupportedCase::PartialUpdateRows => {
                let q = make_query_raw(b"shop", b"BEGIN", pos);
                pos += q.len() as u32;
                f.extend_from_slice(&q);
                let tm = make_table_map_raw(pos, 1, "shop", "t04", &cols, &[0]);
                pos += tm.len() as u32;
                f.extend_from_slice(&tm);
                let pr = make_rows_raw(EVENT_TYPE_PARTIAL_UPDATE_ROWS, pos, 1, 2, &[0x00]);
                f.extend_from_slice(&pr);
                fs::write(&bin_path, &f).unwrap();
                let err = run_files_tracker(&[("t04.bin", bin_path)], "t04.bin", 4, &sub_all, "ep", BatchPolicy::default()).unwrap_err();
                prop_assert!(matches!(err, BinarrowError::UnsupportedEvent(_)), "{err:?}");
            }
            UnsupportedCase::XaPrepareEvent => {
                let q = make_query_raw(b"shop", b"BEGIN", pos);
                pos += q.len() as u32;
                f.extend_from_slice(&q);
                let xa = make_xa_prepare_raw(pos);
                f.extend_from_slice(&xa);
                fs::write(&bin_path, &f).unwrap();
                let err = run_files_tracker(&[("t04.bin", bin_path)], "t04.bin", 4, &sub_all, "ep", BatchPolicy::default()).unwrap_err();
                prop_assert!(matches!(err, BinarrowError::UnsupportedEvent(_)), "{err:?}");
            }
            UnsupportedCase::DmlWithoutBegin => {
                let tm = make_table_map_raw(pos, 1, "shop", "t04", &cols, &[0]);
                pos += tm.len() as u32;
                f.extend_from_slice(&tm);
                let mut rows = vec![0x00];
                rows.extend_from_slice(&1u32.to_le_bytes());
                rows.extend_from_slice(&2i32.to_le_bytes());
                let wr = make_rows_raw(event_type::WRITE_ROWS_EVENT_V2, pos, 1, 2, &rows);
                f.extend_from_slice(&wr);
                fs::write(&bin_path, &f).unwrap();
                let err = run_files_tracker(&[("t04.bin", bin_path)], "t04.bin", 4, &sub_all, "ep", BatchPolicy::default()).unwrap_err();
                prop_assert!(matches!(err, BinarrowError::InvalidEvent(_)), "{err:?}");
            }
            UnsupportedCase::UnsupportedCol { col_type, meta, charset_id, projectable } => {
                let bad_cols = [
                    ORDERS_COLS[0],
                    SynthColSpec {
                        name: "bad",
                        col_type,
                        meta,
                        is_unsigned: false,
                        nullable: true,
                        charset_id,
                    },
                ];
                let tm_raw = make_table_map_raw(pos, 1, "shop", "t04", &bad_cols, &[0]);
                let tm_ev = verify_frame_to_event(u64::from(pos), &tm_raw, true).unwrap();
                let schema = parse_table_map(&tm_ev.payload).unwrap();
                let err = compile_table_action(&schema, &sub_all).unwrap_err();
                prop_assert!(matches!(err, BinarrowError::UnsupportedEvent(_)), "{err:?}");
                if projectable {
                    let sub_proj = Subscription::new([(
                        "shop.t04".to_owned(),
                        ColumnSelection::Projected(vec!["id".into()]),
                    )]).unwrap();
                    prop_assert!(compile_table_action(&schema, &sub_proj).is_ok());
                }
            }
        }
    }
}
