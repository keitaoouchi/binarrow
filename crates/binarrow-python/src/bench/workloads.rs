use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};

use binarrow_core::{
    event_type, BinarrowError, BinlogHeader, ColumnSelection, Subscription, VerifiedEvent,
    BINLOG_CRC32_LEN, BINLOG_HEADER_LEN,
};
use mysql_common::constants::ColumnType;
use sha2::{Digest, Sha256};

#[derive(Clone, Copy)]
enum ColKind {
    U32,
    I32,
    Blob,
    Varchar64,
}

#[derive(Clone, Copy)]
struct ColDef {
    name: &'static str,
    kind: ColKind,
    nullable: bool,
}

pub(super) struct BuiltWorkload {
    pub events: Vec<VerifiedEvent>,
    pub sub_all: Subscription,
    pub projected_cols: Option<(String, Vec<String>)>,
    pub input_bytes: usize,
    pub input_sha256: String,
    pub row_count: usize,
}

fn make_verified_event(ev_type: u8, file_pos: &mut u32, body: &[u8]) -> VerifiedEvent {
    let ev_size = (BINLOG_HEADER_LEN + body.len() + BINLOG_CRC32_LEN) as u32;
    let start_pos = u64::from(*file_pos);
    *file_pos += ev_size;
    let end_pos = *file_pos;

    let mut hdr_bytes = [0u8; BINLOG_HEADER_LEN];
    hdr_bytes[0..4].copy_from_slice(&1_700_000_000u32.to_le_bytes());
    hdr_bytes[4] = ev_type;
    hdr_bytes[5..9].copy_from_slice(&1u32.to_le_bytes());
    hdr_bytes[9..13].copy_from_slice(&ev_size.to_le_bytes());
    hdr_bytes[13..17].copy_from_slice(&end_pos.to_le_bytes());
    VerifiedEvent {
        start_position: start_pos,
        header: BinlogHeader::from_bytes(&hdr_bytes),
        payload: body.to_vec(),
    }
}

fn make_query_ev(db: &str, sql: &str, file_pos: &mut u32) -> VerifiedEvent {
    let mut body = Vec::with_capacity(13 + db.len() + 1 + sql.len());
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.push(db.len() as u8);
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(db.as_bytes());
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    make_verified_event(event_type::QUERY_EVENT, file_pos, &body)
}

fn make_xid_ev(xid: u64, file_pos: &mut u32) -> VerifiedEvent {
    make_verified_event(event_type::XID_EVENT, file_pos, &xid.to_le_bytes())
}

fn push_lenenc(dst: &mut Vec<u8>, v: u64) {
    if v < 251 {
        dst.push(v as u8);
    } else if v < 65536 {
        dst.push(0xfc);
        dst.extend_from_slice(&(v as u16).to_le_bytes());
    } else {
        dst.push(0xfd);
        let b = (v as u32).to_le_bytes();
        dst.extend_from_slice(&b[..3]);
    }
}

fn make_table_map_ev(
    file_pos: &mut u32,
    table_id: u64,
    db: &str,
    table: &str,
    cols: &[ColDef],
    col_names_owned: &[String],
) -> VerifiedEvent {
    let mut body = Vec::with_capacity(256 + cols.len() * 12);
    body.extend_from_slice(&table_id.to_le_bytes()[..6]);
    body.extend_from_slice(&0u16.to_le_bytes());
    body.push(db.len() as u8);
    body.extend_from_slice(db.as_bytes());
    body.push(0);
    body.push(table.len() as u8);
    body.extend_from_slice(table.as_bytes());
    body.push(0);
    push_lenenc(&mut body, cols.len() as u64);

    let mut meta = Vec::new();
    for c in cols {
        match c.kind {
            ColKind::U32 | ColKind::I32 => body.push(ColumnType::MYSQL_TYPE_LONG as u8),
            ColKind::Blob => {
                body.push(ColumnType::MYSQL_TYPE_BLOB as u8);
                meta.push(2);
            }
            ColKind::Varchar64 => {
                body.push(ColumnType::MYSQL_TYPE_VARCHAR as u8);
                // 64 * 4 = 256 byte max -> 2-byte length prefix
                meta.extend_from_slice(&256u16.to_le_bytes());
            }
        }
    }
    push_lenenc(&mut body, meta.len() as u64);
    body.extend_from_slice(&meta);

    let mut null_bmp = vec![0u8; cols.len().div_ceil(8)];
    for (i, c) in cols.iter().enumerate() {
        if c.nullable {
            null_bmp[i / 8] |= 1 << (i % 8);
        }
    }
    body.extend_from_slice(&null_bmp);

    // TLV 1: SIGNEDNESS (MSB-first over numeric columns)
    let numeric: Vec<&ColDef> = cols
        .iter()
        .filter(|c| matches!(c.kind, ColKind::U32 | ColKind::I32))
        .collect();
    if !numeric.is_empty() {
        let mut sbmp = vec![0u8; numeric.len().div_ceil(8)];
        for (ni, c) in numeric.iter().enumerate() {
            if matches!(c.kind, ColKind::U32) {
                sbmp[ni / 8] |= 0x80 >> (ni % 8);
            }
        }
        body.push(1);
        push_lenenc(&mut body, sbmp.len() as u64);
        body.extend_from_slice(&sbmp);
    }

    // TLV 3: COLUMN_CHARSET (63 for BLOB, 255 for utf8mb4 VARCHAR)
    let mut cs_tlv = Vec::new();
    for c in cols {
        match c.kind {
            ColKind::Blob => push_lenenc(&mut cs_tlv, 63),
            ColKind::Varchar64 => push_lenenc(&mut cs_tlv, 255),
            ColKind::U32 | ColKind::I32 => {}
        }
    }
    if !cs_tlv.is_empty() {
        body.push(3);
        push_lenenc(&mut body, cs_tlv.len() as u64);
        body.extend_from_slice(&cs_tlv);
    }

    // TLV 4: COLUMN_NAME
    let mut names_tlv = Vec::new();
    for i in 0..cols.len() {
        let name = if col_names_owned.is_empty() {
            cols[i].name.as_bytes()
        } else {
            col_names_owned[i].as_bytes()
        };
        names_tlv.push(name.len() as u8);
        names_tlv.extend_from_slice(name);
    }
    body.push(4);
    push_lenenc(&mut body, names_tlv.len() as u64);
    body.extend_from_slice(&names_tlv);

    // TLV 8: SIMPLE_PRIMARY_KEY ([0])
    body.push(8);
    push_lenenc(&mut body, 1);
    body.push(0);

    make_verified_event(event_type::TABLE_MAP_EVENT, file_pos, &body)
}

fn make_write_rows_ev(
    file_pos: &mut u32,
    table_id: u64,
    num_cols: usize,
    rows_data: &[u8],
) -> VerifiedEvent {
    let mut body = Vec::with_capacity(16 + rows_data.len());
    body.extend_from_slice(&table_id.to_le_bytes()[..6]);
    body.extend_from_slice(&1u16.to_le_bytes()); // STMT_END_F
    body.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len=2
    push_lenenc(&mut body, num_cols as u64);
    let mut bmp = vec![0u8; num_cols.div_ceil(8)];
    for i in 0..num_cols {
        bmp[i / 8] |= 1 << (i % 8);
    }
    body.extend_from_slice(&bmp);
    body.extend_from_slice(rows_data);
    make_verified_event(event_type::WRITE_ROWS_EVENT_V2, file_pos, &body)
}

fn encode_id_blob_chunk(start_id: u32, count: u32, max_blob: usize, out: &mut Vec<u8>) {
    for off in 0..count {
        let id = start_id + off;
        let is_null = id.is_multiple_of(11);
        out.push(if is_null { 0x02 } else { 0x00 });
        out.extend_from_slice(&id.to_le_bytes());
        if !is_null {
            let len = ((id as usize * 137) % max_blob) + 1;
            out.extend_from_slice(&(len as u16).to_le_bytes());
            let start = out.len();
            out.resize(start + len, ((id & 0xff) as u8) ^ 0x5a);
        }
    }
}

fn encode_w4_chunk(start_id: u32, count: u32, varlen_null: bool, out: &mut Vec<u8>) {
    let bmp_bytes = 100usize.div_ceil(8);
    for off in 0..count {
        let id = start_id + off;
        let row_bmp_start = out.len();
        out.resize(row_bmp_start + bmp_bytes, 0);
        out.extend_from_slice(&id.to_le_bytes());
        for c in 1usize..100usize {
            let is_null = varlen_null && ((id as usize + c).is_multiple_of(11));
            if is_null {
                out[row_bmp_start + c / 8] |= 1 << (c % 8);
                continue;
            }
            if varlen_null && c % 2 == 1 {
                let s = format!("v-{id}-{c}");
                let b = s.as_bytes();
                out.extend_from_slice(&(b.len() as u16).to_le_bytes());
                out.extend_from_slice(b);
            } else {
                let v = (id as i32).wrapping_mul(17).wrapping_add(c as i32);
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
    }
}

fn build_workload(name: &str) -> Result<BuiltWorkload, BinarrowError> {
    let mut pos = 4u32;
    let mut events = Vec::new();
    let mut row_count = 0usize;
    let mut projected_cols = None;
    let sub_all: Subscription;

    let id_blob_cols = [
        ColDef {
            name: "id",
            kind: ColKind::U32,
            nullable: false,
        },
        ColDef {
            name: "payload",
            kind: ColKind::Blob,
            nullable: true,
        },
    ];

    match name {
        "W1" | "W2" => {
            let (tbl, total_rows, max_blob, chunk) = if name == "W1" {
                ("w1", 32_768u32, 32usize, 256u32)
            } else {
                ("w2", 8_192u32, 2_048usize, 64u32)
            };
            sub_all = Subscription::new([(format!("shop.{tbl}"), ColumnSelection::All)])?;
            events.push(make_query_ev("shop", "BEGIN", &mut pos));
            events.push(make_table_map_ev(
                &mut pos,
                1,
                "shop",
                tbl,
                &id_blob_cols,
                &[],
            ));
            let mut id = 1u32;
            while id <= total_rows {
                let n = (total_rows - id + 1).min(chunk);
                let mut rows = Vec::with_capacity(n as usize * (max_blob / 2 + 8));
                encode_id_blob_chunk(id, n, max_blob, &mut rows);
                events.push(make_write_rows_ev(&mut pos, 1, 2, &rows));
                row_count += n as usize;
                id += n;
            }
            events.push(make_xid_ev(1, &mut pos));
        }
        "W3_single" | "W3_individual" => {
            sub_all = Subscription::new([("shop.w3".to_owned(), ColumnSelection::All)])?;
            if name == "W3_single" {
                events.push(make_query_ev("shop", "BEGIN", &mut pos));
                events.push(make_table_map_ev(
                    &mut pos,
                    1,
                    "shop",
                    "w3",
                    &id_blob_cols,
                    &[],
                ));
                let mut rows = Vec::with_capacity(1024 * 32);
                encode_id_blob_chunk(1, 1024, 32, &mut rows);
                events.push(make_write_rows_ev(&mut pos, 1, 2, &rows));
                events.push(make_xid_ev(1, &mut pos));
                row_count = 1024;
            } else {
                for id in 1u32..=1024u32 {
                    events.push(make_query_ev("shop", "BEGIN", &mut pos));
                    events.push(make_table_map_ev(
                        &mut pos,
                        1,
                        "shop",
                        "w3",
                        &id_blob_cols,
                        &[],
                    ));
                    let mut rows = Vec::with_capacity(40);
                    encode_id_blob_chunk(id, 1, 32, &mut rows);
                    events.push(make_write_rows_ev(&mut pos, 1, 2, &rows));
                    events.push(make_xid_ev(u64::from(id), &mut pos));
                }
                row_count = 1024;
            }
        }
        "W4_int" | "W4_varlen" => {
            let varlen_null = name == "W4_varlen";
            let col_names: Vec<String> = (0..100).map(|i| format!("c{i:03}")).collect();
            let col_defs: Vec<ColDef> = (0..100)
                .map(|c| {
                    if c == 0 {
                        ColDef {
                            name: "",
                            kind: ColKind::U32,
                            nullable: false,
                        }
                    } else if varlen_null && c % 2 == 1 {
                        ColDef {
                            name: "",
                            kind: ColKind::Varchar64,
                            nullable: true,
                        }
                    } else {
                        ColDef {
                            name: "",
                            kind: ColKind::I32,
                            nullable: varlen_null,
                        }
                    }
                })
                .collect();
            sub_all = Subscription::new([("shop.w4".to_owned(), ColumnSelection::All)])?;
            projected_cols = Some(("shop.w4".to_owned(), vec!["c000".into(), "c099".into()]));
            events.push(make_query_ev("shop", "BEGIN", &mut pos));
            events.push(make_table_map_ev(
                &mut pos, 1, "shop", "w4", &col_defs, &col_names,
            ));
            let total_rows = 2_048u32;
            let chunk = 128u32;
            let mut id = 1u32;
            while id <= total_rows {
                let n = (total_rows - id + 1).min(chunk);
                let mut rows = Vec::with_capacity(n as usize * 700);
                encode_w4_chunk(id, n, varlen_null, &mut rows);
                events.push(make_write_rows_ev(&mut pos, 1, 100, &rows));
                row_count += n as usize;
                id += n;
            }
            events.push(make_xid_ev(1, &mut pos));
        }
        "W5_alternating" | "W5_contiguous" => {
            sub_all = Subscription::new([
                ("shop.t_a".to_owned(), ColumnSelection::All),
                ("shop.t_b".to_owned(), ColumnSelection::All),
            ])?;
            events.push(make_query_ev("shop", "BEGIN", &mut pos));
            events.push(make_table_map_ev(
                &mut pos,
                1,
                "shop",
                "t_a",
                &id_blob_cols,
                &[],
            ));
            events.push(make_table_map_ev(
                &mut pos,
                2,
                "shop",
                "t_b",
                &id_blob_cols,
                &[],
            ));
            if name == "W5_alternating" {
                for i in 1u32..=1024u32 {
                    let mut ra = Vec::with_capacity(40);
                    encode_id_blob_chunk(i, 1, 32, &mut ra);
                    events.push(make_write_rows_ev(&mut pos, 1, 2, &ra));
                    let mut rb = Vec::with_capacity(40);
                    encode_id_blob_chunk(i, 1, 32, &mut rb);
                    events.push(make_write_rows_ev(&mut pos, 2, 2, &rb));
                }
            } else {
                let mut ra = Vec::with_capacity(1024 * 32);
                encode_id_blob_chunk(1, 1024, 32, &mut ra);
                events.push(make_write_rows_ev(&mut pos, 1, 2, &ra));
                let mut rb = Vec::with_capacity(1024 * 32);
                encode_id_blob_chunk(1, 1024, 32, &mut rb);
                events.push(make_write_rows_ev(&mut pos, 2, 2, &rb));
            }
            row_count = 2048;
            events.push(make_xid_ev(1, &mut pos));
        }
        "W6_all_excluded" => {
            sub_all = Subscription::new([("shop.w1".to_owned(), ColumnSelection::All)])?;
            for chunk_idx in 0u32..40u32 {
                events.push(make_query_ev("shop", "BEGIN", &mut pos));
                events.push(make_table_map_ev(
                    &mut pos,
                    1,
                    "shop",
                    "ignored",
                    &id_blob_cols,
                    &[],
                ));
                let mut rows = Vec::with_capacity(250 * 40);
                encode_id_blob_chunk(chunk_idx * 250 + 1, 250, 32, &mut rows);
                events.push(make_write_rows_ev(&mut pos, 1, 2, &rows));
                events.push(make_xid_ev(u64::from(chunk_idx + 1), &mut pos));
                row_count += 250;
            }
        }
        other => {
            return Err(BinarrowError::SourceError(format!(
                "unknown benchmark workload {other:?}"
            )));
        }
    }

    let mut hasher = Sha256::new();
    let mut input_bytes = 0usize;
    for ev in &events {
        let ev_bytes = BINLOG_HEADER_LEN + ev.payload.len() + BINLOG_CRC32_LEN;
        input_bytes += ev_bytes;
        hasher.update([ev.header.event_type]);
        hasher.update(ev.payload.as_slice());
    }
    let input_sha256 = format!("{:x}", hasher.finalize());

    Ok(BuiltWorkload {
        events,
        sub_all,
        projected_cols,
        input_bytes,
        input_sha256,
        row_count,
    })
}

static WORKLOAD_CACHE: OnceLock<Mutex<HashMap<String, Arc<BuiltWorkload>>>> = OnceLock::new();

pub(super) fn get_or_build_workload(name: &str) -> Result<Arc<BuiltWorkload>, BinarrowError> {
    let cache = WORKLOAD_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(existing) = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(name)
    {
        return Ok(Arc::clone(existing));
    }
    let built = Arc::new(build_workload(name)?);
    cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(name.to_owned(), Arc::clone(&built));
    Ok(built)
}
