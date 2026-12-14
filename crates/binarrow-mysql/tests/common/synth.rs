#![allow(dead_code)]

use std::{
    fs,
    pin::Pin,
    task::{Context, Poll},
};

use binarrow_core::{event_type, BINLOG_FILE_MAGIC, BINLOG_HEADER_LEN};
use tokio::io::{AsyncRead, ReadBuf};

use super::fixture_binlog;

pub const EVENT_TYPE_XA_PREPARE_LOG: u8 = 38;
pub const EVENT_TYPE_PARTIAL_UPDATE_ROWS: u8 = 39;

pub struct SplitMix64(pub u64);

impl SplitMix64 {
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }

    pub fn gen_bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| (self.next_u64() & 0xff) as u8).collect()
    }
}

pub fn fixture_fde_event_bytes() -> Vec<u8> {
    let raw = fs::read(fixture_binlog("mysql80", "mysql-bin.000002")).expect("read fde fixture");
    let size = u32::from_le_bytes(raw[4 + 9..4 + 13].try_into().unwrap()) as usize;
    raw[4..4 + size].to_vec()
}

pub fn make_raw_binlog_event(ev_type: u8, log_pos: u32, body: &[u8]) -> Vec<u8> {
    let ev_size = (BINLOG_HEADER_LEN + body.len() + 4) as u32;
    let mut raw = Vec::with_capacity(ev_size as usize);
    raw.extend_from_slice(&1_700_000_000u32.to_le_bytes());
    raw.push(ev_type);
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.extend_from_slice(&ev_size.to_le_bytes());
    raw.extend_from_slice(&log_pos.to_le_bytes());
    raw.extend_from_slice(&0u16.to_le_bytes());
    raw.extend_from_slice(body);
    let crc = crc32fast::hash(&raw);
    raw.extend_from_slice(&crc.to_le_bytes());
    raw
}

pub fn make_query_raw(db: &[u8], sql: &[u8], file_pos: u32) -> Vec<u8> {
    let body_len = 13 + db.len() + 1 + sql.len();
    let total = BINLOG_HEADER_LEN + body_len + 4;
    let mut body = Vec::with_capacity(body_len);
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.push(db.len() as u8);
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(db);
    body.push(0);
    body.extend_from_slice(sql);
    make_raw_binlog_event(event_type::QUERY_EVENT, file_pos + total as u32, &body)
}

pub fn make_xid_raw(xid: u64, file_pos: u32) -> Vec<u8> {
    let total = BINLOG_HEADER_LEN + 8 + 4;
    make_raw_binlog_event(
        event_type::XID_EVENT,
        file_pos + total as u32,
        &xid.to_le_bytes(),
    )
}

pub fn make_rotate_raw(next_pos: u64, next_file: &str, file_pos: u32) -> Vec<u8> {
    let mut body = Vec::with_capacity(8 + next_file.len());
    body.extend_from_slice(&next_pos.to_le_bytes());
    body.extend_from_slice(next_file.as_bytes());
    let total = BINLOG_HEADER_LEN + body.len() + 4;
    make_raw_binlog_event(event_type::ROTATE_EVENT, file_pos + total as u32, &body)
}

pub fn make_xa_prepare_raw(file_pos: u32) -> Vec<u8> {
    // Wire payload: one_phase (1B) + formatID (4B) + gtrid_len (4B) + bqual_len (4B) + data ("gx")
    let mut body = Vec::with_capacity(15);
    body.push(0);
    body.extend_from_slice(&1i32.to_le_bytes());
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(b"gx");
    let total = BINLOG_HEADER_LEN + body.len() + 4;
    make_raw_binlog_event(EVENT_TYPE_XA_PREPARE_LOG, file_pos + total as u32, &body)
}

pub fn push_lenenc(dst: &mut Vec<u8>, v: u64) {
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

#[derive(Clone, Copy)]
pub struct SynthColSpec {
    pub name: &'static str,
    pub col_type: u8,
    pub meta: &'static [u8],
    pub is_unsigned: bool,
    pub nullable: bool,
    pub charset_id: Option<u16>,
}

/// Covers TINYINT(S/U), MEDIUMINT(S/U), INT(S/U), BIGINT(S/U), VARCHAR(<256 and >=256 utf8mb4), TINYBLOB, LONGBLOB.
pub const ORDERS_COLS: &[SynthColSpec] = &[
    SynthColSpec {
        name: "id",
        col_type: 3, // MYSQL_TYPE_LONG
        meta: &[],
        is_unsigned: true,
        nullable: false,
        charset_id: None,
    },
    SynthColSpec {
        name: "tiny_s",
        col_type: 1, // MYSQL_TYPE_TINY
        meta: &[],
        is_unsigned: false,
        nullable: true,
        charset_id: None,
    },
    SynthColSpec {
        name: "tiny_u",
        col_type: 1, // MYSQL_TYPE_TINY
        meta: &[],
        is_unsigned: true,
        nullable: true,
        charset_id: None,
    },
    SynthColSpec {
        name: "med_s",
        col_type: 9, // MYSQL_TYPE_INT24
        meta: &[],
        is_unsigned: false,
        nullable: true,
        charset_id: None,
    },
    SynthColSpec {
        name: "med_u",
        col_type: 9, // MYSQL_TYPE_INT24
        meta: &[],
        is_unsigned: true,
        nullable: true,
        charset_id: None,
    },
    SynthColSpec {
        name: "int_s",
        col_type: 3, // MYSQL_TYPE_LONG
        meta: &[],
        is_unsigned: false,
        nullable: true,
        charset_id: None,
    },
    SynthColSpec {
        name: "big_s",
        col_type: 8, // MYSQL_TYPE_LONGLONG
        meta: &[],
        is_unsigned: false,
        nullable: true,
        charset_id: None,
    },
    SynthColSpec {
        name: "big_u",
        col_type: 8, // MYSQL_TYPE_LONGLONG
        meta: &[],
        is_unsigned: true,
        nullable: true,
        charset_id: None,
    },
    SynthColSpec {
        name: "tag",
        col_type: 15, // MYSQL_TYPE_VARCHAR (max_byte_len 120 < 256 -> 1-byte len)
        meta: &[120, 0],
        is_unsigned: false,
        nullable: true,
        charset_id: Some(255),
    },
    SynthColSpec {
        name: "tag_wide",
        col_type: 15, // MYSQL_TYPE_VARCHAR (max_byte_len 512 >= 256 -> 2-byte len)
        meta: &[0, 2],
        is_unsigned: false,
        nullable: true,
        charset_id: Some(255),
    },
    SynthColSpec {
        name: "tiny_blob",
        col_type: 252, // MYSQL_TYPE_BLOB (len_bytes=1 -> TINYBLOB)
        meta: &[1],
        is_unsigned: false,
        nullable: true,
        charset_id: Some(63),
    },
    SynthColSpec {
        name: "long_blob",
        col_type: 252, // MYSQL_TYPE_BLOB (len_bytes=4 -> LONGBLOB)
        meta: &[4],
        is_unsigned: false,
        nullable: true,
        charset_id: Some(63),
    },
];

/// Covers SMALLINT(S/U), fixed CHAR(utf8mb4), and MEDIUMBLOB (3-byte len).
pub const ITEMS_COLS: &[SynthColSpec] = &[
    SynthColSpec {
        name: "id",
        col_type: 3, // MYSQL_TYPE_LONG
        meta: &[],
        is_unsigned: true,
        nullable: false,
        charset_id: None,
    },
    SynthColSpec {
        name: "small_s",
        col_type: 2, // MYSQL_TYPE_SHORT
        meta: &[],
        is_unsigned: false,
        nullable: true,
        charset_id: None,
    },
    SynthColSpec {
        name: "small_u",
        col_type: 2, // MYSQL_TYPE_SHORT
        meta: &[],
        is_unsigned: true,
        nullable: true,
        charset_id: None,
    },
    SynthColSpec {
        name: "code_ch",
        col_type: 254, // MYSQL_TYPE_STRING (CHAR, max 120 bytes < 256 -> 1-byte len)
        meta: &[0xfe, 120],
        is_unsigned: false,
        nullable: true,
        charset_id: Some(255),
    },
    SynthColSpec {
        name: "med_blob",
        col_type: 252, // MYSQL_TYPE_BLOB (len_bytes=3 -> MEDIUMBLOB)
        meta: &[3],
        is_unsigned: false,
        nullable: true,
        charset_id: Some(63),
    },
];

pub fn make_table_map_raw(
    file_pos: u32,
    table_id: u64,
    db: &str,
    table: &str,
    cols: &[SynthColSpec],
    pk_indices: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&table_id.to_le_bytes()[0..6]);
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
        body.push(c.col_type);
        meta.extend_from_slice(c.meta);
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

    let numeric: Vec<&SynthColSpec> = cols
        .iter()
        .filter(|c| matches!(c.col_type, 1 | 2 | 3 | 8 | 9))
        .collect();
    if !numeric.is_empty() {
        let mut sbmp = vec![0u8; numeric.len().div_ceil(8)];
        for (ni, c) in numeric.iter().enumerate() {
            if c.is_unsigned {
                sbmp[ni / 8] |= 0x80 >> (ni % 8);
            }
        }
        body.push(1);
        push_lenenc(&mut body, sbmp.len() as u64);
        body.extend_from_slice(&sbmp);
    }

    let charset_cols: Vec<u16> = cols.iter().filter_map(|c| c.charset_id).collect();
    if !charset_cols.is_empty() {
        let mut cs_tlv = Vec::new();
        for cs in charset_cols {
            push_lenenc(&mut cs_tlv, u64::from(cs));
        }
        body.push(3);
        push_lenenc(&mut body, cs_tlv.len() as u64);
        body.extend_from_slice(&cs_tlv);
    }

    let mut names_tlv = Vec::new();
    for c in cols {
        names_tlv.push(c.name.len() as u8);
        names_tlv.extend_from_slice(c.name.as_bytes());
    }
    body.push(4);
    push_lenenc(&mut body, names_tlv.len() as u64);
    body.extend_from_slice(&names_tlv);

    body.push(8);
    push_lenenc(&mut body, pk_indices.len() as u64);
    body.extend_from_slice(pk_indices);

    let total = BINLOG_HEADER_LEN + body.len() + 4;
    make_raw_binlog_event(event_type::TABLE_MAP_EVENT, file_pos + total as u32, &body)
}

#[derive(Debug, Clone)]
pub struct OrderRowImage {
    pub id: u32,
    pub tiny_s: Option<i8>,
    pub tiny_u: Option<u8>,
    pub med_s: Option<i32>,
    pub med_u: Option<u32>,
    pub int_s: Option<i32>,
    pub big_s: Option<i64>,
    pub big_u: Option<u64>,
    pub tag: Option<String>,
    pub tag_wide: Option<String>,
    pub tiny_blob: Option<Vec<u8>>,
    pub long_blob: Option<Vec<u8>>,
}

pub fn encode_order_row(row: &OrderRowImage, out: &mut Vec<u8>) {
    let mut null_bmp = [0u8; 2];
    let nulls = [
        false,
        row.tiny_s.is_none(),
        row.tiny_u.is_none(),
        row.med_s.is_none(),
        row.med_u.is_none(),
        row.int_s.is_none(),
        row.big_s.is_none(),
        row.big_u.is_none(),
        row.tag.is_none(),
        row.tag_wide.is_none(),
        row.tiny_blob.is_none(),
        row.long_blob.is_none(),
    ];
    for (i, is_null) in nulls.iter().enumerate() {
        if *is_null {
            null_bmp[i / 8] |= 1 << (i % 8);
        }
    }
    out.extend_from_slice(&null_bmp);
    out.extend_from_slice(&row.id.to_le_bytes());
    if let Some(v) = row.tiny_s {
        out.push(v as u8);
    }
    if let Some(v) = row.tiny_u {
        out.push(v);
    }
    if let Some(v) = row.med_s {
        out.extend_from_slice(&v.to_le_bytes()[0..3]);
    }
    if let Some(v) = row.med_u {
        out.extend_from_slice(&v.to_le_bytes()[0..3]);
    }
    if let Some(v) = row.int_s {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(v) = row.big_s {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(v) = row.big_u {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(s) = &row.tag {
        let sb = s.as_bytes();
        out.push(sb.len() as u8);
        out.extend_from_slice(sb);
    }
    if let Some(s) = &row.tag_wide {
        let sb = s.as_bytes();
        out.extend_from_slice(&(sb.len() as u16).to_le_bytes());
        out.extend_from_slice(sb);
    }
    if let Some(b) = &row.tiny_blob {
        out.push(b.len() as u8);
        out.extend_from_slice(b);
    }
    if let Some(b) = &row.long_blob {
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(b);
    }
}

pub fn encode_item_row(
    id: u32,
    small_s: Option<i16>,
    small_u: Option<u16>,
    code_ch: Option<&str>,
    med_blob: Option<&[u8]>,
    out: &mut Vec<u8>,
) {
    let mut null_bmp = 0u8;
    if small_s.is_none() {
        null_bmp |= 1 << 1;
    }
    if small_u.is_none() {
        null_bmp |= 1 << 2;
    }
    if code_ch.is_none() {
        null_bmp |= 1 << 3;
    }
    if med_blob.is_none() {
        null_bmp |= 1 << 4;
    }
    out.push(null_bmp);
    out.extend_from_slice(&id.to_le_bytes());
    if let Some(v) = small_s {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(v) = small_u {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(s) = code_ch {
        let sb = s.as_bytes();
        out.push(sb.len() as u8);
        out.extend_from_slice(sb);
    }
    if let Some(b) = med_blob {
        out.extend_from_slice(&(b.len() as u32).to_le_bytes()[0..3]);
        out.extend_from_slice(b);
    }
}

pub fn make_rows_raw_with_bitmaps(
    ev_type: u8,
    file_pos: u32,
    table_id: u64,
    num_cols: usize,
    before_bmp: &[u8],
    after_bmp_opt: Option<&[u8]>,
    rows_bytes: &[u8],
) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + rows_bytes.len());
    body.extend_from_slice(&table_id.to_le_bytes()[0..6]);
    body.extend_from_slice(&1u16.to_le_bytes()); // STMT_END_F
    body.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len=2
    push_lenenc(&mut body, num_cols as u64);
    body.extend_from_slice(before_bmp);
    if let Some(after_bmp) = after_bmp_opt {
        body.extend_from_slice(after_bmp);
    }
    body.extend_from_slice(rows_bytes);
    let total = BINLOG_HEADER_LEN + body.len() + 4;
    make_raw_binlog_event(ev_type, file_pos + total as u32, &body)
}

pub fn make_rows_raw(
    ev_type: u8,
    file_pos: u32,
    table_id: u64,
    num_cols: usize,
    rows_bytes: &[u8],
) -> Vec<u8> {
    let mut all_bmp = vec![0u8; num_cols.div_ceil(8)];
    for i in 0..num_cols {
        all_bmp[i / 8] |= 1 << (i % 8);
    }
    let after_bmp = if ev_type == event_type::UPDATE_ROWS_EVENT_V2 {
        Some(all_bmp.as_slice())
    } else {
        None
    };
    make_rows_raw_with_bitmaps(
        ev_type, file_pos, table_id, num_cols, &all_bmp, after_bmp, rows_bytes,
    )
}

pub struct SynthStreamState {
    pub cur_file_num: u32,
    pub fde: Vec<u8>,
    pub files: Vec<(String, Vec<u8>)>,
    pub buf: Vec<u8>,
    pub pos: u32,
    pub xid_seq: u64,
    pub tid_seq: u64,
}

impl SynthStreamState {
    pub fn new(fde: Vec<u8>) -> Self {
        let mut buf = BINLOG_FILE_MAGIC.to_vec();
        buf.extend_from_slice(&fde);
        let pos = buf.len() as u32;
        Self {
            cur_file_num: 1,
            fde,
            files: Vec::new(),
            buf,
            pos,
            xid_seq: 100,
            tid_seq: 20,
        }
    }

    pub fn append_tx(
        &mut self,
        db: &str,
        table: &str,
        cols: &[SynthColSpec],
        rows_ev_type: u8,
        rows_data: &[u8],
        commit: bool,
    ) {
        let table_id = self.tid_seq;
        self.tid_seq += 1;

        let q = make_query_raw(db.as_bytes(), b"BEGIN", self.pos);
        self.pos += q.len() as u32;
        self.buf.extend_from_slice(&q);

        let tm = make_table_map_raw(self.pos, table_id, db, table, cols, &[0]);
        self.pos += tm.len() as u32;
        self.buf.extend_from_slice(&tm);

        let re = make_rows_raw(rows_ev_type, self.pos, table_id, cols.len(), rows_data);
        self.pos += re.len() as u32;
        self.buf.extend_from_slice(&re);

        if commit {
            self.xid_seq += 1;
            let xid = make_xid_raw(self.xid_seq, self.pos);
            self.pos += xid.len() as u32;
            self.buf.extend_from_slice(&xid);
        } else {
            let rb = make_query_raw(db.as_bytes(), b"ROLLBACK", self.pos);
            self.pos += rb.len() as u32;
            self.buf.extend_from_slice(&rb);
        }
    }

    pub fn append_ddl(&mut self, db: &str, sql: &str) {
        let q = make_query_raw(db.as_bytes(), sql.as_bytes(), self.pos);
        self.pos += q.len() as u32;
        self.buf.extend_from_slice(&q);
    }

    pub fn rotate(&mut self) {
        self.cur_file_num += 1;
        let next_name = format!("mysql-bin.{:06}", self.cur_file_num);
        let rot = make_rotate_raw(4, &next_name, self.pos);
        self.buf.extend_from_slice(&rot);
        let prev = std::mem::replace(&mut self.buf, BINLOG_FILE_MAGIC.to_vec());
        self.files
            .push((format!("mysql-bin.{:06}", self.cur_file_num - 1), prev));
        self.buf.extend_from_slice(&self.fde);
        self.pos = self.buf.len() as u32;
    }

    pub fn finish(mut self) -> Vec<(String, Vec<u8>)> {
        self.files
            .push((format!("mysql-bin.{:06}", self.cur_file_num), self.buf));
        self.files
    }
}

pub fn split_binlog_frames(file_bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    let mut off = BINLOG_FILE_MAGIC.len();
    while off + BINLOG_HEADER_LEN <= file_bytes.len() {
        let size = u32::from_le_bytes(file_bytes[off + 9..off + 13].try_into().unwrap()) as usize;
        frames.push(file_bytes[off..off + size].to_vec());
        off += size;
    }
    assert_eq!(off, file_bytes.len());
    frames
}

pub struct ChunkedAsyncReader {
    pub data: Vec<u8>,
    pub pos: usize,
    pub chunks: Vec<usize>,
    pub chunk_idx: usize,
    pub pending_budget: usize,
}

impl AsyncRead for ChunkedAsyncReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.pending_budget > 0 && self.pos < self.data.len() && self.chunk_idx % 7 == 3 {
            self.pending_budget -= 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if self.pos >= self.data.len() {
            return Poll::Ready(Ok(()));
        }
        let step = self.chunks[self.chunk_idx % self.chunks.len()].max(1);
        self.chunk_idx += 1;
        let end = (self.pos + step)
            .min(self.data.len())
            .min(self.pos + buf.remaining());
        buf.put_slice(&self.data[self.pos..end]);
        self.pos = end;
        Poll::Ready(Ok(()))
    }
}
