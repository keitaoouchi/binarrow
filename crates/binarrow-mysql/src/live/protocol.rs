use std::path::Path;

use binarrow_core::{decode_lenenc_u64, BinarrowError};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{
    dsn::ParsedDsn,
    tls::{upgrade_tls_stream, MyStream},
};
use crate::{
    transport::{MYSQL_MAX_PACKET_LEN, MYSQL_PACKET_HEADER_LEN},
    wire::{mysql_err_to_control, PACKET_AUTH_MORE, PACKET_EOF, PACKET_ERR, PACKET_OK},
};

const CONTROL_MAX_PACKET_BYTES: usize = 1024 * 1024;
const CONTROL_MAX_RESULT_COLUMNS: usize = 256;
const CONTROL_MAX_RESULT_ROWS: usize = 100_000;
const MAX_AUTH_SWITCHES: usize = 2;

const CLIENT_LONG_PASSWORD: u32 = 1 << 0;
const CLIENT_LONG_FLAG: u32 = 1 << 2;
const CLIENT_PROTOCOL_41: u32 = 1 << 9;
pub(crate) const CLIENT_SSL: u32 = 1 << 11;
const CLIENT_TRANSACTIONS: u32 = 1 << 13;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;

const UTF8MB4_DEFAULT_COLLATION_ID: u8 = 45;

pub(crate) struct HandshakeV10 {
    pub(crate) capabilities: u32,
    nonce: [u8; 20],
}

pub(crate) struct ControlConn {
    stream: MyStream,
    seq_id: u8,
}

impl ControlConn {
    pub(crate) fn new(stream: MyStream) -> Self {
        Self { stream, seq_id: 0 }
    }

    pub(crate) fn into_stream(self) -> MyStream {
        self.stream
    }

    pub(crate) async fn read_initial_handshake(&mut self) -> Result<HandshakeV10, BinarrowError> {
        let pkt = self.read_packet().await?;
        if pkt.first() == Some(&PACKET_ERR) {
            return Err(mysql_err_to_control(&pkt[1..]));
        }
        parse_handshake_v10(&pkt)
    }

    pub(crate) async fn upgrade_tls(
        mut self,
        host: &str,
        tls_ca: Option<&Path>,
    ) -> Result<Self, BinarrowError> {
        let ssl_req = encode_ssl_request(client_capabilities(true));
        self.write_packet(&ssl_req).await?;
        self.stream = upgrade_tls_stream(self.stream, host, tls_ca).await?;
        Ok(self)
    }

    pub(crate) async fn authenticate(
        &mut self,
        dsn: &ParsedDsn,
        hs: &HandshakeV10,
        using_tls: bool,
    ) -> Result<(), BinarrowError> {
        let scramble = caching_sha2_scramble(&dsn.password, &hs.nonce);
        let mut pkt = Vec::with_capacity(64 + dsn.user.len() + scramble.len());
        pkt.extend_from_slice(&client_capabilities(using_tls).to_le_bytes());
        pkt.extend_from_slice(&(MYSQL_MAX_PACKET_LEN as u32).to_le_bytes());
        pkt.push(UTF8MB4_DEFAULT_COLLATION_ID);
        pkt.extend_from_slice(&[0u8; 23]);
        pkt.extend_from_slice(dsn.user.as_bytes());
        pkt.push(0);
        let scr_len = u8::try_from(scramble.len())
            .map_err(|_| BinarrowError::SourceError("auth response exceeds 255 bytes".into()))?;
        pkt.push(scr_len);
        pkt.extend_from_slice(&scramble);
        pkt.extend_from_slice(b"caching_sha2_password\0");

        self.write_packet(&pkt).await?;

        let mut switches = 0usize;
        loop {
            let reply = self.read_packet().await?;
            let first = *reply
                .first()
                .ok_or_else(|| BinarrowError::SourceError("empty MySQL auth reply".into()))?;
            match first {
                PACKET_OK => return Ok(()),
                PACKET_ERR => return Err(mysql_err_to_control(&reply[1..])),
                PACKET_EOF => {
                    switches += 1;
                    if switches > MAX_AUTH_SWITCHES {
                        return Err(BinarrowError::SourceError(
                            "too many MySQL AuthSwitchRequest redirections".into(),
                        ));
                    }
                    let rest = &reply[1..];
                    let nul = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                    let plugin = String::from_utf8_lossy(&rest[..nul]);
                    let data = rest.get(nul + 1..).unwrap_or(&[]);
                    if !plugin.eq_ignore_ascii_case("caching_sha2_password") {
                        return Err(BinarrowError::SourceError(format!(
                            "unsupported MySQL authentication plugin {plugin:?}; expected caching_sha2_password"
                        )));
                    }
                    if data.len() < 20 {
                        return Err(BinarrowError::SourceError(
                            "truncated caching_sha2_password auth switch nonce".into(),
                        ));
                    }
                    let mut n20 = [0u8; 20];
                    n20.copy_from_slice(&data[..20]);
                    let resp = caching_sha2_scramble(&dsn.password, &n20);
                    self.write_packet(&resp).await?;
                }
                PACKET_AUTH_MORE => match reply.get(1).copied() {
                    Some(0x03) => {
                        return self
                            .expect_ok_after_auth_more("after caching_sha2 fast auth")
                            .await;
                    }
                    Some(0x04) => {
                        if !using_tls {
                            return Err(BinarrowError::SourceError(
                                "MySQL caching_sha2_password full auth requires TLS".into(),
                            ));
                        }
                        let mut cleartext = Vec::with_capacity(dsn.password.len() + 1);
                        cleartext.extend_from_slice(dsn.password.as_bytes());
                        cleartext.push(0);
                        self.write_packet(&cleartext).await?;
                        return self
                            .expect_ok_after_auth_more("after caching_sha2 full TLS auth")
                            .await;
                    }
                    other => {
                        return Err(BinarrowError::SourceError(format!(
                            "unexpected caching_sha2_password AuthMoreData byte {other:?}"
                        )));
                    }
                },
                other => {
                    return Err(BinarrowError::SourceError(format!(
                        "unexpected auth reply marker 0x{other:02x}"
                    )));
                }
            }
        }
    }

    async fn expect_ok_after_auth_more(&mut self, stage: &str) -> Result<(), BinarrowError> {
        let ok = self.read_packet().await?;
        match ok.first().copied() {
            Some(PACKET_OK) => Ok(()),
            Some(PACKET_ERR) => Err(mysql_err_to_control(&ok[1..])),
            _ => Err(BinarrowError::SourceError(format!(
                "unexpected packet {stage}"
            ))),
        }
    }

    pub(crate) async fn exec_simple_ok(&mut self, sql: &str) -> Result<(), BinarrowError> {
        self.seq_id = 0;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x03); // COM_QUERY
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(&cmd).await?;

        let reply = self.read_packet().await?;
        match reply.first().copied() {
            Some(PACKET_OK) => Ok(()),
            Some(PACKET_ERR) => Err(mysql_err_to_control(&reply[1..])),
            other => Err(BinarrowError::SourceError(format!(
                "unexpected reply marker {other:?} for control query"
            ))),
        }
    }

    pub(crate) async fn exec_query(
        &mut self,
        sql: &str,
    ) -> Result<Vec<Vec<Option<String>>>, BinarrowError> {
        self.seq_id = 0;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x03);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(&cmd).await?;

        let first = self.read_packet().await?;
        match first.first().copied() {
            Some(PACKET_OK) => return Ok(Vec::new()),
            Some(PACKET_ERR) => return Err(mysql_err_to_control(&first[1..])),
            None => {
                return Err(BinarrowError::SourceError(
                    "empty packet in MySQL COM_QUERY resultset".into(),
                ));
            }
            Some(_) => {}
        }

        let (col_count_u64, _) = decode_control_lenenc(&first)?;
        let col_count = usize::try_from(col_count_u64)
            .map_err(|_| BinarrowError::SourceError("resultset column count overflow".into()))?;
        if col_count == 0 || col_count > CONTROL_MAX_RESULT_COLUMNS {
            return Err(BinarrowError::SourceError(format!(
                "MySQL control query returned invalid column count {col_count}"
            )));
        }

        for _ in 0..col_count {
            let col_def = self.read_packet().await?;
            if col_def.first() == Some(&PACKET_ERR) {
                return Err(mysql_err_to_control(&col_def[1..]));
            }
        }
        let eof_cols = self.read_packet().await?;
        if !is_eof_packet(&eof_cols) {
            return Err(BinarrowError::SourceError(
                "expected EOF packet after MySQL column definitions".into(),
            ));
        }

        let mut rows = Vec::new();
        loop {
            let pkt = self.read_packet().await?;
            if pkt.first() == Some(&PACKET_ERR) {
                return Err(mysql_err_to_control(&pkt[1..]));
            }
            if is_eof_packet(&pkt) {
                break;
            }
            if rows.len() >= CONTROL_MAX_RESULT_ROWS {
                return Err(BinarrowError::SourceError(format!(
                    "MySQL control query exceeded {CONTROL_MAX_RESULT_ROWS} rows"
                )));
            }
            let mut cursor = &pkt[..];
            let mut row = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                if cursor.first() == Some(&0xfb) {
                    cursor = &cursor[1..];
                    row.push(None);
                } else {
                    let (len_u64, rest) = decode_control_lenenc(cursor)?;
                    let len = usize::try_from(len_u64).map_err(|_| {
                        BinarrowError::SourceError("row field length overflow".into())
                    })?;
                    if rest.len() < len {
                        return Err(BinarrowError::SourceError(
                            "truncated text resultset cell".into(),
                        ));
                    }
                    let s = std::str::from_utf8(&rest[..len])
                        .map_err(|_| {
                            BinarrowError::SourceError("non-UTF8 preflight column".into())
                        })?
                        .to_owned();
                    cursor = &rest[len..];
                    row.push(Some(s));
                }
            }
            rows.push(row);
        }

        Ok(rows)
    }

    pub(crate) async fn send_register_slave(
        &mut self,
        server_id: u32,
    ) -> Result<(), BinarrowError> {
        self.seq_id = 0;
        let mut cmd = Vec::with_capacity(18);
        cmd.push(0x15); // COM_REGISTER_SLAVE
        cmd.extend_from_slice(&server_id.to_le_bytes());
        cmd.push(0); // hostname len
        cmd.push(0); // user len
        cmd.push(0); // password len
        cmd.extend_from_slice(&0u16.to_le_bytes()); // port
        cmd.extend_from_slice(&0u32.to_le_bytes()); // recovery rank
        cmd.extend_from_slice(&0u32.to_le_bytes()); // master id
        self.write_packet(&cmd).await?;

        let reply = self.read_packet().await?;
        match reply.first().copied() {
            Some(PACKET_OK) => Ok(()),
            Some(PACKET_ERR) => Err(mysql_err_to_control(&reply[1..])),
            other => Err(BinarrowError::SourceError(format!(
                "unexpected reply marker {other:?} for COM_REGISTER_SLAVE"
            ))),
        }
    }

    pub(crate) async fn send_binlog_dump(
        &mut self,
        server_id: u32,
        start_pos: u32,
        filename: &str,
    ) -> Result<(), BinarrowError> {
        self.seq_id = 0;
        let mut cmd = Vec::with_capacity(1 + 4 + 2 + 4 + filename.len());
        cmd.push(0x12); // COM_BINLOG_DUMP
        cmd.extend_from_slice(&start_pos.to_le_bytes());
        cmd.extend_from_slice(&0u16.to_le_bytes()); // flags = 0 (blocking stream)
        cmd.extend_from_slice(&server_id.to_le_bytes());
        cmd.extend_from_slice(filename.as_bytes());
        self.write_packet(&cmd).await
    }

    async fn write_packet(&mut self, payload: &[u8]) -> Result<(), BinarrowError> {
        if payload.len() >= MYSQL_MAX_PACKET_LEN {
            return Err(BinarrowError::SourceError(
                "control packet exceeds 16 MiB MySQL frame limit".into(),
            ));
        }
        let len_bytes = (payload.len() as u32).to_le_bytes();
        let hdr = [len_bytes[0], len_bytes[1], len_bytes[2], self.seq_id];
        self.seq_id = self.seq_id.wrapping_add(1);
        self.stream.write_all(&hdr).await.map_err(|err| {
            BinarrowError::SourceError(format!("MySQL write header error: {err}"))
        })?;
        self.stream.write_all(payload).await.map_err(|err| {
            BinarrowError::SourceError(format!("MySQL write payload error: {err}"))
        })?;
        self.stream
            .flush()
            .await
            .map_err(|err| BinarrowError::SourceError(format!("MySQL flush error: {err}")))?;
        Ok(())
    }

    async fn read_packet(&mut self) -> Result<Vec<u8>, BinarrowError> {
        let mut out = Vec::new();
        loop {
            let mut hdr = [0u8; MYSQL_PACKET_HEADER_LEN];
            self.stream.read_exact(&mut hdr).await.map_err(|err| {
                BinarrowError::SourceError(format!("MySQL read header error: {err}"))
            })?;
            let chunk_len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], 0]) as usize;
            let seq = hdr[3];
            if seq != self.seq_id {
                return Err(BinarrowError::SourceError(format!(
                    "MySQL control packet seq_id mismatch: expected {}, got {seq}",
                    self.seq_id
                )));
            }
            self.seq_id = seq.wrapping_add(1);
            if out.len().saturating_add(chunk_len) > CONTROL_MAX_PACKET_BYTES {
                return Err(BinarrowError::SourceError(format!(
                    "MySQL control packet exceeded {CONTROL_MAX_PACKET_BYTES} bytes"
                )));
            }
            let start = out.len();
            out.resize(start + chunk_len, 0);
            self.stream
                .read_exact(&mut out[start..])
                .await
                .map_err(|err| {
                    BinarrowError::SourceError(format!("MySQL read payload error: {err}"))
                })?;
            if chunk_len < MYSQL_MAX_PACKET_LEN {
                return Ok(out);
            }
        }
    }
}

fn decode_control_lenenc(bytes: &[u8]) -> Result<(u64, &[u8]), BinarrowError> {
    decode_lenenc_u64(bytes)
        .map_err(|err| BinarrowError::SourceError(format!("malformed MySQL control lenenc: {err}")))
}

fn client_capabilities(ssl: bool) -> u32 {
    let mut caps = CLIENT_LONG_PASSWORD
        | CLIENT_LONG_FLAG
        | CLIENT_PROTOCOL_41
        | CLIENT_TRANSACTIONS
        | CLIENT_SECURE_CONNECTION
        | CLIENT_PLUGIN_AUTH;
    if ssl {
        caps |= CLIENT_SSL;
    }
    caps
}

fn encode_ssl_request(caps: u32) -> [u8; 32] {
    let mut buf = [0u8; 32];
    buf[0..4].copy_from_slice(&caps.to_le_bytes());
    buf[4..8].copy_from_slice(&(MYSQL_MAX_PACKET_LEN as u32).to_le_bytes());
    buf[8] = UTF8MB4_DEFAULT_COLLATION_ID;
    buf
}

fn parse_handshake_v10(pkt: &[u8]) -> Result<HandshakeV10, BinarrowError> {
    if pkt.first() != Some(&0x0a) {
        return Err(BinarrowError::SourceError(format!(
            "unsupported MySQL handshake protocol version {:?}",
            pkt.first()
        )));
    }
    let Some(nul) = pkt[1..].iter().position(|&b| b == 0) else {
        return Err(BinarrowError::SourceError(
            "truncated MySQL Initial Handshake server version".into(),
        ));
    };
    let mut pos = 1 + nul + 1 + 4; // skip server_version\0 + connection_id
    if pkt.len() < pos + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10 {
        return Err(BinarrowError::SourceError(
            "truncated MySQL Initial Handshake v10 fixed fields".into(),
        ));
    }
    let mut nonce = [0u8; 20];
    nonce[..8].copy_from_slice(&pkt[pos..pos + 8]);
    pos += 8 + 1; // + filler
    let cap_lo = u16::from_le_bytes([pkt[pos], pkt[pos + 1]]);
    pos += 2 + 1 + 2; // + charset + status_flags
    let cap_hi = u16::from_le_bytes([pkt[pos], pkt[pos + 1]]);
    pos += 2;
    let capabilities = u32::from(cap_lo) | (u32::from(cap_hi) << 16);
    let auth_len = usize::from(pkt[pos]);
    pos += 1 + 10; // + reserved

    let part2_need = auth_len.saturating_sub(8).max(13);
    if pkt.len() < pos + part2_need {
        return Err(BinarrowError::SourceError(
            "truncated MySQL handshake auth-plugin-data part 2".into(),
        ));
    }
    nonce[8..20].copy_from_slice(&pkt[pos..pos + 12]);

    Ok(HandshakeV10 {
        capabilities,
        nonce,
    })
}

fn caching_sha2_scramble(password: &str, nonce: &[u8; 20]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let stage1 = Sha256::digest(password.as_bytes());
    let stage2 = Sha256::digest(stage1);
    let mut h = Sha256::new();
    h.update(stage2);
    h.update(nonce);
    let stage3 = h.finalize();
    stage1
        .iter()
        .zip(stage3.iter())
        .map(|(a, b)| a ^ b)
        .collect()
}

fn is_eof_packet(pkt: &[u8]) -> bool {
    pkt.first() == Some(&PACKET_EOF) && pkt.len() < 9
}

#[cfg(test)]
mod tests {
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    #[tokio::test]
    async fn exec_query_rejects_excessive_column_count() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 64];
            let _ = sock.read(&mut req_buf).await.unwrap();
            // Send 1 packet carrying lenenc(500) = [0xfc, 0xf4, 0x01], seq_id=1.
            let pkt = [3, 0, 0, 1, 0xfc, 0xf4, 0x01];
            sock.write_all(&pkt).await.unwrap();
        });

        let client = TcpStream::connect(addr).await.unwrap();
        let mut conn = ControlConn::new(MyStream::Plain(client));
        let err = conn.exec_query("SELECT 1").await.unwrap_err();
        assert!(matches!(err, BinarrowError::SourceError(_)), "{err:?}");
        server.await.unwrap();
    }
}
