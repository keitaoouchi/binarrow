//! Live MySQL 8.0 / 8.4 TLS replication client over bounded `AsyncBinlogTransport`.

use std::{
    fmt, fs,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use binflow_core::{
    event_type, BinflowError, FilePosition, Subscription, TokenV1, VerifiedEvent,
    BINLOG_HEADER_LEN, BINLOG_START_POSITION,
};
#[allow(deprecated)]
use rustls::crypto::ring::default_provider;
use rustls::{
    pki_types::{CertificateDer, ServerName},
    ClientConfig, RootCertStore,
};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
    time::timeout,
};
use tokio_rustls::{client::TlsStream, TlsConnector};
use url::Url;

use crate::{
    header::{verify_frame_to_event, FormatDescriptionInfo},
    parse_rotate_event_helper,
    transport::{AsyncBinlogTransport, MYSQL_MAX_PACKET_LEN, MYSQL_PACKET_HEADER_LEN},
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const CONTROL_MAX_PACKET_BYTES: usize = 1024 * 1024;
const HEARTBEAT_PERIOD_NS: u64 = 1_000_000_000;

const CLIENT_LONG_PASSWORD: u32 = 1 << 0;
const CLIENT_LONG_FLAG: u32 = 1 << 2;
const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SSL: u32 = 1 << 11;
const CLIENT_TRANSACTIONS: u32 = 1 << 13;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;

const UTF8MB4_DEFAULT_COLLATION_ID: u8 = 45;
const PACKET_OK: u8 = 0x00;
const PACKET_AUTH_MORE: u8 = 0x01;
const PACKET_EOF: u8 = 0xfe;
const PACKET_ERR: u8 = 0xff;

/// Requested replication start boundary for a live MySQL source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiveStart {
    Initial(FilePosition),
    Resume(Vec<u8>),
}

/// Configuration for connecting to a live MySQL server without leaking credentials in `Debug`.
#[derive(Clone)]
pub struct LiveConfig {
    pub dsn: String,
    pub server_id: u32,
    pub log_epoch: String,
    pub tls_ca: Option<PathBuf>,
    pub max_event_bytes: usize,
}

impl fmt::Debug for LiveConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let endpoint = ParsedDsn::parse(&self.dsn)
            .map(|p| format!("{}:{}", p.host, p.port))
            .unwrap_or_else(|_| "<invalid-dsn>".to_owned());
        f.debug_struct("LiveConfig")
            .field("endpoint", &endpoint)
            .field("server_id", &self.server_id)
            .field("log_epoch", &self.log_epoch)
            .field("tls_ca", &self.tls_ca)
            .field("max_event_bytes", &self.max_event_bytes)
            .finish()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SslMode {
    RequireTls,
    Disabled,
}

struct ParsedDsn {
    host: String,
    port: u16,
    user: String,
    password: String,
    ssl_mode: SslMode,
}

impl ParsedDsn {
    fn parse(raw: &str) -> Result<Self, BinflowError> {
        let url = Url::parse(raw)
            .map_err(|_| BinflowError::SourceError("invalid MySQL DSN syntax".into()))?;
        if url.scheme() != "mysql" {
            return Err(BinflowError::SourceError(format!(
                "unsupported DSN scheme {:?}; expected 'mysql'",
                url.scheme()
            )));
        }
        let raw_host = url
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| BinflowError::SourceError("MySQL DSN missing host".into()))?;
        let host = raw_host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_owned();
        let port = url.port().unwrap_or(3306);
        let user = decode_percent(url.username())?;
        let password = decode_percent(url.password().unwrap_or(""))?;

        let mut ssl_mode = SslMode::RequireTls;
        for (k, v) in url.query_pairs() {
            if k.eq_ignore_ascii_case("ssl-mode") || k.eq_ignore_ascii_case("ssl_mode") {
                if v.eq_ignore_ascii_case("DISABLED") {
                    ssl_mode = SslMode::Disabled;
                } else if v.eq_ignore_ascii_case("REQUIRED")
                    || v.eq_ignore_ascii_case("VERIFY_CA")
                    || v.eq_ignore_ascii_case("VERIFY_IDENTITY")
                {
                    ssl_mode = SslMode::RequireTls;
                } else {
                    return Err(BinflowError::SourceError(format!(
                        "unsupported MySQL DSN ssl-mode parameter {v:?}"
                    )));
                }
            }
        }

        Ok(Self {
            host,
            port,
            user,
            password,
            ssl_mode,
        })
    }
}

enum MyStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for MyStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for MyStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Active authenticated and preflighted MySQL replication stream yielding verified events.
pub struct LiveBinlogStream {
    transport: AsyncBinlogTransport<MyStream>,
    source_uuid: Vec<u8>,
    current_file: String,
    expected_next_pos: u64,
    start_position: u64,
    seen_initial_fde: bool,
    seen_real_event: bool,
}

impl LiveBinlogStream {
    /// Connects, upgrades TLS, authenticates, verifies server settings & target position,
    /// and enters `COM_BINLOG_DUMP`.
    pub async fn connect(
        config: &LiveConfig,
        subscription: &Subscription,
        start: &LiveStart,
    ) -> Result<Self, BinflowError> {
        if config.server_id == 0 {
            return Err(BinflowError::SourceError(
                "server_id must be a positive 32-bit integer".into(),
            ));
        }
        if config.log_epoch.is_empty() {
            return Err(BinflowError::CheckpointError(
                "log_epoch must not be empty".into(),
            ));
        }
        if config.max_event_bytes < BINLOG_HEADER_LEN {
            return Err(BinflowError::SourceError(
                "max_event_bytes must be >= 19".into(),
            ));
        }

        let dsn = ParsedDsn::parse(&config.dsn)?;
        if config.tls_ca.is_some() && dsn.ssl_mode == SslMode::Disabled {
            return Err(BinflowError::SourceError(
                "cannot specify tls_ca together with ssl-mode=DISABLED".into(),
            ));
        }

        let addr = format!("{}:{}", dsn.host, dsn.port);
        let tcp = timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr))
            .await
            .map_err(|_| {
                BinflowError::SourceError(format!("timed out connecting to MySQL at {addr}"))
            })?
            .map_err(|err| {
                BinflowError::SourceError(format!("failed to connect to MySQL at {addr}: {err}"))
            })?;
        let _ = tcp.set_nodelay(true);

        let mut stream = MyStream::Plain(tcp);
        let mut seq_id: u8 = 0;

        let handshake_pkt = read_control_packet(&mut stream, &mut seq_id).await?;
        if handshake_pkt.first() == Some(&PACKET_ERR) {
            return Err(parse_control_err(&handshake_pkt[1..]));
        }
        let hs = parse_handshake_v10(&handshake_pkt)?;

        let use_tls = config.tls_ca.is_some() || dsn.ssl_mode == SslMode::RequireTls;
        if use_tls {
            if (hs.capabilities & CLIENT_SSL) == 0 {
                return Err(BinflowError::SourceError(format!(
                    "MySQL server at {addr} does not support TLS (CLIENT_SSL missing)"
                )));
            }
            let tls_cfg = build_rustls_config(config.tls_ca.as_deref())?;
            let server_name = ServerName::try_from(dsn.host.clone()).map_err(|_| {
                BinflowError::SourceError(format!("invalid TLS server hostname {:?}", dsn.host))
            })?;

            let ssl_req = encode_ssl_request(client_capabilities(true));
            write_control_packet(&mut stream, &mut seq_id, &ssl_req).await?;

            let MyStream::Plain(raw_tcp) = stream else {
                unreachable!("stream is Plain before TLS upgrade");
            };
            let connector = TlsConnector::from(Arc::new(tls_cfg));
            let tls_stream = timeout(CONNECT_TIMEOUT, connector.connect(server_name, raw_tcp))
                .await
                .map_err(|_| {
                    BinflowError::SourceError(format!("TLS handshake timeout with {addr}"))
                })?
                .map_err(|err| {
                    BinflowError::SourceError(format!("TLS handshake/verification failed: {err}"))
                })?;
            stream = MyStream::Tls(Box::new(tls_stream));
        }

        authenticate(&mut stream, &mut seq_id, &dsn, &hs, use_tls).await?;

        // Preflight 1: server_uuid, checksum, ROW format, FULL row image & metadata.
        let vars_rows = exec_query(
            &mut stream,
            "SELECT @@GLOBAL.server_uuid, @@GLOBAL.binlog_checksum, @@GLOBAL.binlog_format, @@GLOBAL.binlog_row_image, @@GLOBAL.binlog_row_metadata",
        )
        .await?;
        let row = vars_rows.first().ok_or_else(|| {
            BinflowError::SourceError(
                "MySQL returned no rows for server configuration query".into(),
            )
        })?;
        if row.len() < 5 {
            return Err(BinflowError::SourceError(
                "MySQL returned incomplete columns for server configuration query".into(),
            ));
        }

        let server_uuid_str = row[0]
            .as_deref()
            .ok_or_else(|| BinflowError::UnsupportedEvent("MySQL server_uuid is NULL".into()))?;
        let checksum = row[1].as_deref().unwrap_or("");
        let binlog_format = row[2].as_deref().unwrap_or("");
        let row_image = row[3].as_deref().unwrap_or("");
        let row_metadata = row[4].as_deref().unwrap_or("");

        if !checksum.eq_ignore_ascii_case("CRC32") {
            return Err(BinflowError::UnsupportedEvent(format!(
                "unsupported @@GLOBAL.binlog_checksum {checksum:?}; expected CRC32"
            )));
        }
        if !binlog_format.eq_ignore_ascii_case("ROW") {
            return Err(BinflowError::UnsupportedEvent(format!(
                "unsupported @@GLOBAL.binlog_format {binlog_format:?}; expected ROW"
            )));
        }
        if !row_image.eq_ignore_ascii_case("FULL") {
            return Err(BinflowError::UnsupportedEvent(format!(
                "unsupported @@GLOBAL.binlog_row_image {row_image:?}; expected FULL"
            )));
        }
        if !row_metadata.eq_ignore_ascii_case("FULL") {
            return Err(BinflowError::UnsupportedEvent(format!(
                "unsupported @@GLOBAL.binlog_row_metadata {row_metadata:?}; expected FULL"
            )));
        }

        let source_uuid = server_uuid_str.as_bytes().to_vec();
        let (target_file, target_pos) = match start {
            LiveStart::Initial(fp) => (fp.filename.clone(), fp.position),
            LiveStart::Resume(tok_bytes) => {
                let tok = TokenV1::decode_and_verify(
                    tok_bytes,
                    &source_uuid,
                    &config.log_epoch,
                    &subscription.hash_v1(),
                )?;
                (tok.filename, tok.next_position)
            }
        };

        // Preflight 2: confirm target binlog file exists and offset falls within file bounds.
        let binlogs = exec_query(&mut stream, "SHOW BINARY LOGS").await?;
        let file_entry = binlogs
            .iter()
            .find(|r| r.first().and_then(|opt| opt.as_deref()) == Some(target_file.as_str()))
            .ok_or_else(|| {
                BinflowError::CheckpointError(format!(
                    "target binlog file {target_file:?} does not exist or has been purged on MySQL source"
                ))
            })?;
        let file_size: u64 = file_entry
            .get(1)
            .and_then(|opt| opt.as_deref())
            .ok_or_else(|| BinflowError::SourceError("SHOW BINARY LOGS missing File_size".into()))?
            .parse()
            .map_err(|_| {
                BinflowError::SourceError("invalid File_size in SHOW BINARY LOGS".into())
            })?;
        if target_pos < BINLOG_START_POSITION || target_pos > file_size {
            return Err(BinflowError::CheckpointError(format!(
                "start position {target_pos} out of range [4..={file_size}] for binlog {target_file:?}"
            )));
        }
        let dump_pos_u32 = u32::try_from(target_pos).map_err(|_| {
            BinflowError::CheckpointError(format!(
                "start position {target_pos} exceeds COM_BINLOG_DUMP u32 limit"
            ))
        })?;

        // Preflight 3 & 4: advertise CRC32 checksums and 1s heartbeats to binlog dump sender.
        exec_simple_ok(
            &mut stream,
            "SET @master_binlog_checksum = 'CRC32', @source_binlog_checksum = 'CRC32'",
        )
        .await?;
        exec_simple_ok(
            &mut stream,
            &format!(
                "SET @master_heartbeat_period = {HEARTBEAT_PERIOD_NS}, @source_heartbeat_period = {HEARTBEAT_PERIOD_NS}"
            ),
        )
        .await?;

        // Register replication client and start COM_BINLOG_DUMP.
        send_register_slave(&mut stream, config.server_id).await?;
        send_binlog_dump(&mut stream, config.server_id, dump_pos_u32, &target_file).await?;

        let transport =
            AsyncBinlogTransport::new(stream, config.max_event_bytes).with_expected_seq_id(1);
        Ok(Self {
            transport,
            source_uuid,
            current_file: target_file,
            expected_next_pos: target_pos,
            start_position: target_pos,
            seen_initial_fde: false,
            seen_real_event: false,
        })
    }

    pub fn source_uuid(&self) -> &[u8] {
        &self.source_uuid
    }

    pub fn current_filename(&self) -> &str {
        &self.current_file
    }

    /// Reads and CRC32-verifies the next binlog event (`Ok(None)` on MySQL EOF packet).
    /// Cancel-safe: preserves partial wire read state across `tokio::select!`.
    pub async fn next_event(&mut self) -> Result<Option<VerifiedEvent>, BinflowError> {
        let frame_opt = self
            .transport
            .next_raw_event()
            .await
            .map_err(remap_binlog_dump_err)?;
        let Some(frame) = frame_opt else {
            return Ok(None);
        };

        let ev_type = frame.header.event_type;
        let raw_log_pos = u64::from(frame.header.log_pos);
        let event_size = u64::from(frame.header.event_size);

        // Synthetic server event (fake ROTATE or synthetic FDE on resume): log_pos == 0.
        if raw_log_pos == 0 {
            let ev = verify_frame_to_event(0, &frame.bytes, true)?;
            match ev_type {
                event_type::FORMAT_DESCRIPTION_EVENT => {
                    let _ = FormatDescriptionInfo::parse_from_verified_payload(&ev.payload)?;
                    self.seen_initial_fde = true;
                }
                event_type::ROTATE_EVENT => {
                    let (next_pos, next_file) = parse_rotate_event_helper(&ev.payload)?;
                    if !next_file.is_empty() && next_file != self.current_file {
                        self.current_file = next_file;
                        self.expected_next_pos = next_pos;
                        self.start_position = next_pos;
                        self.seen_real_event = false;
                    }
                }
                _ => {}
            }
            return Ok(Some(ev));
        }

        if matches!(
            ev_type,
            event_type::HEARTBEAT_LOG_EVENT | event_type::HEARTBEAT_LOG_EVENT_V2
        ) {
            let ev = verify_frame_to_event(raw_log_pos, &frame.bytes, true)?;
            return Ok(Some(ev));
        }

        // On resume (`start_position > 4`), MySQL sends the file's FORMAT_DESCRIPTION_EVENT
        // first with its original file header positions (e.g., 4 -> 126) before jumping to start_position.
        if ev_type == event_type::FORMAT_DESCRIPTION_EVENT
            && !self.seen_initial_fde
            && self.start_position > BINLOG_START_POSITION
            && raw_log_pos <= self.start_position
        {
            let start_pos = raw_log_pos.saturating_sub(event_size);
            let ev = verify_frame_to_event(start_pos, &frame.bytes, true)?;
            let _ = FormatDescriptionInfo::parse_from_verified_payload(&ev.payload)?;
            self.seen_initial_fde = true;
            return Ok(Some(ev));
        }

        let expected_end = self
            .expected_next_pos
            .checked_add(event_size)
            .ok_or_else(|| {
                BinflowError::InvalidEvent("binlog event end_position overflow".into())
            })?;
        if raw_log_pos != expected_end {
            if !self.seen_real_event {
                return Err(BinflowError::CheckpointError(format!(
                    "binlog start position {} does not align with event ending at {raw_log_pos} (expected {expected_end})",
                    self.expected_next_pos
                )));
            }
            return Err(BinflowError::InvalidEvent(format!(
                "non-contiguous live binlog event in {}: expected log_pos {expected_end}, got {raw_log_pos}",
                self.current_file
            )));
        }

        let ev = verify_frame_to_event(self.expected_next_pos, &frame.bytes, true)?;
        self.seen_real_event = true;
        if ev_type == event_type::FORMAT_DESCRIPTION_EVENT {
            let _ = FormatDescriptionInfo::parse_from_verified_payload(&ev.payload)?;
            self.seen_initial_fde = true;
        }
        if ev_type == event_type::ROTATE_EVENT {
            let (next_pos, next_file) = parse_rotate_event_helper(&ev.payload)?;
            self.current_file = next_file;
            self.expected_next_pos = next_pos;
            self.start_position = next_pos;
            self.seen_initial_fde = false;
            self.seen_real_event = false;
        } else {
            self.expected_next_pos = raw_log_pos;
        }
        Ok(Some(ev))
    }
}

fn remap_binlog_dump_err(err: BinflowError) -> BinflowError {
    match err {
        BinflowError::SourceError(ref msg) if msg.contains("MySQL error 1236") => {
            BinflowError::CheckpointError(msg.clone())
        }
        other => other,
    }
}

#[allow(deprecated)]
fn build_rustls_config(tls_ca: Option<&std::path::Path>) -> Result<ClientConfig, BinflowError> {
    let mut root_store = RootCertStore::empty();
    if let Some(ca_path) = tls_ca {
        let pem = fs::read(ca_path).map_err(|err| {
            BinflowError::SourceError(format!("failed to read tls_ca file {ca_path:?}: {err}"))
        })?;
        let mut reader = std::io::Cursor::new(pem);
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| {
                BinflowError::SourceError(format!(
                    "failed to parse PEM certs from {ca_path:?}: {err}"
                ))
            })?;
        if certs.is_empty() {
            return Err(BinflowError::SourceError(format!(
                "no valid X.509 certificates found in tls_ca file {ca_path:?}"
            )));
        }
        let (added, _ignored) = root_store.add_parsable_certificates(certs);
        if added == 0 {
            return Err(BinflowError::SourceError(format!(
                "failed to add any usable CA certificate from {ca_path:?}"
            )));
        }
    } else {
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    Ok(
        ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|err| BinflowError::SourceError(format!("TLS provider setup failed: {err}")))?
            .with_root_certificates(root_store)
            .with_no_client_auth(),
    )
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

struct HandshakeV10 {
    capabilities: u32,
    nonce: [u8; 20],
    plugin_name: String,
}

fn parse_handshake_v10(pkt: &[u8]) -> Result<HandshakeV10, BinflowError> {
    if pkt.first() != Some(&0x0a) {
        return Err(BinflowError::SourceError(format!(
            "unsupported MySQL handshake protocol version {:?}",
            pkt.first()
        )));
    }
    let Some(nul) = pkt[1..].iter().position(|&b| b == 0) else {
        return Err(BinflowError::SourceError(
            "truncated MySQL Initial Handshake server version".into(),
        ));
    };
    let mut pos = 1 + nul + 1 + 4; // skip server_version\0 + connection_id
    if pkt.len() < pos + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10 {
        return Err(BinflowError::SourceError(
            "truncated MySQL Initial Handshake v10 fixed fields".into(),
        ));
    }
    let mut nonce = [0u8; 20];
    nonce[..8].copy_from_slice(&pkt[pos..pos + 8]);
    pos += 8 + 1; // + filler
    let cap_lo = u16::from_le_bytes([pkt[pos], pkt[pos + 1]]);
    pos += 2;
    pos += 1 + 2; // charset + status_flags
    let cap_hi = u16::from_le_bytes([pkt[pos], pkt[pos + 1]]);
    pos += 2;
    let capabilities = u32::from(cap_lo) | (u32::from(cap_hi) << 16);
    let auth_len = usize::from(pkt[pos]);
    pos += 1 + 10; // + reserved

    let part2_need = auth_len.saturating_sub(8).max(13);
    if pkt.len() < pos + part2_need {
        return Err(BinflowError::SourceError(
            "truncated MySQL handshake auth-plugin-data part 2".into(),
        ));
    }
    nonce[8..20].copy_from_slice(&pkt[pos..pos + 12]);
    pos += part2_need;

    let plugin_name = if (capabilities & CLIENT_PLUGIN_AUTH) != 0 && pos < pkt.len() {
        let rest = &pkt[pos..];
        let end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
        String::from_utf8_lossy(&rest[..end]).into_owned()
    } else {
        "caching_sha2_password".to_owned()
    };

    Ok(HandshakeV10 {
        capabilities,
        nonce,
        plugin_name,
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

async fn authenticate(
    stream: &mut MyStream,
    seq_id: &mut u8,
    dsn: &ParsedDsn,
    hs: &HandshakeV10,
    using_tls: bool,
) -> Result<(), BinflowError> {
    if !hs.plugin_name.eq_ignore_ascii_case("caching_sha2_password") {
        // Still attempt HandshakeResponse41 naming caching_sha2_password so server can switch if desired.
    }
    let scramble = caching_sha2_scramble(&dsn.password, &hs.nonce);
    let mut pkt = Vec::with_capacity(64 + dsn.user.len() + scramble.len());
    pkt.extend_from_slice(&client_capabilities(using_tls).to_le_bytes());
    pkt.extend_from_slice(&(MYSQL_MAX_PACKET_LEN as u32).to_le_bytes());
    pkt.push(UTF8MB4_DEFAULT_COLLATION_ID);
    pkt.extend_from_slice(&[0u8; 23]);
    pkt.extend_from_slice(dsn.user.as_bytes());
    pkt.push(0);
    let scr_len = u8::try_from(scramble.len())
        .map_err(|_| BinflowError::SourceError("auth response exceeds 255 bytes".into()))?;
    pkt.push(scr_len);
    pkt.extend_from_slice(&scramble);
    pkt.extend_from_slice(b"caching_sha2_password\0");

    write_control_packet(stream, seq_id, &pkt).await?;

    loop {
        let reply = read_control_packet(stream, seq_id).await?;
        let first = *reply
            .first()
            .ok_or_else(|| BinflowError::SourceError("empty MySQL auth reply".into()))?;
        match first {
            PACKET_OK => return Ok(()),
            PACKET_ERR => return Err(parse_control_err(&reply[1..])),
            PACKET_EOF => {
                // AuthSwitchRequest: [0xfe, plugin\0, auth_data...]
                let rest = &reply[1..];
                let nul = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                let plugin = String::from_utf8_lossy(&rest[..nul]);
                let data = rest.get(nul + 1..).unwrap_or(&[]);
                if plugin.eq_ignore_ascii_case("caching_sha2_password") {
                    if data.len() < 20 {
                        return Err(BinflowError::SourceError(
                            "truncated caching_sha2_password auth switch nonce".into(),
                        ));
                    }
                    let mut n20 = [0u8; 20];
                    n20.copy_from_slice(&data[..20]);
                    let resp = caching_sha2_scramble(&dsn.password, &n20);
                    write_control_packet(stream, seq_id, &resp).await?;
                } else {
                    return Err(BinflowError::SourceError(format!(
                        "unsupported MySQL authentication plugin {plugin:?}; expected caching_sha2_password"
                    )));
                }
            }
            PACKET_AUTH_MORE => {
                match reply.get(1).copied() {
                    Some(0x03) => {
                        // Fast-auth succeeded; final 0x00 OK packet follows immediately.
                        let ok = read_control_packet(stream, seq_id).await?;
                        if ok.first() == Some(&PACKET_OK) {
                            return Ok(());
                        }
                        if ok.first() == Some(&PACKET_ERR) {
                            return Err(parse_control_err(&ok[1..]));
                        }
                        return Err(BinflowError::SourceError(
                            "unexpected packet after caching_sha2 fast auth".into(),
                        ));
                    }
                    Some(0x04) => {
                        if !using_tls {
                            return Err(BinflowError::SourceError(
                                "MySQL caching_sha2_password full auth requires TLS".into(),
                            ));
                        }
                        let mut cleartext = Vec::with_capacity(dsn.password.len() + 1);
                        cleartext.extend_from_slice(dsn.password.as_bytes());
                        cleartext.push(0);
                        write_control_packet(stream, seq_id, &cleartext).await?;
                        let ok = read_control_packet(stream, seq_id).await?;
                        if ok.first() == Some(&PACKET_OK) {
                            return Ok(());
                        }
                        if ok.first() == Some(&PACKET_ERR) {
                            return Err(parse_control_err(&ok[1..]));
                        }
                        return Err(BinflowError::SourceError(
                            "unexpected packet after caching_sha2 full TLS auth".into(),
                        ));
                    }
                    other => {
                        return Err(BinflowError::SourceError(format!(
                            "unexpected caching_sha2_password AuthMoreData byte {other:?}"
                        )));
                    }
                }
            }
            other => {
                return Err(BinflowError::SourceError(format!(
                    "unexpected auth reply marker 0x{other:02x}"
                )));
            }
        }
    }
}

async fn exec_simple_ok(stream: &mut MyStream, sql: &str) -> Result<(), BinflowError> {
    let mut seq_id = 0u8;
    let mut cmd = Vec::with_capacity(1 + sql.len());
    cmd.push(0x03); // COM_QUERY
    cmd.extend_from_slice(sql.as_bytes());
    write_control_packet(stream, &mut seq_id, &cmd).await?;

    let reply = read_control_packet(stream, &mut seq_id).await?;
    match reply.first().copied() {
        Some(PACKET_OK) => Ok(()),
        Some(PACKET_ERR) => Err(parse_control_err(&reply[1..])),
        other => Err(BinflowError::SourceError(format!(
            "unexpected reply marker {other:?} for control query"
        ))),
    }
}

async fn exec_query(
    stream: &mut MyStream,
    sql: &str,
) -> Result<Vec<Vec<Option<String>>>, BinflowError> {
    let mut seq_id = 0u8;
    let mut cmd = Vec::with_capacity(1 + sql.len());
    cmd.push(0x03);
    cmd.extend_from_slice(sql.as_bytes());
    write_control_packet(stream, &mut seq_id, &cmd).await?;

    let first = read_control_packet(stream, &mut seq_id).await?;
    match first.first().copied() {
        Some(PACKET_OK) => return Ok(Vec::new()),
        Some(PACKET_ERR) => return Err(parse_control_err(&first[1..])),
        None => {
            return Err(BinflowError::SourceError(
                "empty packet in MySQL COM_QUERY resultset".into(),
            ));
        }
        Some(_) => {}
    }

    let (col_count_u64, _) = decode_lenenc_int(&first)?;
    let col_count = usize::try_from(col_count_u64)
        .map_err(|_| BinflowError::SourceError("resultset column count overflow".into()))?;

    for _ in 0..col_count {
        let col_def = read_control_packet(stream, &mut seq_id).await?;
        if col_def.first() == Some(&PACKET_ERR) {
            return Err(parse_control_err(&col_def[1..]));
        }
    }
    let eof_cols = read_control_packet(stream, &mut seq_id).await?;
    if !is_eof_packet(&eof_cols) {
        return Err(BinflowError::SourceError(
            "expected EOF packet after MySQL column definitions".into(),
        ));
    }

    let mut rows = Vec::new();
    loop {
        let pkt = read_control_packet(stream, &mut seq_id).await?;
        if pkt.first() == Some(&PACKET_ERR) {
            return Err(parse_control_err(&pkt[1..]));
        }
        if is_eof_packet(&pkt) {
            break;
        }
        let mut cursor = &pkt[..];
        let mut row = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            if cursor.first() == Some(&0xfb) {
                cursor = &cursor[1..];
                row.push(None);
            } else {
                let (len_u64, rest) = decode_lenenc_int(cursor)?;
                let len = usize::try_from(len_u64)
                    .map_err(|_| BinflowError::SourceError("row field length overflow".into()))?;
                if rest.len() < len {
                    return Err(BinflowError::SourceError(
                        "truncated text resultset cell".into(),
                    ));
                }
                let s = std::str::from_utf8(&rest[..len])
                    .map_err(|_| BinflowError::SourceError("non-UTF8 preflight column".into()))?
                    .to_owned();
                cursor = &rest[len..];
                row.push(Some(s));
            }
        }
        rows.push(row);
    }

    Ok(rows)
}

async fn send_register_slave(stream: &mut MyStream, server_id: u32) -> Result<(), BinflowError> {
    let mut seq_id = 0u8;
    let mut cmd = Vec::with_capacity(18);
    cmd.push(0x15); // COM_REGISTER_SLAVE
    cmd.extend_from_slice(&server_id.to_le_bytes());
    cmd.push(0); // hostname len
    cmd.push(0); // user len
    cmd.push(0); // password len
    cmd.extend_from_slice(&0u16.to_le_bytes()); // port
    cmd.extend_from_slice(&0u32.to_le_bytes()); // recovery rank
    cmd.extend_from_slice(&0u32.to_le_bytes()); // master id
    write_control_packet(stream, &mut seq_id, &cmd).await?;

    let reply = read_control_packet(stream, &mut seq_id).await?;
    match reply.first().copied() {
        Some(PACKET_OK) => Ok(()),
        Some(PACKET_ERR) => Err(parse_control_err(&reply[1..])),
        other => Err(BinflowError::SourceError(format!(
            "unexpected reply marker {other:?} for COM_REGISTER_SLAVE"
        ))),
    }
}

async fn send_binlog_dump(
    stream: &mut MyStream,
    server_id: u32,
    start_pos: u32,
    filename: &str,
) -> Result<(), BinflowError> {
    let mut seq_id = 0u8;
    let mut cmd = Vec::with_capacity(1 + 4 + 2 + 4 + filename.len());
    cmd.push(0x12); // COM_BINLOG_DUMP
    cmd.extend_from_slice(&start_pos.to_le_bytes());
    cmd.extend_from_slice(&0u16.to_le_bytes()); // flags = 0 (blocking stream)
    cmd.extend_from_slice(&server_id.to_le_bytes());
    cmd.extend_from_slice(filename.as_bytes());
    write_control_packet(stream, &mut seq_id, &cmd).await
}

async fn write_control_packet(
    stream: &mut MyStream,
    seq_id: &mut u8,
    payload: &[u8],
) -> Result<(), BinflowError> {
    if payload.len() >= MYSQL_MAX_PACKET_LEN {
        return Err(BinflowError::SourceError(
            "control packet exceeds 16 MiB MySQL frame limit".into(),
        ));
    }
    let len_bytes = (payload.len() as u32).to_le_bytes();
    let hdr = [len_bytes[0], len_bytes[1], len_bytes[2], *seq_id];
    *seq_id = seq_id.wrapping_add(1);
    stream
        .write_all(&hdr)
        .await
        .map_err(|err| BinflowError::SourceError(format!("MySQL write header error: {err}")))?;
    stream
        .write_all(payload)
        .await
        .map_err(|err| BinflowError::SourceError(format!("MySQL write payload error: {err}")))?;
    stream
        .flush()
        .await
        .map_err(|err| BinflowError::SourceError(format!("MySQL flush error: {err}")))?;
    Ok(())
}

async fn read_control_packet(
    stream: &mut MyStream,
    expected_seq_id: &mut u8,
) -> Result<Vec<u8>, BinflowError> {
    let mut out = Vec::new();
    loop {
        let mut hdr = [0u8; MYSQL_PACKET_HEADER_LEN];
        stream
            .read_exact(&mut hdr)
            .await
            .map_err(|err| BinflowError::SourceError(format!("MySQL read header error: {err}")))?;
        let chunk_len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], 0]) as usize;
        let seq = hdr[3];
        if seq != *expected_seq_id {
            return Err(BinflowError::SourceError(format!(
                "MySQL control packet seq_id mismatch: expected {}, got {seq}",
                *expected_seq_id
            )));
        }
        *expected_seq_id = seq.wrapping_add(1);
        if out.len().saturating_add(chunk_len) > CONTROL_MAX_PACKET_BYTES {
            return Err(BinflowError::SourceError(format!(
                "MySQL control packet exceeded {CONTROL_MAX_PACKET_BYTES} bytes"
            )));
        }
        let start = out.len();
        out.resize(start + chunk_len, 0);
        stream
            .read_exact(&mut out[start..])
            .await
            .map_err(|err| BinflowError::SourceError(format!("MySQL read payload error: {err}")))?;
        if chunk_len < MYSQL_MAX_PACKET_LEN {
            return Ok(out);
        }
    }
}

fn is_eof_packet(pkt: &[u8]) -> bool {
    pkt.first() == Some(&PACKET_EOF) && pkt.len() < 9
}

fn decode_lenenc_int(bytes: &[u8]) -> Result<(u64, &[u8]), BinflowError> {
    let Some((&first, rest)) = bytes.split_first() else {
        return Err(BinflowError::SourceError(
            "unexpected EOF decoding MySQL lenenc integer".into(),
        ));
    };
    match first {
        0..=250 => Ok((u64::from(first), rest)),
        0xfc => {
            if rest.len() < 2 {
                return Err(BinflowError::SourceError(
                    "truncated 2-byte lenenc int".into(),
                ));
            }
            Ok((
                u64::from(u16::from_le_bytes([rest[0], rest[1]])),
                &rest[2..],
            ))
        }
        0xfd => {
            if rest.len() < 3 {
                return Err(BinflowError::SourceError(
                    "truncated 3-byte lenenc int".into(),
                ));
            }
            Ok((
                u64::from(u32::from_le_bytes([rest[0], rest[1], rest[2], 0])),
                &rest[3..],
            ))
        }
        0xfe => {
            if rest.len() < 8 {
                return Err(BinflowError::SourceError(
                    "truncated 8-byte lenenc int".into(),
                ));
            }
            Ok((
                u64::from_le_bytes(rest[..8].try_into().expect("8-byte slice")),
                &rest[8..],
            ))
        }
        other => Err(BinflowError::SourceError(format!(
            "invalid MySQL lenenc prefix 0x{other:02x}"
        ))),
    }
}

fn parse_control_err(after_marker: &[u8]) -> BinflowError {
    if after_marker.len() < 2 {
        return BinflowError::SourceError("MySQL ERR packet missing error code".into());
    }
    let code = u16::from_le_bytes([after_marker[0], after_marker[1]]);
    let msg = if after_marker.len() >= 8 && after_marker[2] == b'#' {
        String::from_utf8_lossy(&after_marker[8..])
    } else {
        String::from_utf8_lossy(&after_marker[2..])
    };
    if code == 1236 {
        BinflowError::CheckpointError(format!("MySQL error {code}: {msg}"))
    } else {
        BinflowError::SourceError(format!("MySQL error {code}: {msg}"))
    }
}

fn decode_percent(input: &str) -> Result<String, BinflowError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let h1 = bytes.get(i + 1).copied();
            let h2 = bytes.get(i + 2).copied();
            if let (Some(a), Some(b)) = (h1.and_then(hex_nibble), h2.and_then(hex_nibble)) {
                out.push((a << 4) | b);
                i += 3;
                continue;
            }
            return Err(BinflowError::SourceError(
                "invalid percent-encoding in MySQL DSN credentials".into(),
            ));
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out)
        .map_err(|_| BinflowError::SourceError("invalid UTF-8 in MySQL DSN credentials".into()))
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_config_debug_redacts_password_and_raw_dsn() {
        let cfg = LiveConfig {
            dsn: "mysql://repl:super_secret_pw_123@db.internal:3306".into(),
            server_id: 431,
            log_epoch: "ep-1".into(),
            tls_ca: None,
            max_event_bytes: 64 * 1024 * 1024,
        };
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("db.internal:3306"));
        assert!(!dbg.contains("super_secret_pw_123"));
        assert!(!dbg.contains("repl"));
    }
}
