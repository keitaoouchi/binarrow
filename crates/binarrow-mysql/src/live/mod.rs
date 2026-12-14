//! Live MySQL 8.0 / 8.4 TLS replication client over bounded `AsyncBinlogTransport`.

mod dsn;
mod protocol;
mod tls;

use std::{
    fmt,
    path::{Path, PathBuf},
    time::Duration,
};

use binarrow_core::{
    event_type, parse_rotate_event, validate_binlog_filename, validate_non_empty_epoch,
    BinarrowError, FilePosition, Subscription, TokenV1, VerifiedEvent, BINLOG_HEADER_LEN,
    BINLOG_START_POSITION,
};
use tokio::{net::TcpStream, time::timeout};

use self::{
    dsn::{ParsedDsn, SslMode},
    protocol::{ControlConn, CLIENT_SSL},
    tls::MyStream,
};
use crate::{
    header::{verify_frame_to_event, FormatDescriptionInfo},
    transport::AsyncBinlogTransport,
    wire::MYSQL_ERR_LOST_BINLOG_POSITION,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HEARTBEAT_PERIOD_NS: u64 = 1_000_000_000;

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
            .map(|p| p.display_addr())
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
    ) -> Result<Self, BinarrowError> {
        Self::connect_with_timeout(config, subscription, start, CONNECT_TIMEOUT).await
    }

    async fn connect_with_timeout(
        config: &LiveConfig,
        subscription: &Subscription,
        start: &LiveStart,
        connect_timeout: Duration,
    ) -> Result<Self, BinarrowError> {
        if config.server_id == 0 {
            return Err(BinarrowError::SourceError(
                "server_id must be a positive 32-bit integer".into(),
            ));
        }
        validate_non_empty_epoch(&config.log_epoch)?;
        if config.max_event_bytes < BINLOG_HEADER_LEN {
            return Err(BinarrowError::SourceError(
                "max_event_bytes must be >= 19".into(),
            ));
        }
        if let LiveStart::Resume(tok_bytes) = start {
            if tok_bytes.is_empty() {
                return Err(BinarrowError::CheckpointError(
                    "resume token must not be empty".into(),
                ));
            }
        }

        let (dsn, addr_label) = parse_and_validate_dsn(&config.dsn, config.tls_ca.as_deref())?;
        timeout(
            connect_timeout,
            Self::connect_inner(config, &dsn, &addr_label, subscription, start),
        )
        .await
        .map_err(|_| {
            BinarrowError::SourceError(format!("timed out connecting to MySQL at {addr_label}"))
        })?
    }

    async fn connect_control(
        tls_ca: Option<&Path>,
        dsn: &ParsedDsn,
        addr_label: &str,
    ) -> Result<ControlConn, BinarrowError> {
        let tcp = TcpStream::connect((dsn.host.as_str(), dsn.port))
            .await
            .map_err(|err| {
                BinarrowError::SourceError(format!(
                    "failed to connect to MySQL at {addr_label}: {err}"
                ))
            })?;
        let _ = tcp.set_nodelay(true);

        let mut conn = ControlConn::new(MyStream::Plain(tcp));
        let hs = conn.read_initial_handshake().await?;

        let use_tls = tls_ca.is_some() || dsn.ssl_mode == SslMode::RequireTls;
        if use_tls {
            if (hs.capabilities & CLIENT_SSL) == 0 {
                return Err(BinarrowError::SourceError(format!(
                    "MySQL server at {addr_label} does not support TLS (CLIENT_SSL missing)"
                )));
            }
            conn = conn.upgrade_tls(&dsn.host, tls_ca).await?;
        }

        conn.authenticate(dsn, &hs, use_tls).await?;
        Ok(conn)
    }

    async fn connect_inner(
        config: &LiveConfig,
        dsn: &ParsedDsn,
        addr_label: &str,
        subscription: &Subscription,
        start: &LiveStart,
    ) -> Result<Self, BinarrowError> {
        let mut conn = Self::connect_control(config.tls_ca.as_deref(), dsn, addr_label).await?;

        // Preflight 1: server_uuid, checksum, ROW format, FULL row image & metadata.
        let vars_rows = conn
            .exec_query(
                "SELECT @@GLOBAL.server_uuid, @@GLOBAL.binlog_checksum, @@GLOBAL.binlog_format, @@GLOBAL.binlog_row_image, @@GLOBAL.binlog_row_metadata",
            )
            .await?;
        let row = vars_rows.first().ok_or_else(|| {
            BinarrowError::SourceError(
                "MySQL returned no rows for server configuration query".into(),
            )
        })?;
        if row.len() < 5 {
            return Err(BinarrowError::SourceError(
                "MySQL returned incomplete columns for server configuration query".into(),
            ));
        }

        let server_uuid_str = row[0]
            .as_deref()
            .ok_or_else(|| BinarrowError::UnsupportedEvent("MySQL server_uuid is NULL".into()))?;
        check_global_var("binlog_checksum", row[1].as_deref(), "CRC32")?;
        check_global_var("binlog_format", row[2].as_deref(), "ROW")?;
        check_global_var("binlog_row_image", row[3].as_deref(), "FULL")?;
        check_global_var("binlog_row_metadata", row[4].as_deref(), "FULL")?;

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
        let binlogs = conn.exec_query("SHOW BINARY LOGS").await?;
        let file_entry = binlogs
            .iter()
            .find(|r| r.first().and_then(|opt| opt.as_deref()) == Some(target_file.as_str()))
            .ok_or_else(|| {
                BinarrowError::CheckpointError(format!(
                    "target binlog file {target_file:?} does not exist or has been purged on MySQL source"
                ))
            })?;
        let file_size: u64 = file_entry
            .get(1)
            .and_then(|opt| opt.as_deref())
            .ok_or_else(|| BinarrowError::SourceError("SHOW BINARY LOGS missing File_size".into()))?
            .parse()
            .map_err(|_| {
                BinarrowError::SourceError("invalid File_size in SHOW BINARY LOGS".into())
            })?;
        if target_pos < BINLOG_START_POSITION || target_pos > file_size {
            return Err(BinarrowError::CheckpointError(format!(
                "start position {target_pos} out of range [4..={file_size}] for binlog {target_file:?}"
            )));
        }
        let dump_pos_u32 = u32::try_from(target_pos).map_err(|_| {
            BinarrowError::CheckpointError(format!(
                "start position {target_pos} exceeds COM_BINLOG_DUMP u32 limit"
            ))
        })?;

        // Preflight 3 & 4: advertise CRC32 checksums and 1s heartbeats to binlog dump sender.
        conn.exec_simple_ok(
            "SET @master_binlog_checksum = 'CRC32', @source_binlog_checksum = 'CRC32'",
        )
        .await?;
        conn.exec_simple_ok(&format!(
            "SET @master_heartbeat_period = {HEARTBEAT_PERIOD_NS}, @source_heartbeat_period = {HEARTBEAT_PERIOD_NS}"
        ))
        .await?;

        conn.send_register_slave(config.server_id).await?;
        conn.send_binlog_dump(config.server_id, dump_pos_u32, &target_file)
            .await?;

        let transport = AsyncBinlogTransport::new(conn.into_stream(), config.max_event_bytes)
            .with_expected_seq_id(1);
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
    pub async fn next_event(&mut self) -> Result<Option<VerifiedEvent>, BinarrowError> {
        let frame_opt = match self.transport.next_raw_event().await {
            Ok(opt) => opt,
            Err(err) => return Err(self.remap_transport_err(err)),
        };
        let Some(frame) = frame_opt else {
            return Ok(None);
        };
        self.process_frame(&frame).map(Some)
    }

    fn remap_transport_err(&self, err: BinarrowError) -> BinarrowError {
        if self.transport.last_mysql_err_code() == Some(MYSQL_ERR_LOST_BINLOG_POSITION) {
            if let BinarrowError::SourceError(msg) = err {
                return BinarrowError::CheckpointError(msg);
            }
        }
        err
    }

    fn process_frame(
        &mut self,
        frame: &crate::transport::RawBinlogFrame,
    ) -> Result<VerifiedEvent, BinarrowError> {
        let ev_type = frame.header.event_type;
        let raw_log_pos = u64::from(frame.header.log_pos);
        let event_size = u64::from(frame.header.event_size);

        // Only synthetic server FDEs, fake ROTATEs, and heartbeats may carry log_pos == 0.
        if raw_log_pos == 0 {
            return self.process_synthetic_frame(ev_type, &frame.bytes);
        }

        if matches!(
            ev_type,
            event_type::HEARTBEAT_LOG_EVENT | event_type::HEARTBEAT_LOG_EVENT_V2
        ) {
            return verify_frame_to_event(raw_log_pos, &frame.bytes, true);
        }

        // On resume (`start_position > 4`), MySQL sends the file's FORMAT_DESCRIPTION_EVENT
        // starting at BINLOG_START_POSITION (4) before jumping to `start_position`.
        if ev_type == event_type::FORMAT_DESCRIPTION_EVENT
            && !self.seen_initial_fde
            && self.start_position > BINLOG_START_POSITION
            && raw_log_pos <= self.start_position
        {
            return self.verify_resume_fde(raw_log_pos, event_size, &frame.bytes);
        }

        let expected_end = self
            .expected_next_pos
            .checked_add(event_size)
            .ok_or_else(|| {
                BinarrowError::InvalidEvent("binlog event end_position overflow".into())
            })?;
        if raw_log_pos != expected_end {
            if !self.seen_real_event {
                return Err(BinarrowError::CheckpointError(format!(
                    "binlog start position {} does not align with event ending at {raw_log_pos} (expected {expected_end})",
                    self.expected_next_pos
                )));
            }
            return Err(BinarrowError::InvalidEvent(format!(
                "non-contiguous live binlog event in {}: expected log_pos {expected_end}, got {raw_log_pos}",
                self.current_file
            )));
        }

        let ev = verify_frame_to_event(self.expected_next_pos, &frame.bytes, true)?;
        self.seen_real_event = true;
        match ev_type {
            event_type::FORMAT_DESCRIPTION_EVENT => {
                let _ = FormatDescriptionInfo::parse_from_verified_payload(&ev.payload)?;
                self.seen_initial_fde = true;
                self.expected_next_pos = raw_log_pos;
            }
            event_type::ROTATE_EVENT => {
                self.apply_rotate_event(&ev.payload, false)?;
            }
            _ => {
                self.expected_next_pos = raw_log_pos;
            }
        }
        Ok(ev)
    }

    fn process_synthetic_frame(
        &mut self,
        ev_type: u8,
        frame_bytes: &[u8],
    ) -> Result<VerifiedEvent, BinarrowError> {
        let ev = match ev_type {
            event_type::FORMAT_DESCRIPTION_EVENT => {
                let ev = verify_frame_to_event(0, frame_bytes, true)?;
                let _ = FormatDescriptionInfo::parse_from_verified_payload(&ev.payload)?;
                self.seen_initial_fde = true;
                ev
            }
            event_type::ROTATE_EVENT => {
                let ev = verify_frame_to_event(0, frame_bytes, true)?;
                self.apply_rotate_event(&ev.payload, true)?;
                ev
            }
            event_type::HEARTBEAT_LOG_EVENT | event_type::HEARTBEAT_LOG_EVENT_V2 => {
                verify_frame_to_event(0, frame_bytes, true)?
            }
            _ => {
                return Err(BinarrowError::InvalidEvent(format!(
                    "unexpected log_pos == 0 on non-synthetic event type {ev_type}"
                )));
            }
        };
        Ok(ev)
    }

    fn verify_resume_fde(
        &mut self,
        raw_log_pos: u64,
        event_size: u64,
        frame_bytes: &[u8],
    ) -> Result<VerifiedEvent, BinarrowError> {
        let expected_fde_end = BINLOG_START_POSITION
            .checked_add(event_size)
            .ok_or_else(|| {
                BinarrowError::InvalidEvent("resume FORMAT_DESCRIPTION_EVENT end overflow".into())
            })?;
        if raw_log_pos != expected_fde_end {
            return Err(BinarrowError::InvalidEvent(format!(
                "invalid resume FORMAT_DESCRIPTION_EVENT log_pos {raw_log_pos}; expected {expected_fde_end}"
            )));
        }
        let ev = verify_frame_to_event(BINLOG_START_POSITION, frame_bytes, true)?;
        let _ = FormatDescriptionInfo::parse_from_verified_payload(&ev.payload)?;
        self.seen_initial_fde = true;
        Ok(ev)
    }

    fn apply_rotate_event(&mut self, payload: &[u8], is_fake: bool) -> Result<(), BinarrowError> {
        let (next_pos, next_file) = parse_rotate_event(payload)?;
        validate_binlog_filename(&next_file)?;
        if next_pos < BINLOG_START_POSITION {
            return Err(BinarrowError::InvalidEvent(format!(
                "ROTATE_EVENT has invalid next_position {next_pos} (< {BINLOG_START_POSITION})"
            )));
        }
        if next_file != self.current_file {
            if next_pos != BINLOG_START_POSITION {
                return Err(BinarrowError::InvalidEvent(format!(
                    "ROTATE_EVENT switching from {} to {next_file} must start at position {BINLOG_START_POSITION}, got {next_pos}",
                    self.current_file
                )));
            }
            if is_fake && !self.seen_initial_fde {
                return Err(BinarrowError::CheckpointError(format!(
                    "unexpected initial fake ROTATE_EVENT switching from requested {} to {next_file} before FORMAT_DESCRIPTION_EVENT",
                    self.current_file
                )));
            }
            self.current_file = next_file;
            self.expected_next_pos = next_pos;
            self.start_position = next_pos;
            self.seen_initial_fde = false;
            self.seen_real_event = false;
        } else if !is_fake || next_pos != self.expected_next_pos {
            return Err(BinarrowError::InvalidEvent(format!(
                "ROTATE_EVENT in {} jumped to next_position {next_pos} (expected {})",
                self.current_file, self.expected_next_pos
            )));
        }
        Ok(())
    }
}

fn check_global_var(name: &str, actual: Option<&str>, expected: &str) -> Result<(), BinarrowError> {
    let val = actual.unwrap_or("");
    if !val.eq_ignore_ascii_case(expected) {
        return Err(BinarrowError::UnsupportedEvent(format!(
            "unsupported @@GLOBAL.{name} {val:?}; expected {expected}"
        )));
    }
    Ok(())
}

fn parse_and_validate_dsn(
    dsn_raw: &str,
    tls_ca: Option<&Path>,
) -> Result<(ParsedDsn, String), BinarrowError> {
    let dsn = ParsedDsn::parse(dsn_raw)?;
    if tls_ca.is_some() && dsn.ssl_mode == SslMode::Disabled {
        return Err(BinarrowError::SourceError(
            "cannot specify tls_ca together with ssl-mode=DISABLED".into(),
        ));
    }
    let addr_label = dsn.display_addr();
    Ok((dsn, addr_label))
}

/// Internal persistent MySQL control-plane client for B18 benchmark harnesses.
#[cfg(feature = "bench-control")]
#[doc(hidden)]
pub struct ControlSession {
    conn: ControlConn,
}

#[cfg(feature = "bench-control")]
impl ControlSession {
    pub async fn connect(dsn_raw: &str, tls_ca: Option<PathBuf>) -> Result<Self, BinarrowError> {
        let (dsn, addr_label) = parse_and_validate_dsn(dsn_raw, tls_ca.as_deref())?;
        let conn = timeout(
            CONNECT_TIMEOUT,
            LiveBinlogStream::connect_control(tls_ca.as_deref(), &dsn, &addr_label),
        )
        .await
        .map_err(|_| {
            BinarrowError::SourceError(format!("timed out connecting to MySQL at {addr_label}"))
        })??;
        Ok(Self { conn })
    }

    pub async fn exec(&mut self, sql: &str) -> Result<(), BinarrowError> {
        self.conn.exec_simple_ok(sql).await
    }
}

#[cfg(test)]
mod tests {
    use binarrow_core::{BinlogHeader, ColumnSelection};
    use tokio::net::TcpListener;

    use super::*;
    use crate::transport::RawBinlogFrame;

    fn make_raw_frame(event_type: u8, log_pos: u32, payload: &[u8]) -> RawBinlogFrame {
        let total = BINLOG_HEADER_LEN + payload.len() + 4;
        let mut bytes = vec![0u8; total];
        bytes[4] = event_type;
        bytes[5..9].copy_from_slice(&1u32.to_le_bytes());
        bytes[9..13].copy_from_slice(&(total as u32).to_le_bytes());
        bytes[13..17].copy_from_slice(&log_pos.to_le_bytes());
        bytes[19..19 + payload.len()].copy_from_slice(payload);
        let crc = crc32fast::hash(&bytes[..total - 4]);
        bytes[total - 4..].copy_from_slice(&crc.to_le_bytes());
        let header = BinlogHeader::from_bytes(&bytes[..BINLOG_HEADER_LEN].try_into().unwrap());
        RawBinlogFrame {
            bytes,
            seq_id: 1,
            last_seq_id: 1,
            wire_bytes: total + 5,
            chunk_count: 1,
            header,
        }
    }

    fn make_dummy_stream(start_position: u64) -> LiveBinlogStream {
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = std_listener.local_addr().unwrap();
        let std_client = std::net::TcpStream::connect(addr).unwrap();
        std_client.set_nonblocking(true).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let tcp = rt.block_on(async { TcpStream::from_std(std_client).unwrap() });
        LiveBinlogStream {
            transport: AsyncBinlogTransport::new(MyStream::Plain(tcp), 1024),
            source_uuid: b"uuid-1".to_vec(),
            current_file: "mysql-bin.000001".to_owned(),
            expected_next_pos: start_position,
            start_position,
            seen_initial_fde: false,
            seen_real_event: false,
        }
    }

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

    #[test]
    fn dsn_parses_ipv6_and_rejects_nul_or_unknown_query_params() {
        let v6 = ParsedDsn::parse("mysql://user%21:pw%40@[::1]:3307?ssl-mode=DISABLED").unwrap();
        assert_eq!(v6.host, "::1");
        assert_eq!(v6.port, 3307);
        assert_eq!(v6.display_addr(), "[::1]:3307");

        let nul_pw = ParsedDsn::parse("mysql://user:bad%00pw@127.0.0.1:3306")
            .err()
            .unwrap();
        assert!(matches!(nul_pw, BinarrowError::SourceError(_)));
        assert!(!format!("{nul_pw}").contains("bad"));

        let unk = ParsedDsn::parse("mysql://user:pw@127.0.0.1:3306?foo=bar")
            .err()
            .unwrap();
        assert!(matches!(unk, BinarrowError::SourceError(_)));
    }

    #[tokio::test]
    async fn stalled_handshake_server_times_out_during_connect() {
        let listener = match TcpListener::bind("[::1]:0").await {
            Ok(l) => l,
            Err(_) => TcpListener::bind("127.0.0.1:0").await.unwrap(),
        };
        let local = listener.local_addr().unwrap();
        let dsn = match local.ip() {
            std::net::IpAddr::V6(ip) => format!("mysql://repl:pw@[{ip}]:{}", local.port()),
            std::net::IpAddr::V4(ip) => format!("mysql://repl:pw@{ip}:{}", local.port()),
        };

        let accept_task = tokio::spawn(async move {
            let (_sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let cfg = LiveConfig {
            dsn,
            server_id: 101,
            log_epoch: "ep".into(),
            tls_ca: None,
            max_event_bytes: 1024,
        };
        let sub = Subscription::new([("shop.events", ColumnSelection::All)]).unwrap();
        let start = LiveStart::Initial(FilePosition::new("mysql-bin.000001", 4).unwrap());
        let err =
            LiveBinlogStream::connect_with_timeout(&cfg, &sub, &start, Duration::from_millis(120))
                .await
                .err()
                .expect("stalled server must time out");
        assert!(matches!(err, BinarrowError::SourceError(_)));
        accept_task.abort();
    }

    #[test]
    fn rejects_non_synthetic_log_pos_zero_bad_resume_fde_and_bad_rotate() {
        let mut s = make_dummy_stream(500);
        // Data event (QUERY_EVENT = 2) with log_pos == 0 must be rejected.
        let query_frame = make_raw_frame(event_type::QUERY_EVENT, 0, b"BEGIN");
        let err = s.process_frame(&query_frame).unwrap_err();
        assert!(matches!(err, BinarrowError::InvalidEvent(_)));

        // Corrupt resume FDE whose end position != start_position (4) + event_size -> InvalidEvent.
        let mut fde_payload = vec![0u8; 57 + 16];
        fde_payload[0..2].copy_from_slice(&4u16.to_le_bytes());
        fde_payload[56] = 19;
        let bad_fde = make_raw_frame(event_type::FORMAT_DESCRIPTION_EVENT, 250, &fde_payload);
        let fde_err = s.process_frame(&bad_fde).unwrap_err();
        assert!(matches!(fde_err, BinarrowError::InvalidEvent(_)));

        // Fake ROTATE_EVENT with invalid next_pos < 4 -> InvalidEvent.
        let mut rot_payload = Vec::new();
        rot_payload.extend_from_slice(&2u64.to_le_bytes());
        rot_payload.extend_from_slice(b"mysql-bin.000002");
        let bad_rot = make_raw_frame(event_type::ROTATE_EVENT, 0, &rot_payload);
        let rot_err = s.process_frame(&bad_rot).unwrap_err();
        assert!(matches!(rot_err, BinarrowError::InvalidEvent(_)));

        // Fake ROTATE_EVENT switching files resets seen_initial_fde (only valid once initial FDE was seen).
        s.seen_initial_fde = true;
        let mut ok_rot_payload = Vec::new();
        ok_rot_payload.extend_from_slice(&4u64.to_le_bytes());
        ok_rot_payload.extend_from_slice(b"mysql-bin.000002");
        let ok_rot = make_raw_frame(event_type::ROTATE_EVENT, 0, &ok_rot_payload);
        s.process_frame(&ok_rot).unwrap();
        assert_eq!(s.current_file, "mysql-bin.000002");
        assert!(!s.seen_initial_fde);
    }

    #[test]
    fn rejects_initial_fake_rotate_file_jump_and_nonzero_rotate_offset() {
        // Initial fake ROTATE_EVENT switching files before initial FDE -> CheckpointError.
        let mut s_init = make_dummy_stream(4);
        let mut jump_payload = Vec::new();
        jump_payload.extend_from_slice(&4u64.to_le_bytes());
        jump_payload.extend_from_slice(b"mysql-bin.000099");
        let jump_rot = make_raw_frame(event_type::ROTATE_EVENT, 0, &jump_payload);
        let err = s_init.process_frame(&jump_rot).unwrap_err();
        assert!(matches!(err, BinarrowError::CheckpointError(_)), "{err:?}");

        // ROTATE_EVENT switching files with next_pos != 4 -> InvalidEvent.
        let mut s_rot = make_dummy_stream(4);
        s_rot.seen_initial_fde = true;
        let mut bad_offset = Vec::new();
        bad_offset.extend_from_slice(&120u64.to_le_bytes());
        bad_offset.extend_from_slice(b"mysql-bin.000002");
        let bad_offset_rot = make_raw_frame(event_type::ROTATE_EVENT, 0, &bad_offset);
        let offset_err = s_rot.process_frame(&bad_offset_rot).unwrap_err();
        assert!(
            matches!(offset_err, BinarrowError::InvalidEvent(_)),
            "{offset_err:?}"
        );
    }
}
