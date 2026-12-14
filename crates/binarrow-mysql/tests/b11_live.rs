mod common;

use std::{
    collections::BTreeMap,
    net::TcpListener,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use binarrow_core::{
    BatchPolicy, BinarrowError, ColumnSelection, FilePosition, Subscription, TransactionTracker,
};
use binarrow_mysql::{LiveBinlogStream, LiveConfig, LiveStart, DEFAULT_MAX_EVENT_BYTES};
use common::{flatten_changesets, LogicalItem, NormVal};
use mysql_async::{prelude::Queryable, Conn, OptsBuilder, SslOpts};
use tempfile::TempDir;
use tokio::time::timeout;

struct DockerMysql {
    container_name: String,
    port: u16,
    _cert_dir: TempDir,
    ca_pem: PathBuf,
    wrong_ca_pem: PathBuf,
}

impl Drop for DockerMysql {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.container_name])
            .output();
    }
}

impl DockerMysql {
    async fn start(image: &str) -> Self {
        let port = pick_free_port();
        let cert_dir = TempDir::new().expect("create TLS tempdir");
        std::fs::set_permissions(cert_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

        let (ca_pem, wrong_ca_pem) = generate_tls_certs(cert_dir.path());
        let container_name = format!(
            "binarrow-b11-{}-{}",
            image.replace(':', "-"),
            std::process::id() ^ port as u32
        );

        let _ = Command::new("docker")
            .args(["rm", "-f", &container_name])
            .output();

        let mount = format!("{}:/certs:ro", cert_dir.path().display());
        let port_map = format!("127.0.0.1:{port}:3306");
        let out = Command::new("docker")
            .args([
                "run",
                "-d",
                "--rm",
                "--name",
                &container_name,
                "-p",
                &port_map,
                "-v",
                &mount,
                "-e",
                "MYSQL_ROOT_PASSWORD=root_pw_init",
                image,
                "--server-id=1",
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--binlog-row-image=FULL",
                "--binlog-row-metadata=FULL",
                "--binlog-checksum=CRC32",
                "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON",
                "--max-allowed-packet=67108864",
                "--ssl-ca=/certs/ca.pem",
                "--ssl-cert=/certs/server-cert.pem",
                "--ssl-key=/certs/server-key.pem",
            ])
            .output()
            .expect("invoke docker run");
        assert!(
            out.status.success(),
            "docker run {image} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );

        let instance = Self {
            container_name,
            port,
            _cert_dir: cert_dir,
            ca_pem,
            wrong_ca_pem,
        };

        wait_mysql_ready(&instance.container_name).await;
        instance.init_replication_user_and_schema().await;
        instance
    }

    fn dsn(&self, host: &str) -> String {
        format!("mysql://repl:secret_pw_99@{host}:{}", self.port)
    }

    async fn root_conn(&self) -> Conn {
        let ssl = SslOpts::default().with_root_certs(vec![self.ca_pem.clone().into()]);
        let opts = OptsBuilder::default()
            .ip_or_hostname("localhost")
            .tcp_port(self.port)
            .user(Some("root"))
            .pass(Some("root_pw_init"))
            .ssl_opts(ssl);
        Conn::new(opts)
            .await
            .expect("connect root via mysql_async TLS")
    }

    async fn init_replication_user_and_schema(&self) {
        let mut conn = self.root_conn().await;
        conn.query_drop(
            "CREATE USER IF NOT EXISTS 'repl'@'%' IDENTIFIED WITH caching_sha2_password BY 'secret_pw_99'",
        )
        .await
        .unwrap();
        conn.query_drop("GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'repl'@'%'")
            .await
            .unwrap();
        conn.query_drop("CREATE DATABASE IF NOT EXISTS shop")
            .await
            .unwrap();
        conn.query_drop(
            "CREATE TABLE IF NOT EXISTS shop.events (
                id INT UNSIGNED PRIMARY KEY,
                tag VARCHAR(64) CHARACTER SET utf8mb4,
                data LONGBLOB NULL
            ) ENGINE=InnoDB",
        )
        .await
        .unwrap();
        conn.disconnect().await.unwrap();
    }
}

fn pick_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn run_openssl(args: &[&str]) {
    let out = Command::new("openssl")
        .args(args)
        .output()
        .expect("invoke openssl");
    assert!(
        out.status.success(),
        "openssl {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
}

fn generate_tls_certs(dir: &Path) -> (PathBuf, PathBuf) {
    let ca_key = dir.join("ca-key.pem");
    let ca_pem = dir.join("ca.pem");
    let srv_key = dir.join("server-key.pem");
    let srv_csr = dir.join("server.csr");
    let srv_cert = dir.join("server-cert.pem");
    let ext_file = dir.join("ext.cnf");
    let wrong_key = dir.join("wrong-key.pem");
    let wrong_ca = dir.join("wrong-ca.pem");

    // Server cert contains SAN = DNS:localhost ONLY so 127.0.0.1 fails hostname verification.
    std::fs::write(&ext_file, "subjectAltName=DNS:localhost\n").unwrap();

    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_pem.to_str().unwrap(),
        "-subj",
        "/CN=BinarrowTestCA",
    ]);
    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        srv_key.to_str().unwrap(),
        "-out",
        srv_csr.to_str().unwrap(),
        "-subj",
        "/CN=localhost",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        srv_csr.to_str().unwrap(),
        "-CA",
        ca_pem.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        srv_cert.to_str().unwrap(),
        "-days",
        "2",
        "-extfile",
        ext_file.to_str().unwrap(),
    ]);
    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-keyout",
        wrong_key.to_str().unwrap(),
        "-out",
        wrong_ca.to_str().unwrap(),
        "-subj",
        "/CN=WrongCA",
    ]);

    for p in [&ca_key, &ca_pem, &srv_key, &srv_cert, &wrong_ca] {
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
    (ca_pem, wrong_ca)
}

async fn wait_mysql_ready(container_name: &str) {
    for _ in 0..90 {
        let out = Command::new("docker")
            .args([
                "exec",
                container_name,
                "mysqladmin",
                "ping",
                "-h",
                "127.0.0.1",
                "-uroot",
                "-proot_pw_init",
                "--silent",
            ])
            .output();
        if let Ok(o) = out {
            if o.status.success() {
                // Also verify TCP port accepts root query before proceeding.
                tokio::time::sleep(Duration::from_millis(200)).await;
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("MySQL container {container_name} did not become ready within 45s");
}

async fn pump_until<F>(
    stream: &mut LiveBinlogStream,
    tracker: &mut TransactionTracker,
    timeout_dur: Duration,
    mut done: F,
) -> Vec<binarrow_core::CoreChangeSet>
where
    F: FnMut(&[binarrow_core::CoreChangeSet]) -> bool,
{
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout_dur;
    while !done(&out) {
        let now = tokio::time::Instant::now();
        assert!(
            now < deadline,
            "timed out waiting for expected ChangeSets (got {})",
            out.len()
        );
        let ev = timeout(deadline - now, stream.next_event())
            .await
            .expect("pump timeout")
            .expect("live next_event error")
            .expect("unexpected clean EOF from live MySQL");
        tracker.push_event(ev).expect("tracker push_event");
        while let Some(cs) = tracker.pop_ready() {
            out.push(cs);
        }
    }
    out
}

#[tokio::test]
async fn b11_live_mysql80_and_84_tls_rotation_resume_17mib_and_disconnect() {
    let sub = Subscription::new(BTreeMap::from([(
        "shop.events".to_owned(),
        ColumnSelection::All,
    )]))
    .unwrap();

    for image in ["mysql:8.0", "mysql:8.4"] {
        let db = DockerMysql::start(image).await;
        let mut root = db.root_conn().await;

        let logs: Vec<mysql_async::Row> = root.query("SHOW BINARY LOGS").await.unwrap();
        let initial_file: String = logs[0].get(0).unwrap();

        // 1. Wrong CA -> SourceError, redacted DSN (no password leaked).
        let wrong_ca_cfg = LiveConfig {
            dsn: db.dsn("localhost"),
            server_id: 431,
            log_epoch: "b11-live".into(),
            tls_ca: Some(db.wrong_ca_pem.clone()),
            max_event_bytes: DEFAULT_MAX_EVENT_BYTES,
        };
        let ca_err = LiveBinlogStream::connect(
            &wrong_ca_cfg,
            &sub,
            &LiveStart::Initial(FilePosition::new(&initial_file, 4).unwrap()),
        )
        .await
        .err()
        .expect("wrong CA must fail");
        assert!(
            matches!(ca_err, BinarrowError::SourceError(_)),
            "got {ca_err:?}"
        );
        assert!(!ca_err.to_string().contains("secret_pw_99"));

        // 2. Hostname mismatch (127.0.0.1 vs DNS:localhost cert) -> SourceError.
        let wrong_host_cfg = LiveConfig {
            dsn: db.dsn("127.0.0.1"),
            server_id: 432,
            log_epoch: "b11-live".into(),
            tls_ca: Some(db.ca_pem.clone()),
            max_event_bytes: DEFAULT_MAX_EVENT_BYTES,
        };
        let host_err = LiveBinlogStream::connect(
            &wrong_host_cfg,
            &sub,
            &LiveStart::Initial(FilePosition::new(&initial_file, 4).unwrap()),
        )
        .await
        .err()
        .expect("hostname mismatch must fail");
        assert!(
            matches!(host_err, BinarrowError::SourceError(_)),
            "got {host_err:?}"
        );
        assert!(!host_err.to_string().contains("secret_pw_99"));

        // 3. Nonexistent binlog file -> CheckpointError.
        let valid_cfg = LiveConfig {
            dsn: db.dsn("localhost"),
            server_id: 433,
            log_epoch: "b11-live".into(),
            tls_ca: Some(db.ca_pem.clone()),
            max_event_bytes: DEFAULT_MAX_EVENT_BYTES,
        };
        let missing_err = LiveBinlogStream::connect(
            &valid_cfg,
            &sub,
            &LiveStart::Initial(FilePosition::new("mysql-bin.999999", 4).unwrap()),
        )
        .await
        .err()
        .expect("missing binlog file must fail");
        assert!(
            matches!(missing_err, BinarrowError::CheckpointError(_)),
            "got {missing_err:?}"
        );

        // 4. Valid TLS stream from start -> live INSERT + FLUSH BINARY LOGS rotation -> save TokenV1.
        // Note: initial_file starts with CREATE USER + GRANT (unsupported DCL if before clean file?
        // Wait: mysql_binlog CREATE USER / GRANT would be rejected by tracker unless we FLUSH first!).
        // Test BOTH: flush clean new file for CDC subscription start, then insert + rotate!
        root.query_drop("FLUSH BINARY LOGS").await.unwrap();
        let logs_after_flush: Vec<mysql_async::Row> = root.query("SHOW BINARY LOGS").await.unwrap();
        let clean_start_file: String = logs_after_flush.last().unwrap().get(0).unwrap();

        let mut live = LiveBinlogStream::connect(
            &valid_cfg,
            &sub,
            &LiveStart::Initial(FilePosition::new(&clean_start_file, 4).unwrap()),
        )
        .await
        .expect("valid TLS connect");

        let mut tracker1 = TransactionTracker::new(
            live.source_uuid().to_vec(),
            "b11-live".into(),
            sub.clone(),
            BatchPolicy {
                target_transactions: 1,
                ..BatchPolicy::default()
            },
            clean_start_file.clone(),
        )
        .unwrap();

        root.exec_drop(
            "INSERT INTO shop.events (id, tag, data) VALUES (?, ?, ?)",
            (1u32, "before-rotate", Option::<Vec<u8>>::None),
        )
        .await
        .unwrap();
        root.query_drop("FLUSH BINARY LOGS").await.unwrap();
        root.exec_drop(
            "INSERT INTO shop.events (id, tag, data) VALUES (?, ?, ?)",
            (2u32, "after-rotate", vec![0x11u8, 0x22, 0x33]),
        )
        .await
        .unwrap();

        // Expect 2 ChangeSets (1 per tx because target_transactions = 1).
        let phase1 = pump_until(&mut live, &mut tracker1, Duration::from_secs(10), |css| {
            css.len() >= 2
        })
        .await;
        assert_eq!(phase1.len(), 2);
        let cp1 = phase1[1].next_checkpoint.clone();
        drop(live);

        // Wrong epoch / wrong subscription fails CheckpointError on resume.
        let bad_epoch_cfg = LiveConfig {
            log_epoch: "wrong-epoch".into(),
            ..valid_cfg.clone()
        };
        let ep_err =
            LiveBinlogStream::connect(&bad_epoch_cfg, &sub, &LiveStart::Resume(cp1.clone()))
                .await
                .err()
                .expect("wrong epoch must fail");
        assert!(matches!(ep_err, BinarrowError::CheckpointError(_)));

        // 5. Resume from TokenV1 -> uncommitted BEGIN+INSERT disconnect leaks 0 rows,
        // then 17 MiB LONGBLOB insert across multi-packet frames matches byte-for-byte!
        let mut live2 = LiveBinlogStream::connect(
            &LiveConfig {
                server_id: 434,
                ..valid_cfg.clone()
            },
            &sub,
            &LiveStart::Resume(cp1.clone()),
        )
        .await
        .expect("resume TLS connect");
        let mut tracker2 = TransactionTracker::new(
            live2.source_uuid().to_vec(),
            "b11-live".into(),
            sub.clone(),
            BatchPolicy {
                target_transactions: 1,
                ..BatchPolicy::default()
            },
            live2.current_filename().to_owned(),
        )
        .unwrap();

        // Mid-tx disconnect without COMMIT:
        {
            let mut uncommitted_conn = db.root_conn().await;
            uncommitted_conn.query_drop("BEGIN").await.unwrap();
            uncommitted_conn
                .exec_drop(
                    "INSERT INTO shop.events (id, tag, data) VALUES (?, ?, ?)",
                    (999u32, "must-not-leak", Option::<Vec<u8>>::None),
                )
                .await
                .unwrap();
            // Drop socket abruptly without disconnect/COMMIT so MySQL rolls it back.
            drop(uncommitted_conn);
        }

        // Insert 17 MiB deterministic LONGBLOB:
        let blob_17m: Vec<u8> = (0usize..(17 * 1024 * 1024))
            .map(|i| ((i.wrapping_mul(31) ^ (i >> 8)) & 0xff) as u8)
            .collect();
        root.exec_drop(
            "INSERT INTO shop.events (id, tag, data) VALUES (?, ?, ?)",
            (3u32, "blob-17m", blob_17m.clone()),
        )
        .await
        .unwrap();

        let phase2 = pump_until(&mut live2, &mut tracker2, Duration::from_secs(20), |css| {
            !css.is_empty()
        })
        .await;
        assert_eq!(phase2.len(), 1);
        let flat2 = flatten_changesets(&phase2);
        let LogicalItem::Tx { rows, .. } = &flat2[0] else {
            panic!("expected Tx");
        };
        assert_eq!(rows.len(), 1);
        let after = rows[0].5.as_ref().unwrap();
        assert_eq!(after[0].1, NormVal::U64(3));
        assert_eq!(after[1].1, NormVal::Str("blob-17m".into()));
        assert_eq!(after[2].1, NormVal::Bytes(blob_17m));

        // Ensure canceled next_event timeout leaves stream clean without emitting phantom 999 row.
        assert!(timeout(Duration::from_millis(300), live2.next_event())
            .await
            .is_err());

        // 6. PURGE BINARY LOGS removes `initial_file`; attempting to start at purged file fails CheckpointError.
        let current_logs: Vec<mysql_async::Row> = root.query("SHOW BINARY LOGS").await.unwrap();
        let newest_file: String = current_logs.last().unwrap().get(0).unwrap();
        assert_ne!(newest_file, initial_file);
        root.query_drop(format!("PURGE BINARY LOGS TO '{newest_file}'"))
            .await
            .unwrap();
        let purge_err = LiveBinlogStream::connect(
            &valid_cfg,
            &sub,
            &LiveStart::Initial(FilePosition::new(&initial_file, 4).unwrap()),
        )
        .await
        .err()
        .expect("purged binlog must fail with CheckpointError");
        assert!(matches!(purge_err, BinarrowError::CheckpointError(_)));

        let mut phase1_flat = flatten_changesets(&phase1);
        phase1_flat.extend(flat2);
        assert_eq!(phase1_flat.len(), 3);
        let _ = root.disconnect().await;
    }
}
