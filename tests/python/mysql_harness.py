from __future__ import annotations

import os
import pathlib
import socket
import subprocess
import tempfile
import time
from types import TracebackType

import binflow as bf


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _generate_tls_certs(cert_dir: pathlib.Path) -> tuple[pathlib.Path, pathlib.Path]:
    ca_key = cert_dir / "ca-key.pem"
    ca_pem = cert_dir / "ca.pem"
    srv_key = cert_dir / "server-key.pem"
    srv_csr = cert_dir / "server.csr"
    srv_cert = cert_dir / "server-cert.pem"
    ext_file = cert_dir / "ext.cnf"
    wrong_key = cert_dir / "wrong-key.pem"
    wrong_ca = cert_dir / "wrong-ca.pem"

    ext_file.write_text("subjectAltName=DNS:localhost\n")
    commands = [
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
            "-keyout", str(ca_key), "-out", str(ca_pem), "-subj", "/CN=BinflowPyCA",
        ],
        [
            "openssl", "req", "-newkey", "rsa:2048", "-nodes",
            "-keyout", str(srv_key), "-out", str(srv_csr), "-subj", "/CN=localhost",
        ],
        [
            "openssl", "x509", "-req", "-in", str(srv_csr),
            "-CA", str(ca_pem), "-CAkey", str(ca_key), "-CAcreateserial",
            "-out", str(srv_cert), "-days", "2", "-extfile", str(ext_file),
        ],
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
            "-keyout", str(wrong_key), "-out", str(wrong_ca), "-subj", "/CN=WrongPyCA",
        ],
    ]
    for cmd in commands:
        subprocess.run(cmd, check=True, capture_output=True)
    for p in (ca_key, ca_pem, srv_key, srv_cert, wrong_ca):
        os.chmod(p, 0o644)
    return ca_pem, wrong_ca


class DockerMySQL:
    """Context-managed ephemeral Docker MySQL 8.0/8.4 server with TLS and ROW/FULL/CRC32 binlog."""

    def __init__(self, image: str, *, suffix: str = "py") -> None:
        self.image = image
        self.port = _pick_free_port()
        self.container_name = f"binflow-{suffix}-{image.replace(':', '-')}-{os.getpid()}-{self.port}"
        self._tmpdir = tempfile.TemporaryDirectory(prefix="binflow-mysql-certs-")
        cert_dir = pathlib.Path(self._tmpdir.name)
        os.chmod(cert_dir, 0o755)
        self.ca_pem, self.wrong_ca_pem = _generate_tls_certs(cert_dir)

    def __enter__(self) -> DockerMySQL:
        subprocess.run(["docker", "rm", "-f", self.container_name], capture_output=True)
        subprocess.run(
            [
                "docker", "run", "-d", "--rm",
                "--name", self.container_name,
                "-p", f"127.0.0.1:{self.port}:3306",
                "-v", f"{self._tmpdir.name}:/certs:ro",
                "-e", "MYSQL_ROOT_PASSWORD=root_pw_init",
                self.image,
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
            ],
            check=True,
            capture_output=True,
        )
        self._wait_ready()
        self.exec_sql(
            """
            CREATE USER IF NOT EXISTS 'repl'@'%' IDENTIFIED WITH caching_sha2_password BY 'secret_pw_99';
            GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'repl'@'%';
            """
        )
        return self

    def init_shop_events(self) -> None:
        self.exec_sql(
            """
            CREATE DATABASE IF NOT EXISTS shop;
            CREATE TABLE IF NOT EXISTS shop.events (
                id INT UNSIGNED PRIMARY KEY,
                tag VARCHAR(64) CHARACTER SET utf8mb4,
                data LONGBLOB NULL
            ) ENGINE=InnoDB;
            FLUSH BINARY LOGS;
            """
        )

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        subprocess.run(["docker", "rm", "-f", self.container_name], capture_output=True)
        self._tmpdir.cleanup()

    def _wait_ready(self) -> None:
        deadline = time.monotonic() + 45.0
        while time.monotonic() < deadline:
            res = subprocess.run(
                [
                    "docker", "exec", self.container_name,
                    "mysqladmin", "ping", "-h", "127.0.0.1", "-uroot", "-proot_pw_init", "--silent",
                ],
                capture_output=True,
            )
            if res.returncode == 0:
                # Confirm SQL queries are accepted.
                check = subprocess.run(
                    [
                        "docker", "exec", self.container_name,
                        "mysql", "-h", "127.0.0.1", "-uroot", "-proot_pw_init", "-e", "SELECT 1;",
                    ],
                    capture_output=True,
                )
                if check.returncode == 0:
                    return
            time.sleep(0.4)
        raise RuntimeError(f"Docker MySQL container {self.container_name} did not become ready")

    def dsn(self, host: str = "localhost") -> str:
        return f"mysql://repl:secret_pw_99@{host}:{self.port}"

    def exec_sql(self, sql: str) -> str:
        res = subprocess.run(
            [
                "docker", "exec", "-i", self.container_name,
                "mysql", "-N", "-B", "--max-allowed-packet=67108864",
                "-h", "127.0.0.1", "-uroot", "-proot_pw_init",
            ],
            input=sql.encode("utf-8"),
            capture_output=True,
        )
        if res.returncode != 0:
            raise RuntimeError(f"SQL failed: {res.stderr.decode('utf-8', errors='replace')}")
        return res.stdout.decode("utf-8")

    def binary_logs(self) -> list[tuple[str, int]]:
        out = self.exec_sql("SHOW BINARY LOGS;")
        logs: list[tuple[str, int]] = []
        for line in out.strip().splitlines():
            parts = line.split("\t")
            logs.append((parts[0], int(parts[1])))
        return logs


def has_marker_row(changes: bf.ChangeSet, table: str, marker_id: int) -> bool:
    for b in changes.batches:
        if b.table == table:
            for row in b.data.to_pylist():
                after = row["after"]
                if after is not None and after["id"] == marker_id:
                    return True
    return False


def collect_stream_until_marker(
    source: bf.MySQL,
    subscription: bf.Subscription,
    *,
    start: bf.Start,
    policy: bf.BatchPolicy,
    table: str = "orders",
    marker_id: int = 9999,
) -> list[bf.ChangeSet]:
    collected: list[bf.ChangeSet] = []
    with source.open(subscription, start=start, policy=policy) as stream:
        for cs in stream:
            collected.append(cs)
            if has_marker_row(cs, table, marker_id):
                break
    return collected
