# binarrow (`0.1.0` / `v0.1rc1`)

Synchronous MySQL 8.0 / 8.4 binary log CDC engine written in Rust, delivering committed transactions to Python as Apache Arrow `RecordBatch`es via the Arrow C Data Interface alongside single-consumer durability adapters (`Pipeline`, `SQLiteStore`, `FileStore`, `ParquetSink`).

## Requirements

- **Python**: CPython 3.12+ with `pyarrow >= 26.0.1`
- **MySQL**: `8.0` or `8.4` (`caching_sha2_password`, InnoDB) with required global configuration:
  - `binlog_format = ROW`
  - `binlog_row_image = FULL`
  - `binlog_row_metadata = FULL`
  - `binlog_checksum = CRC32`
- **Replication grants** on the replication user: `REPLICATION SLAVE, REPLICATION CLIENT, SELECT` (on replicated tables).

## Installation

```bash
pip install binarrow
```

Or build a release wheel locally with [maturin](https://www.maturin.rs/):

```bash
maturin build --release --out dist
pip install dist/binarrow-*.whl
```

## Quickstart 1: Managed `Pipeline` with `ParquetSink` & `SQLiteStore`

`Pipeline` strictly serializes execution on each committed `ChangeSet`:
`checkpoint.load() -> source.open() -> (next(stream) -> sink.write(cs) -> checkpoint.save(cs.next_checkpoint))* -> stream.close()`.

```python
import threading
import binarrow as ba
from binarrow.checkpoint import SQLiteStore
from binarrow.sinks import ParquetSink

sub = ba.Subscription(tables={"shop.orders": ("id", "status", "note")})
source = ba.MySQL(
    dsn="mysql://repl:secret_pw_99@localhost:3306",
    server_id=1001,
    log_epoch="prod-cluster-v1",
    tls_ca="/path/to/ca.pem",  # omit only when using Mozilla WebPKI public CAs
)
policy = ba.BatchPolicy(target_rows=8192, target_transactions=1024, linger_ms=100)

pipe = ba.Pipeline(
    source=source,
    subscription=sub,
    initial_start=ba.FilePosition("mysql-bin.000001", 4),
    sink=ParquetSink("./cdc_out"),
    checkpoint=SQLiteStore("./checkpoints.db", key="orders-v1"),
    policy=policy,
)

# Call pipe.stop() from another thread or signal handler to drain cleanly.
timer = threading.Timer(10.0, pipe.stop)
timer.daemon = True
timer.start()
pipe.run()
```

### Delivery & Checkpoint Semantics

- **At-least-once across restarts**: `ParquetSink` writes isolated `attempts/<seq>_<id>/` directories and publishes atomically via `manifest.json` before `checkpoint.save(...)`. If a crash occurs after `sink.write()` and before `checkpoint.save()` completes, restarting re-delivers from the last saved token.
- **Deterministic deduplication keys**:
  - Data rows: `(tx_key, tx_row_ordinal)` within a subscription (`tx_key` is invariant under `BatchPolicy` re-batching).
  - Standalone `DDL`: `(filename, end_position)`.
- **Single-writer rule**: `SQLiteStore`, `FileStore`, and `ParquetSink` all assume **at most one writer process/instance** at a time for a given target path / `(path, key)`. Multi-writer leader election/fencing is outside the library boundary.

## Quickstart 2: Manual Transactional Loop (`MySQL.open`)

For downstream transactional databases where data and checkpoint offsets commit together atomically, iterate `MySQL.open(...)` directly:

```python
import binarrow as ba
from binarrow.checkpoint import FileStore

sub = ba.Subscription(tables={"shop.orders": None})
src = ba.MySQL(
    dsn="mysql://repl:secret_pw_99@localhost:3306",
    server_id=1002,
    log_epoch="manual-v1",
    tls_ca="/path/to/ca.pem",
)
cp = FileStore("./orders.cp")
start: ba.Start = cp.load() or ba.FilePosition("mysql-bin.000001", 4)

with src.open(sub, start=start, policy=ba.BatchPolicy(linger_ms=50)) as stream:
    for changes in stream:
        if changes.ddl is not None:
            # Standalone DDL event (batches, transactions, spans are empty)
            print("DDL:", changes.ddl.database, changes.ddl.filename, changes.ddl.end_position)
        else:
            for batch in changes.batches:
                # Arrow RecordBatch with columns: op (uint8), before (struct), after (struct)
                print(batch.database, batch.table, batch.data.num_rows)
        cp.save(changes.next_checkpoint)
```

## TLS Notes

- Passing `tls_ca="/path/to/ca.pem"` verifies certificates against that PEM root bundle and enforces certificate hostname/IP SAN matching via `rustls` (`ring` crypto provider).
- Passing `tls_ca=None` (default) verifies public server certificates against bundled Mozilla WebPKI roots (`webpki-roots`), **not** local operating-system keychains. Supply `tls_ca` explicitly when connecting to servers with private or self-signed CAs.
- Use `?ssl-mode=DISABLED` in `dsn` only on trusted loopback development setups; `tls_ca` cannot be combined with `ssl-mode=DISABLED`.

## Supported Types & v0.1 Scope

- **Supported Column Types**:
  - `TINYINT` (`int8`/`uint8` — `TINYINT(1)` is never coerced to `bool`), `SMALLINT` (`int16`/`uint16`), `MEDIUMINT` (`int32`/`uint32`), `INT` (`int32`/`uint32`), `BIGINT` (`int64`/`uint64`)
  - `VARCHAR`, `CHAR`, `TINYTEXT`, `TEXT`, `MEDIUMTEXT`, `LONGTEXT` with `utf8mb4` collation (`utf8`)
  - `VARBINARY`, `BINARY`, `TINYBLOB`, `BLOB`, `MEDIUMBLOB`, `LONGBLOB` (`binary`)
- **Explicitly Unsupported in v0.1** (raise typed `BinarrowError` subclasses rather than silently misdecoding):
  - `DECIMAL`, `ENUM`, `SET` always raise `UnsupportedEvent` on subscribed tables; `FLOAT`/`DOUBLE`, temporal (`DATE`, `TIME`, `DATETIME`, `TIMESTAMP`, `YEAR`), `BIT`, `JSON`, `GEOMETRY`, `VECTOR`, and non-`utf8mb4` non-binary strings raise `UnsupportedEvent` when included in a subscription (they can be skipped only if omitted under column projection)
  - `PARTIAL_UPDATE_ROWS_EVENT` and `MINIMAL` row images raise `UnsupportedEvent`
  - `TRANSACTION_PAYLOAD_EVENT` compressed binlog payloads (`binlog_transaction_compression=ON`) raise `UnsupportedEvent` pre-decompression
  - `XA` prepared/external transactions (`XA_PREPARE_LOG_EVENT`) raise `UnsupportedEvent`
  - Schema/position/budget violations raise `SchemaMismatch`, `CheckpointError`, `InvalidEvent`, `TransactionTooLarge`, `BatchBudgetExceeded`, or `SourceError`
  - `GTID`-set failover resume (reading from a GTID-enabled MySQL server by `(file, position)` works; multi-host GTID-set resume is post-v0.1)
  - `asyncio` API, cloud object-store sinks, initial table snapshot, and automatic checkpoint migration across schema changes

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
