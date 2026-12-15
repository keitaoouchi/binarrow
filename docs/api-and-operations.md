# Python API and operations

This guide explains how to configure `MySQL`, choose between `Pipeline` and `MySQL.open`, manage checkpoints and sinks safely, and handle runtime exceptions.

## Choose an ingestion mode

Pick the API entrypoint that matches how your destination commits state:

| Use case | Entrypoint | Who saves checkpoints | Delivery guarantee |
|---|---|---|---|
| Write CDC history to local Parquet files | `Pipeline` + `ParquetSink` + `SQLiteStore` | `Pipeline` | At-least-once; deduplicate with `(tx_key, tx_row_ordinal)` |
| Connect an existing synchronous writer | `Pipeline` + custom `Sink` + `CheckpointStore` | `Pipeline` | At-least-once; deduplicate in writer |
| Commit rows and checkpoint in one downstream database transaction | `MySQL.open` -> `Stream` | Application code | Exactly-once in downstream transactional databases |

## Connect to MySQL with TLS and `log_epoch`

Configure `MySQL` with explicit identity and transport settings:

- **`dsn`**: MySQL connection URL using `mysql://user:password@host:port[?ssl-mode=...]`. Percent-encode special characters in credentials and bracket IPv6 hosts (`mysql://repl:pw@\[::1\]:3306`). Supported query keys are `ssl-mode` / `ssl_mode` with values `REQUIRED`, `VERIFY_CA`, `VERIFY_IDENTITY`, or `DISABLED`. Unknown query parameters or NUL bytes raise `SourceError`. `binarrow` redacts passwords and raw query parameters from `Debug` representations.
- **`server_id`**: unique positive 32-bit integer (`1` to `4,294,967,295`) not colliding with other replicas on the same MySQL primary.
- **`log_epoch`**: non-empty fixed string naming the source cluster log timeline. Keep the same `log_epoch` across normal restarts and binlog file rotations. Change `log_epoch` only when rebuilding the source binlog history (for example, after a point-in-time restore or failover to a server with a different binlog stream) so old checkpoint tokens are rejected cleanly.
- **`tls_ca`**: optional filesystem path to a PEM certificate bundle. When set, `binarrow` verifies the server certificate against that CA file and checks certificate hostname or IP SANs via `rustls`. When `None`, `binarrow` validates public server certificates against bundled Mozilla WebPKI root certificates (`webpki-roots`), not the host operating system certificate store. Supply `tls_ca` explicitly for private or self-signed CAs. Setting `tls_ca` alongside `?ssl-mode=DISABLED` in `dsn` raises `SourceError`.

Required MySQL replication grants for the replication account:

```sql
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'repl'@'%';
GRANT SELECT ON shop.* TO 'repl'@'%';
```

## Initial start, checkpoint tokens, and restarts

Pass `start` as either a `FilePosition` or a previously saved opaque `bytes` token:

- **First start**: pass `FilePosition(filename="mysql-bin.000001", position=4)`. Only byte offset `4` (immediately after the 4-byte binlog file header) is permitted for `FilePosition`. Non-basename paths containing `/`, `\`, `.`, `..`, or NUL bytes raise `ValueError`.
- **Resume**: pass the exact `bytes` value returned by `ChangeSet.next_checkpoint` (loaded from `CheckpointStore.load()`). Do not pass an empty `bytes` value (`b""` raises `CheckpointError`).

Checkpoint tokens use a CRC32-protected binary format (`BAC1`) bound to four values:

1. Source MySQL `server_uuid`.
2. `log_epoch`.
3. Canonical `Subscription` hash (table names, column selection mode, and projected column order).
4. Binlog file basename and next byte offset.

Changing `server_uuid`, `log_epoch`, subscribed tables, or column projections causes `CheckpointError` on resume. Resetting and migrating checkpoints across schema or subscription changes requires application-level coordination in v0.1; `binarrow` never silently drops queued changes or rewrites old tokens.

## `BatchPolicy` defaults and commit boundaries

`BatchPolicy` controls soft batch accumulation targets and hard memory bounds:

| Field | Default | Minimum | Description |
|---|---|---|---|
| `target_rows` | `8192` | `1` | Soft target decoded row count per emitted `ChangeSet` |
| `target_bytes` | `8388608` (8 MiB) | `1` | Soft target buffered payload/builder size per emitted `ChangeSet` |
| `target_transactions` | `1024` | `1` | Soft target committed transactions per emitted `ChangeSet` |
| `linger_ms` | `100` | `0` | Maximum milliseconds to hold buffered committed transactions after the first transaction in a batch commits |
| `max_event_bytes` | `67108864` (64 MiB) | `19` | Hard pre-allocation cap for a single wire binlog event |
| `max_builder_bytes` | `268435456` (256 MiB) | `1` | Hard pre-allocation cap for buffered Arrow builders and transaction staging |

Behavior guarantees:

- `binarrow` never emits half-committed transactions. Every `ChangeSet` ends on an exact `XID_EVENT` or standalone `DDL` boundary.
- `ROLLBACK` statements and rolled-back transactions are discarded internally and never enter `ChangeSet`.
- If an event batch stops cleanly when `linger_ms` expires, `binarrow` flushes buffered committed transactions immediately without waiting for `target_rows`.

## `Stream` and `Pipeline` concurrency rules

`Stream` is strictly single-consumer:

- Calling `next(stream)` concurrently from two Python threads raises `RuntimeError`.
- Calling `stream.close()` from another thread unblocks a waiting `next(stream)` cleanly. `close()` is idempotent. After closure, `next(stream)` raises `StopIteration`.
- Exiting `with source.open(...) as stream:` closes the replication stream and joins the background reader thread cleanly.

`Pipeline` wraps the lifecycle `checkpoint.load() -> source.open() -> loop(next -> sink.write -> checkpoint.save) -> stream.close()`:

- Call `Pipeline.run()` once per `Pipeline` instance. Calling `run()` a second time raises `RuntimeError`.
- Call `Pipeline.stop()` from another thread or signal handler to request a clean shutdown. If `sink.write(changes)` is already executing when `stop()` is called, `Pipeline` waits for `sink.write(changes)` and `checkpoint.save(changes.next_checkpoint)` to finish before returning. If `next(stream)` is waiting for MySQL events, `stop()` closes the stream immediately.
- Exceptions raised by `source`, `sink.write`, or `checkpoint` propagate out of `Pipeline.run()`. Failure exits via exception rather than returning normally.

## Custom `Sink` and `CheckpointStore` adapters

Both `Sink` and `CheckpointStore` are `typing.Protocol` interfaces. Your classes do not need inheritance or registration:

```python
from __future__ import annotations

from collections.abc import Callable

import binarrow as ba


class InMemoryCheckpoint:
    def __init__(self) -> None:
        self.token: bytes | None = None

    def load(self) -> bytes | None:
        return self.token

    def save(self, checkpoint: bytes, /) -> None:
        if not checkpoint:
            raise ba.CheckpointError("checkpoint must not be empty")
        self.token = checkpoint


class FunctionSink:
    def __init__(self, handler: Callable[[ba.ChangeSet], None]) -> None:
        self._handler = handler

    def write(self, changes: ba.ChangeSet, /) -> None:
        self._handler(changes)


def run_with_adapters(source: ba.MySQL, sub: ba.Subscription) -> None:
    store: ba.CheckpointStore = InMemoryCheckpoint()
    sink: ba.Sink = FunctionSink(lambda cs: None)
    pipe = ba.Pipeline(
        source=source,
        subscription=sub,
        initial_start=ba.FilePosition("mysql-bin.000001", 4),
        sink=sink,
        checkpoint=store,
        policy=ba.BatchPolicy(target_transactions=64, linger_ms=50),
    )
    pipe.stop()
    pipe.run()
```

Protocol rules callers must satisfy:

- `Sink.write(changes, /)` and `CheckpointStore.save(checkpoint, /)` use positional-only arguments in `Pipeline`.
- `Sink.write` must persist `changes` synchronously before returning. Enqueueing work onto an asynchronous background queue and returning immediately breaks at-least-once durability because `Pipeline` saves `changes.next_checkpoint` right after `write` returns.
- `Sink.write` must accept standalone DDL batches (`changes.ddl is not None`) and empty-progress commits (`changes.batches == ()` with `changes.transactions.num_rows >= 1`).
- `CheckpointStore.save` must persist checkpoints atomically per key and allow idempotent re-saves of the same bytes.
- Built-in `SQLiteStore`, `FileStore`, and `ParquetSink` require **single-writer ownership** for each `(path, key)` or target directory. Multi-writer coordination such as leader locks or leases belongs outside the library.

### Deterministic deduplication keys

Because a crash between `sink.write(changes)` and `checkpoint.save(changes.next_checkpoint)` re-delivers committed transactions on restart (potentially grouped into different `BatchPolicy` batch sizes), always deduplicate using:

- **Row changes**: `(tx_key, tx_row_ordinal)` per subscription, where `tx_key` is read from `ChangeSet.transactions["tx_key"]` and `tx_row_ordinal` counts emitted rows (`0, 1, 2, ...`) while iterating spans inside that transaction. Never use `(batch_id, offset)` as a persistent primary key.
- **Standalone DDL**: `(ddl.filename, ddl.end_position)`.

## `ParquetSink` storage format

`ParquetSink` never executes DDL SQL statements automatically; it records them alongside data attempts in an append-only attempt directory structure:

```text
<root>/
  manifest.json
  attempts/
    00000001_<uuid>/
      transactions.parquet
      spans.parquet
      batches/
        0000.parquet
        0001.parquet
    00000002_<uuid>/
      ddl.json
```

Readers must parse `<root>/manifest.json` (`schema_version == 1`) and read only the paths listed inside `manifest.json["attempts"]`. Never recursively glob `<root>/attempts/`, because crashed writes can leave unpublished temporary files or orphaned attempt directories outside `manifest.json`. Both Parquet writes and `manifest.json` updates sync files and parent directories before `os.replace`.

## Exception reference and operator actions

All domain exceptions inherit from `BinarrowError`:

| Exception | Cause | Recommended operator action |
|---|---|---|
| `SourceError` | Network failure, TLS handshake or certificate error, bad credentials, invalid DSN, or wrong MySQL server settings | Inspect network, TLS CA bundle, MySQL grants, and server binlog settings; restart from the last saved checkpoint |
| `CheckpointError` | Corrupt token, wrong `log_epoch`, changed `Subscription`, different `server_uuid`, or purged binlog position | Verify checkpoint file integrity, `log_epoch`, and `SHOW BINARY LOGS`; do not silently fall back to `FilePosition` |
| `SchemaMismatch` | Subscribed column missing from `TABLE_MAP_EVENT`, omitted primary key in projection, or column count mismatch | Align `Subscription` column projection with table DDL and re-initialize checkpoints if schema changed |
| `UnsupportedEvent` | Unsupported column type selected (`DECIMAL`/`ENUM`/`SET` on subscribed table), compression (`binlog_transaction_compression=ON`), `MINIMAL` image/metadata, `PARTIAL_UPDATE_ROWS_EVENT`, event > `max_event_bytes`, `XA_PREPARE_LOG_EVENT`, or non-DDL `QUERY_EVENT` | Adjust `Subscription`, `max_event_bytes`, or MySQL configuration; do not skip past the failing offset without fixing root cause |
| `InvalidEvent` | Corrupt CRC32, invalid UTF-8 in `utf8mb4` data, NULL bit on `NOT NULL` column, malformed framing, or unexpected EOF mid-transaction | Inspect source binlog health or disk corruption; verify source integrity before resuming |
| `TransactionTooLarge` | Single MySQL transaction exceeds `BatchPolicy.max_builder_bytes` or Arrow's 32-bit string/binary column limit | Raise `max_builder_bytes` (up to Arrow's `2 GiB - 1` per-column per-batch limit) or split upstream transactions |
| `BatchBudgetExceeded` | Accumulating additional transactions in one `ChangeSet` would exceed `max_builder_bytes` or Arrow's 32-bit buffer limit | Resume from the last saved checkpoint with smaller batch targets such as `BatchPolicy(target_transactions=1)` |

## Out of scope in v0.1

The following capabilities are not included in v0.1:

- `DECIMAL`, `FLOAT`/`DOUBLE`, temporal (`DATE`, `TIME`, `DATETIME`, `TIMESTAMP`, `YEAR`), `BIT`, `JSON`, `GEOMETRY`, `VECTOR`, `ENUM`, `SET`, and non-`utf8mb4` character sets.
- `binlog_row_image=MINIMAL` / `NOBLOB`, `binlog_transaction_compression=ON`, and `PARTIAL_UPDATE_ROWS_EVENT`.
- `XA` prepared/external transactions.
- Multi-host GTID-set failover resume (reading from a GTID-enabled MySQL server by `(filename, position)` is supported).
- Initial table snapshots, asynchronous `asyncio` streams, cloud object-store sinks, and automatic checkpoint migration across schema changes.
