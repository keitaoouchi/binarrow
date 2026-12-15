# binarrow

`binarrow` is a synchronous MySQL `8.0` and `8.4` binary log CDC engine written in Rust. It decodes committed transactions into Apache Arrow `RecordBatch` buffers for Python using the Arrow C Data Interface, and provides single-consumer durability helpers (`Pipeline`, `SQLiteStore`, `FileStore`, `ParquetSink`).

## Requirements

- **Python**: CPython 3.12+ with `pyarrow >= 26.0.1`
- **MySQL**: `8.0` or `8.4` (`caching_sha2_password`, InnoDB) with required global settings:
  - `binlog_format = ROW`
  - `binlog_row_image = FULL`
  - `binlog_row_metadata = FULL`
  - `binlog_checksum = CRC32`
- **Replication grants**: `REPLICATION SLAVE, REPLICATION CLIENT` on `*.*`, plus `SELECT` on replicated tables.

## Installation

Install from PyPI:

```bash
pip install binarrow
```

Or build a release wheel locally with [maturin](https://www.maturin.rs/):

```bash
maturin build --release --out dist
pip install dist/binarrow-*.whl
```

## Quickstart 1: managed `Pipeline` with `ParquetSink` and `SQLiteStore`

`Pipeline` strictly serializes execution on each committed `ChangeSet`:
`checkpoint.load() -> source.open() -> (next(stream) -> sink.write(cs) -> checkpoint.save(cs.next_checkpoint))* -> stream.close()`.

```python
from __future__ import annotations

import threading

import binarrow as ba
from binarrow.checkpoint import SQLiteStore
from binarrow.sinks import ParquetSink

sub = ba.Subscription(tables={"shop.orders": ("id", "status", "note")})
source = ba.MySQL(
    dsn="mysql://repl:secret_pw_99@localhost:3306",
    server_id=1001,
    log_epoch="prod-cluster-v1",
    tls_ca="/path/to/ca.pem",  # Omit only when verifying against bundled Mozilla WebPKI roots.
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

## Quickstart 2: manual transactional loop with `MySQL.open`

For downstream transactional databases where rows and checkpoints commit together atomically, iterate `MySQL.open(...)` directly:

```python
from __future__ import annotations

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
loaded = cp.load()
start: ba.Start = loaded if loaded is not None else ba.FilePosition("mysql-bin.000001", 4)

with src.open(sub, start=start, policy=ba.BatchPolicy(linger_ms=50)) as stream:
    for changes in stream:
        if changes.ddl is not None:
            print("DDL:", changes.ddl.database, changes.ddl.filename, changes.ddl.end_position)
        else:
            tx_rows = changes.transactions.to_pylist()
            span_rows = changes.spans.to_pylist()
            for tx in tx_rows:
                first_span = int(tx["first_span"])
                span_count = int(tx["span_count"])
                for span in span_rows[first_span : first_span + span_count]:
                    batch = changes.batches[int(span["batch_id"])]
                    row_slice = batch.data.slice(int(span["offset"]), int(span["length"]))
                    print(batch.database, batch.table, row_slice.num_rows)
        cp.save(changes.next_checkpoint)
```

## Supported column types at a glance

| MySQL type | Arrow type | Notes |
|---|---|---|
| `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT` (signed and unsigned) | `int8`..`int64` / `uint8`..`uint64` | `TINYINT(1)` maps to `int8`; `MEDIUMINT` widens to 32-bit |
| `CHAR`, `VARCHAR`, `TINYTEXT`, `TEXT`, `MEDIUMTEXT`, `LONGTEXT` (`utf8mb4`) | `utf8` (`pa.string()`) | UTF-8 validated; invalid UTF-8 raises `InvalidEvent` |
| `BINARY`, `VARBINARY`, `TINYBLOB`, `BLOB`, `MEDIUMBLOB`, `LONGBLOB` | `binary` (`pa.binary()`) | Raw bytes; also covers `CHARACTER SET binary` text columns |

All unsupported types raise `UnsupportedEvent` instead of converting lossily. See the [MySQL types and Arrow schemas](https://github.com/keitaoouchi/binarrow/blob/main/docs/types-and-schema.md) reference for full wire rules, two-level `op`/`before`/`after` nullability, and the three-case projection table (`DECIMAL`, `ENUM`, `SET` vs skippable types).

## Documentation

- [MySQL types and Arrow schemas](https://github.com/keitaoouchi/binarrow/blob/main/docs/types-and-schema.md): complete SQL-to-Arrow mapping, unsupported type matrix, projection rules, `ChangeSet` schemas, and byte budgets.
- [Python API and operations](https://github.com/keitaoouchi/binarrow/blob/main/docs/api-and-operations.md): DSN and TLS setup, `BatchPolicy`, custom `Sink` / `CheckpointStore` adapters, `ParquetSink` layout, and exception recovery.
- [Benchmark baseline](https://github.com/keitaoouchi/binarrow/blob/main/benchmarks/results/README.md): Apple M4 Pro decode throughput, FFI overhead, live MySQL replay latency, and `perf_gate.py` paired statistical comparisons.

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/keitaoouchi/binarrow/blob/main/LICENSE-APACHE))
- MIT License ([LICENSE-MIT](https://github.com/keitaoouchi/binarrow/blob/main/LICENSE-MIT))

at your option.
