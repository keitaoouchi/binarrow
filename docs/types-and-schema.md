# MySQL types and Arrow schemas

This reference defines the exact mapping between MySQL binlog types, `Subscription` projections, Apache Arrow schemas, and `ChangeSet` outputs in `binarrow` v0.1.

## Quick contract summary for code and agents

Verify these invariants before writing downstream schemas or consumers:

- **Integer types**: all `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, and `BIGINT` columns map to matching signed or unsigned Arrow integers. `TINYINT(1)` maps to `int8`, never `bool`.
- **String and binary types**: `CHAR`, `VARCHAR`, and `*TEXT` map to Arrow `utf8` only when the column uses a `utf8mb4` collation. `BINARY`, `VARBINARY`, `*BLOB`, and `CHARACTER SET binary` strings map to Arrow `binary`.
- **Unsupported types**: `binarrow` never casts or stringifies unsupported types silently. Selecting an unsupported column raises `UnsupportedEvent`. `DECIMAL`, `ENUM`, and `SET` raise `UnsupportedEvent` even when projected out on a subscribed table, while other unsupported types can be excluded by projection or left on unsubscribed tables.
- **Row representation**: each `TableBatch.data` `RecordBatch` has three top-level columns: non-null `op` (`uint8`), nullable struct `before`, and nullable struct `after`. Both structs share the subscribed child column projection and nullability.
- **Nullability rule**: struct validity records whether a row image exists (`before` is `NULL` on inserts, `after` is `NULL` on deletes, both are valid on updates). Child column `NULL` inside a valid struct represents SQL `NULL`.
- **Commit ordering**: rows within `TableBatch.data` are grouped by table and schema. Replay exact transaction commit order across tables using `ChangeSet.transactions` and `ChangeSet.spans`.
- **DDL separation**: standalone DDL statements arrive alone in a `ChangeSet` with `ddl` set, empty `batches`, and zero-row `transactions` and `spans`.

## Required MySQL server settings

MySQL `8.0` and `8.4` must run InnoDB with the following global replication configuration. The live stream checks these variables before issuing `COM_BINLOG_DUMP`.

| Server variable | Required value | Purpose | Exception on violation |
|---|---|---|---|
| `binlog_format` | `ROW` | Emits row images instead of statement DML | `SourceError` or `UnsupportedEvent` |
| `binlog_row_image` | `FULL` | Includes complete before/after bitmaps on every row event, including unsubscribed tables | `SourceError` or `UnsupportedEvent` |
| `binlog_row_metadata` | `FULL` | Includes column names, integer signedness, charset IDs, and primary keys in `TABLE_MAP_EVENT` | `SourceError` or `UnsupportedEvent` |
| `binlog_checksum` | `CRC32` | Appends a verified 4-byte CRC32 trailer to every binlog event | `SourceError` or `InvalidEvent` |
| `binlog_transaction_compression` | `OFF` | Prevents compressed `TRANSACTION_PAYLOAD_EVENT` (type `40`) frames | `UnsupportedEvent` |
| `binlog_row_value_options` | `''` (empty) | Prevents `PARTIAL_UPDATE_ROWS_EVENT` (type `39`) partial JSON updates | `UnsupportedEvent` |

## Supported MySQL column types

| MySQL SQL type | Modifier or charset | Binlog `ColumnType` | Wire encoding | Arrow `DataType` | PyArrow type | Python scalar (`to_pylist`) | Range and decoding rules |
|---|---|---|---|---|---|---|---|
| `TINYINT`, `TINYINT(1)`, `BOOL`, `BOOLEAN` | Signed | `MYSQL_TYPE_TINY` | 1-byte signed | `Int8` | `pa.int8()` | `int` | `-128` to `127`. `TINYINT(1)` and `BOOL` keep `int8` integers; display width does not produce `bool`. |
| `TINYINT UNSIGNED` | Unsigned | `MYSQL_TYPE_TINY` | 1-byte unsigned | `UInt8` | `pa.uint8()` | `int` | `0` to `255`. |
| `SMALLINT` | Signed | `MYSQL_TYPE_SHORT` | 2-byte little-endian | `Int16` | `pa.int16()` | `int` | `-32,768` to `32,767`. |
| `SMALLINT UNSIGNED` | Unsigned | `MYSQL_TYPE_SHORT` | 2-byte little-endian | `UInt16` | `pa.uint16()` | `int` | `0` to `65,535`. |
| `MEDIUMINT` | Signed | `MYSQL_TYPE_INT24` | 3-byte little-endian | `Int32` | `pa.int32()` | `int` | `-8,388,608` to `8,388,607`. Sign-extended from 24 bits into `Int32`. |
| `MEDIUMINT UNSIGNED` | Unsigned | `MYSQL_TYPE_INT24` | 3-byte little-endian | `UInt32` | `pa.uint32()` | `int` | `0` to `16,777,215`. Zero-extended from 24 bits into `UInt32`. |
| `INT`, `INTEGER` | Signed | `MYSQL_TYPE_LONG` | 4-byte little-endian | `Int32` | `pa.int32()` | `int` | `-2,147,483,648` to `2,147,483,647`. |
| `INT UNSIGNED`, `INTEGER UNSIGNED` | Unsigned | `MYSQL_TYPE_LONG` | 4-byte little-endian | `UInt32` | `pa.uint32()` | `int` | `0` to `4,294,967,295`. |
| `BIGINT` | Signed | `MYSQL_TYPE_LONGLONG` | 8-byte little-endian | `Int64` | `pa.int64()` | `int` | `-9,223,372,036,854,775,808` to `9,223,372,036,854,775,807`. |
| `BIGINT UNSIGNED` | Unsigned | `MYSQL_TYPE_LONGLONG` | 8-byte little-endian | `UInt64` | `pa.uint64()` | `int` | `0` to `18,446,744,073,709,551,615`. |
| `CHAR(N)`, `VARCHAR(N)` | `utf8mb4` collation | `MYSQL_TYPE_STRING`, `MYSQL_TYPE_VARCHAR`, `MYSQL_TYPE_VAR_STRING` | 1- or 2-byte length + bytes | `Utf8` | `pa.string()` | `str` | Validated UTF-8 (`InvalidEvent` on invalid UTF-8). Preserves the exact bytes recorded in the binlog. |
| `TINYTEXT`, `TEXT`, `MEDIUMTEXT`, `LONGTEXT` | `utf8mb4` collation | `MYSQL_TYPE_TINY_BLOB`, `MYSQL_TYPE_BLOB`, `MYSQL_TYPE_MEDIUM_BLOB`, `MYSQL_TYPE_LONG_BLOB` | 1-, 2-, 3-, or 4-byte length + bytes | `Utf8` | `pa.string()` | `str` | Validated UTF-8 (`InvalidEvent` on invalid UTF-8). Length prefix width comes from `TABLE_MAP_EVENT` metadata. |
| `BINARY(N)`, `VARBINARY(N)` | `binary` (charset ID `63`) | `MYSQL_TYPE_STRING`, `MYSQL_TYPE_VARCHAR`, `MYSQL_TYPE_VAR_STRING` | 1- or 2-byte length + bytes | `Binary` | `pa.binary()` | `bytes` | Raw byte slice. `BINARY(N)` preserves trailing `0x00` padding written by MySQL. |
| `TINYBLOB`, `BLOB`, `MEDIUMBLOB`, `LONGBLOB` | `binary` (charset ID `63`) | `MYSQL_TYPE_TINY_BLOB`, `MYSQL_TYPE_BLOB`, `MYSQL_TYPE_MEDIUM_BLOB`, `MYSQL_TYPE_LONG_BLOB` | 1-, 2-, 3-, or 4-byte length + bytes | `Binary` | `pa.binary()` | `bytes` | Raw byte slice. `CHAR`, `VARCHAR`, or `*TEXT` columns declared with `CHARACTER SET binary` also use charset ID `63` and map to `Binary`. |

Notes on MySQL metadata encoding:

- For `VARCHAR(N)` and `VARBINARY(N)`, MySQL selects a 1-byte length prefix when `max_byte_len < 256` and a 2-byte length prefix when `max_byte_len >= 256`. A `VARCHAR(100) CHARACTER SET utf8mb4` column has `max_byte_len = 400`, so its wire length prefix is 2 bytes even if every string stored is short.
- For `CHAR(N)` and `BINARY(N)`, MySQL stores the length prefix with the same 1-byte or 2-byte threshold based on maximum byte length. `binarrow` decodes this directly from `TABLE_MAP_EVENT` metadata without querying `INFORMATION_SCHEMA`.

## Unsupported MySQL column types and projection rules

The table below shows how `binarrow` handles unsupported column types in three positions: selected in the output, excluded by a column projection list on a subscribed table, or present only on an unsubscribed table.

| MySQL SQL type | Selected in `Subscription` | Excluded by projection on subscribed table | On unsubscribed table |
|---|---|---|---|
| `FLOAT`, `DOUBLE`, `REAL` | Raises `UnsupportedEvent` | Allowed (skipped on wire) | Allowed (table ignored) |
| `DATE`, `TIME`, `TIME(fsp)`, `DATETIME`, `DATETIME(fsp)`, `TIMESTAMP`, `TIMESTAMP(fsp)`, `YEAR` | Raises `UnsupportedEvent` | Allowed (skipped on wire) | Allowed (table ignored) |
| `BIT(M)` | Raises `UnsupportedEvent` | Allowed (skipped on wire) | Allowed (table ignored) |
| `JSON` | Raises `UnsupportedEvent` | Allowed when `binlog_row_value_options` is empty | Allowed when `binlog_row_value_options` is empty |
| `GEOMETRY`, spatial subtypes, `VECTOR` | Raises `UnsupportedEvent` | Allowed (skipped on wire) | Allowed (table ignored) |
| `CHAR`, `VARCHAR`, `*TEXT` with non-`utf8mb4` and non-`binary` charsets (`latin1`, `utf8mb3`, `ascii`, `sjis`, `gbk`) | Raises `UnsupportedEvent` | Allowed (skipped on wire) | Allowed (table ignored) |
| `DECIMAL(M, D)`, `NUMERIC(M, D)` | Raises `UnsupportedEvent` | Raises `UnsupportedEvent` | Allowed (table ignored) |
| `ENUM(...)`, `SET(...)` | Raises `UnsupportedEvent` | Raises `UnsupportedEvent` | Allowed (table ignored) |

Why `DECIMAL`, `ENUM`, and `SET` differ from other unsupported types:

- `binarrow` can skip fixed-width or standard length-prefixed unsupported columns without decoding them when a projection list omits them.
- Packed decimal representations (`DECIMAL` precision and scale bit math) and `ENUM` / `SET` integer-width wire layouts are not implemented in the fast wire skipper, so subscribed tables containing `DECIMAL`, `ENUM`, or `SET` raise `UnsupportedEvent` even if those columns are omitted from `Subscription`. Leaving those tables outside `Subscription` still works cleanly because unsubscribed tables are ignored before compiling column plans.

## `Subscription` column projection rules

Create a `Subscription` with a non-empty mapping from `"database.table"` strings to `None` or a non-empty sequence of column names:

- **Table key format**: every key must contain two non-empty parts joined by a single `.` (`"shop.orders"`). Keys without a dot, with empty database or table names, or with extra dots raise `ValueError`. Identifiers containing literal `.` characters are unsupported in v0.1.
- **Full-table subscription (`None`)**: selects every column of the table in physical `TABLE_MAP_EVENT` column order.
- **Column projection (`list[str]` or `tuple[str, ...]`)**: selects only the listed columns, ordered in `TableBatch.data` exactly as listed in the projection. Duplicate names, empty sequences, or empty column names raise `ValueError`. The dictionary and sequences are copied defensively on construction.
- **Primary key invariant**: if a subscribed table defines a primary key in `TABLE_MAP_EVENT` metadata, every primary key column must appear in the projection list. Omitting any primary key column, requesting a column absent from `TABLE_MAP_EVENT`, or having a primary key column of an unsupported type raises `SchemaMismatch` or `UnsupportedEvent`. Tables without a primary key report `TableBatch.primary_key == ()` and accept any non-empty projection of supported columns.

## Arrow `RecordBatch` and `ChangeSet` schemas

Each item yielded by `Stream` is a frozen `ChangeSet` dataclass with five fields:

| Field | Python / PyArrow type | Description |
|---|---|---|
| `batches` | `tuple[TableBatch, ...]` | Decoded per-table, per-schema batches referenced by `batch_id` |
| `transactions` | `pa.RecordBatch` | Commit-order index table (one row per committed transaction) |
| `spans` | `pa.RecordBatch` | Half-open row slices linking transactions to `batches` |
| `ddl` | `DDL \| None` | Populated only for standalone DDL events; `None` for committed transactions |
| `next_checkpoint` | `bytes` | Opaque `BAC1` checkpoint token for the stream position after this `ChangeSet` |

A `ChangeSet` represents either committed data transactions (`ddl is None`, `transactions.num_rows >= 1`) or one standalone DDL statement (`ddl is not None`, `batches == ()`, `transactions.num_rows == 0`, `spans.num_rows == 0`).

### `TableBatch` metadata and `schema_id`

Each element of `ChangeSet.batches` is a frozen `TableBatch`:

| Field | Python / PyArrow type | Description |
|---|---|---|
| `database` | `str` | MySQL schema name |
| `table` | `str` | MySQL table name |
| `schema_id` | `bytes` (32 bytes) | Domain-separated SHA-256 hash (`binarrow:schema:v1\0`) over database, table, physical columns, types, nullability, charsets, and primary key |
| `primary_key` | `tuple[str, ...]` | Ordered primary key column names, or `()` for keyless tables |
| `data` | `pa.RecordBatch` | Decoded row changes for this table and physical schema |

`schema_id` identifies the table's full physical schema, not `Subscription` projection order. If two processes or restarts compare Arrow compatibility across different column projections, compare `batch.data.schema` alongside `batch.schema_id`. Do not use `schema_id` ordering for comparison.

### `TableBatch.data` layout and two-level nullability

Every `TableBatch.data` `RecordBatch` has at least one row (`num_rows >= 1`) and these exact top-level columns:

| Column | Arrow type | Top-level nullable | Meaning |
|---|---|---|---|
| `op` | `pa.uint8()` | `False` | `1` for `INSERT`, `2` for `UPDATE`, `3` for `DELETE` |
| `before` | `pa.struct(projected_fields)` | `True` | Pre-image row struct (valid for `UPDATE` and `DELETE`; struct-level `NULL` for `INSERT`) |
| `after` | `pa.struct(projected_fields)` | `True` | Post-image row struct (valid for `INSERT` and `UPDATE`; struct-level `NULL` for `DELETE`) |

Child fields inside `before` and `after` always have identical names, types, order, and child nullability (`Field.nullable` from the MySQL column's `NOT NULL` definition):

| Operation | `op` | `before` struct | `after` struct | Child field null (`col is None`) |
|---|---|---|---|---|
| `INSERT` | `1` | Struct `NULL` (`before[i]` is `None`) | Non-null struct | Allowed only if column is nullable; non-null col marked SQL `NULL` raises `InvalidEvent` |
| `UPDATE` | `2` | Non-null struct | Non-null struct | Allowed only if column is nullable in both `before` and `after` |
| `DELETE` | `3` | Non-null struct | Struct `NULL` (`after[i]` is `None`) | Allowed only if column is nullable in `before` |

On a primary-key `UPDATE`, MySQL writes the old primary key values in `before` and the new primary key values in `after` within the same row (`op == 2`). Downstream appliers should look up or delete using `before` primary key values and insert or upsert `after`.

### `ChangeSet.transactions` and `ChangeSet.spans` schemas

Multiple rows from one transaction may appear across multiple `TableBatch` entries (for multi-table transactions or interleaved writes within one batch window). All columns in both index batches are non-nullable (`nullable=False`).

`ChangeSet.transactions` schema (one row per committed MySQL transaction in exact commit order):

| Column | PyArrow type | Nullable | Description |
|---|---|---|---|
| `tx_key` | `pa.binary()` | `False` | Deterministic transaction identifier (`BATX1` + `source_uuid` + `log_epoch` + `filename` + `xid_end_position`), invariant across batch boundary splits |
| `first_span` | `pa.uint64()` | `False` | Zero-based starting row index in `ChangeSet.spans` for this transaction |
| `span_count` | `pa.uint64()` | `False` | Number of contiguous spans in `ChangeSet.spans` for this transaction (`0` for empty-progress transactions) |

`ChangeSet.spans` schema (half-open row slices `[offset, offset + length)` referencing `ChangeSet.batches[batch_id].data`):

| Column | PyArrow type | Nullable | Description |
|---|---|---|---|
| `tx_index` | `pa.uint64()` | `False` | Zero-based row index into `ChangeSet.transactions` |
| `batch_id` | `pa.uint32()` | `False` | Zero-based index into `ChangeSet.batches` |
| `offset` | `pa.uint64()` | `False` | Zero-based row offset (not byte offset) inside `ChangeSet.batches[batch_id].data` |
| `length` | `pa.uint64()` | `False` | Positive row count (`>= 1`) belonging to this transaction slice |

Empty-progress commits occur when committed MySQL transactions modified only unsubscribed tables or zero-row statements. In that case, `ChangeSet.transactions` still records each committed `tx_key` with `span_count == 0` and advances `next_checkpoint` safely even if `ChangeSet.batches == ()` and `ChangeSet.spans.num_rows == 0`.

### Replaying exact commit order in Python

Iterate `ChangeSet.transactions` and slice each span from `ChangeSet.batches[batch_id].data`:

```python
from __future__ import annotations

import binarrow as ba
import pyarrow as pa


def replay_in_commit_order(changes: ba.ChangeSet) -> list[tuple[bytes, str, str, pa.RecordBatch]]:
    if changes.ddl is not None:
        return []

    ordered_slices: list[tuple[bytes, str, str, pa.RecordBatch]] = []
    tx_rows = changes.transactions.to_pylist()
    span_rows = changes.spans.to_pylist()

    for tx in tx_rows:
        tx_key: bytes = tx["tx_key"]
        first_span = int(tx["first_span"])
        span_count = int(tx["span_count"])
        for span in span_rows[first_span : first_span + span_count]:
            batch = changes.batches[int(span["batch_id"])]
            row_slice = batch.data.slice(int(span["offset"]), int(span["length"]))
            ordered_slices.append((tx_key, batch.database, batch.table, row_slice))

    return ordered_slices
```

### Standalone `DDL` schema

When a standalone DDL event arrives (`CREATE`, `ALTER`, `DROP`, `RENAME`, or `TRUNCATE`, excluding account-management DCL such as `CREATE USER` or `ALTER ROLE`), `binarrow` flushes any preceding committed transactions first and emits the DDL alone in its own `ChangeSet`:

| `DDL` field | Type | Description |
|---|---|---|
| `database` | `str \| None` | Active default database from `QUERY_EVENT`, or `None` when unset |
| `sql` | `bytes` | Raw SQL bytes from the binlog event (may include client encoding in `charset_id`) |
| `charset_id` | `int` | MySQL client collation ID used to encode `sql` |
| `filename` | `str` | Binlog file basename where the DDL event completed |
| `end_position` | `int` | Binlog byte offset immediately after the DDL event |

Non-DDL standalone statements (`ANALYZE`, `OPTIMIZE`, DCL, or queries inside an active transaction) raise `UnsupportedEvent` without including SQL statement text in the exception message.

## Size limits and memory budgets

`binarrow` checks memory bounds before allocating Arrow builders and while appending variable-length column buffers:

| Limit | Default | Scope | Exception when exceeded |
|---|---|---|---|
| `BatchPolicy.max_event_bytes` | `64 MiB` (`67,108,864` bytes) | Maximum wire binlog event frame size, checked from the 19-byte event header before allocating payload buffers | `UnsupportedEvent` |
| `BatchPolicy.max_builder_bytes` | `256 MiB` (`268,435,456` bytes) | Maximum estimated Arrow builder and transaction staging memory per unsealed `ChangeSet` | `TransactionTooLarge` if the first transaction in a batch exceeds it; `BatchBudgetExceeded` if accumulating another transaction exceeds it |
| Arrow 32-bit column offset ceiling | `2,147,483,647` bytes (`i32::MAX`) | Maximum data buffer size per `Utf8` (`pa.string()`) or `Binary` (`pa.binary()`) child column inside one `TableBatch.data` | `TransactionTooLarge` on the first transaction, or `BatchBudgetExceeded` on subsequent transactions |
