from __future__ import annotations

import base64
import copy
import json
import os
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from os import PathLike
from pathlib import Path, PurePosixPath
from typing import Any, Literal, TypeAlias, TypedDict, TypeGuard, cast

import pyarrow as pa
import pyarrow.parquet as pq

from ._types import DDL, ChangeSet, TableBatch

MANIFEST_FILENAME = "manifest.json"
MANIFEST_SCHEMA_VERSION = 1
ATTEMPTS_DIRNAME = "attempts"
BATCHES_DIRNAME = "batches"
DDL_FILENAME = "ddl.json"
TRANSACTIONS_FILENAME = "transactions.parquet"
SPANS_FILENAME = "spans.parquet"

_TX_FIELDS: list[pa.Field[Any]] = [
    pa.field("tx_key", pa.binary(), nullable=False),
    pa.field("first_span", pa.uint64(), nullable=False),
    pa.field("span_count", pa.uint64(), nullable=False),
]
_TRANSACTIONS_SCHEMA = pa.schema(_TX_FIELDS)

_SP_FIELDS: list[pa.Field[Any]] = [
    pa.field("tx_index", pa.uint64(), nullable=False),
    pa.field("batch_id", pa.uint32(), nullable=False),
    pa.field("offset", pa.uint64(), nullable=False),
    pa.field("length", pa.uint64(), nullable=False),
]
_SPANS_SCHEMA = pa.schema(_SP_FIELDS)


class BatchManifestEntry(TypedDict):
    batch_id: int
    path: str
    database: str
    table: str
    schema_id: str
    primary_key: list[str]
    num_rows: int


class DataAttemptEntry(TypedDict):
    seq: int
    attempt_id: str
    kind: Literal["data"]
    dir: str
    transactions_path: str
    spans_path: str
    batches: list[BatchManifestEntry]
    transaction_count: int
    span_count: int
    next_checkpoint_base64: str


class DdlAttemptEntry(TypedDict):
    seq: int
    attempt_id: str
    kind: Literal["ddl"]
    dir: str
    ddl_path: str
    database: str | None
    filename: str
    end_position: int
    next_checkpoint_base64: str


AttemptEntry: TypeAlias = DataAttemptEntry | DdlAttemptEntry


class ManifestDocument(TypedDict):
    schema_version: int
    next_checkpoint_base64: str
    attempts: list[AttemptEntry]


class DdlPayload(TypedDict):
    database: str | None
    sql_base64: str
    charset_id: int
    filename: str
    end_position: int


@dataclass(frozen=True, slots=True)
class LogicalRow:
    """Single row-level change reconstructed in transaction commit and span order."""

    tx_key: bytes
    tx_row_ordinal: int
    database: str
    table: str
    op: int
    before: dict[str, Any] | None
    after: dict[str, Any] | None


@dataclass(frozen=True, slots=True)
class LogicalDDL:
    """Standalone DDL record reconstructed from a committed attempt."""

    database: str | None
    sql: bytes
    charset_id: int
    filename: str
    end_position: int


LogicalRecord: TypeAlias = LogicalRow | LogicalDDL


def _is_plain_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _require_plain_int(value: object, field_name: str, *, min_value: int = 0) -> int:
    if not _is_plain_int(value) or value < min_value:
        raise ValueError(f"{field_name} must be an integer >= {min_value}: {value!r}")
    return value


def _normalize_directory(directory: str | PathLike[str]) -> Path:
    raw = os.fspath(directory)
    if not isinstance(raw, str):
        raise TypeError("directory must be a str or PathLike[str]")
    if not raw:
        raise ValueError("directory must not be empty")
    return Path(raw)


def _decode_base64(value: object, field_name: str, *, allow_empty: bool = False) -> bytes:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a base64 string")
    if not value and not allow_empty:
        raise ValueError(f"{field_name} must not be empty")
    try:
        decoded = base64.b64decode(value.encode("ascii"), validate=True)
    except (ValueError, UnicodeEncodeError) as err:
        raise ValueError(f"invalid base64 in {field_name}: {err}") from err
    if not decoded and not allow_empty:
        raise ValueError(f"{field_name} decoded to empty bytes")
    return decoded


def _encode_base64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _fsync_path(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_json_fsync(path: Path, payload: object, *, exclusive: bool = False) -> None:
    encoded = json.dumps(payload, separators=(",", ":"))
    mode = "x" if exclusive else "w"
    with open(path, mode, encoding="utf-8") as handle:
        handle.write(encoded)
        handle.flush()
        os.fsync(handle.fileno())


def _write_parquet_fsync(path: Path, batch: pa.RecordBatch) -> None:
    table = pa.Table.from_batches([batch], schema=batch.schema)
    pq.write_table(table, path)
    _fsync_path(path)


def _atomic_write_json(target: Path, payload: object) -> None:
    tmp_path = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
    try:
        _write_json_fsync(tmp_path, payload, exclusive=True)
        os.replace(tmp_path, target)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    _fsync_path(target.parent)


def _read_parquet_batch(path: Path) -> pa.RecordBatch:
    table = pq.read_table(path)
    if table.num_rows == 0:
        empty_arrays: list[pa.Array[Any]] = [pa.array([], type=field.type) for field in table.schema]
        batch = pa.RecordBatch.from_arrays(empty_arrays, schema=table.schema)
        batch.validate(full=True)
        return batch
    combined = table.combine_chunks()
    batches = combined.to_batches()
    if len(batches) != 1:
        raise ValueError(f"expected single RecordBatch from {path}, got {len(batches)}")
    batches[0].validate(full=True)
    return batches[0]


def _resolve_manifest_path(root: Path, rel_path: object, field_name: str) -> Path:
    if not isinstance(rel_path, str) or not rel_path or "\\" in rel_path:
        raise ValueError(f"invalid relative path in {field_name}: {rel_path!r}")
    posix = PurePosixPath(rel_path)
    if posix.is_absolute() or ".." in posix.parts or not posix.parts:
        raise ValueError(f"manifest path escapes sink directory in {field_name}: {rel_path!r}")
    if posix.parts[0] != ATTEMPTS_DIRNAME:
        raise ValueError(f"manifest path must reside under {ATTEMPTS_DIRNAME!r}: {rel_path!r}")
    resolved_root = root.resolve()
    candidate = (resolved_root / Path(*posix.parts)).resolve()
    if not candidate.is_relative_to(resolved_root) or candidate == resolved_root:
        raise ValueError(f"manifest path resolves outside sink directory: {rel_path!r}")
    return root / Path(*posix.parts)


def _validate_batch_entry(root: Path, raw: object, expected_idx: int) -> BatchManifestEntry:
    if not isinstance(raw, dict):
        raise ValueError(f"batch entry {expected_idx} must be an object")
    batch_id = _require_plain_int(raw.get("batch_id"), f"batches[{expected_idx}].batch_id")
    if batch_id != expected_idx:
        raise ValueError(f"batch_id mismatch at index {expected_idx}: {batch_id!r}")
    path = raw.get("path")
    _resolve_manifest_path(root, path, f"batches[{expected_idx}].path")
    database = raw.get("database")
    table = raw.get("table")
    schema_id_hex = raw.get("schema_id")
    primary_key = raw.get("primary_key")
    num_rows = _require_plain_int(raw.get("num_rows"), f"batches[{expected_idx}].num_rows")

    if not isinstance(database, str) or not isinstance(table, str):
        raise ValueError(f"batch {expected_idx} database and table must be strings")
    if not isinstance(schema_id_hex, str):
        raise ValueError(f"batch {expected_idx} schema_id must be a hex string")
    try:
        bytes.fromhex(schema_id_hex)
    except ValueError as err:
        raise ValueError(f"batch {expected_idx} has invalid schema_id hex: {err}") from err
    if not isinstance(primary_key, list) or not all(isinstance(col, str) for col in primary_key):
        raise ValueError(f"batch {expected_idx} primary_key must be a list of strings")

    return {
        "batch_id": batch_id,
        "path": cast(str, path),
        "database": database,
        "table": table,
        "schema_id": schema_id_hex,
        "primary_key": list(primary_key),
        "num_rows": num_rows,
    }


def _validate_attempt_entry(root: Path, raw: object, prev_seq: int) -> AttemptEntry:
    if not isinstance(raw, dict):
        raise ValueError("manifest attempt entry must be an object")
    seq = _require_plain_int(raw.get("seq"), "attempt.seq", min_value=prev_seq + 1)
    attempt_id = raw.get("attempt_id")
    if not isinstance(attempt_id, str) or not attempt_id:
        raise ValueError("manifest attempt_id must be a non-empty string")
    attempt_dir = raw.get("dir")
    _resolve_manifest_path(root, attempt_dir, "attempt.dir")
    next_cp_b64 = raw.get("next_checkpoint_base64")
    _decode_base64(next_cp_b64, "attempt.next_checkpoint_base64")

    kind = raw.get("kind")
    if kind == "data":
        tx_path = raw.get("transactions_path")
        sp_path = raw.get("spans_path")
        _resolve_manifest_path(root, tx_path, "attempt.transactions_path")
        _resolve_manifest_path(root, sp_path, "attempt.spans_path")
        raw_batches = raw.get("batches")
        if not isinstance(raw_batches, list):
            raise ValueError("data attempt batches must be a list")
        batches = [_validate_batch_entry(root, b, idx) for idx, b in enumerate(raw_batches)]
        tx_count = _require_plain_int(raw.get("transaction_count"), "attempt.transaction_count", min_value=1)
        sp_count = _require_plain_int(raw.get("span_count"), "attempt.span_count", min_value=0)
        return {
            "seq": seq,
            "attempt_id": attempt_id,
            "kind": "data",
            "dir": cast(str, attempt_dir),
            "transactions_path": cast(str, tx_path),
            "spans_path": cast(str, sp_path),
            "batches": batches,
            "transaction_count": tx_count,
            "span_count": sp_count,
            "next_checkpoint_base64": cast(str, next_cp_b64),
        }

    if kind == "ddl":
        ddl_path = raw.get("ddl_path")
        _resolve_manifest_path(root, ddl_path, "attempt.ddl_path")
        database = raw.get("database")
        if database is not None and not isinstance(database, str):
            raise ValueError("ddl attempt database must be str or None")
        filename = raw.get("filename")
        if not isinstance(filename, str) or not filename:
            raise ValueError("ddl attempt filename must be a non-empty string")
        end_position = _require_plain_int(raw.get("end_position"), "attempt.end_position", min_value=0)
        return {
            "seq": seq,
            "attempt_id": attempt_id,
            "kind": "ddl",
            "dir": cast(str, attempt_dir),
            "ddl_path": cast(str, ddl_path),
            "database": database,
            "filename": filename,
            "end_position": end_position,
            "next_checkpoint_base64": cast(str, next_cp_b64),
        }

    raise ValueError(f"unsupported manifest attempt kind: {kind!r}")


def _load_manifest(root: Path) -> ManifestDocument | None:
    manifest_path = root / MANIFEST_FILENAME
    try:
        raw_text = manifest_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None

    parsed = json.loads(raw_text)
    if not isinstance(parsed, dict):
        raise ValueError("manifest.json root must be a JSON object")
    schema_version = parsed.get("schema_version")
    if not _is_plain_int(schema_version) or schema_version != MANIFEST_SCHEMA_VERSION:
        raise ValueError(f"unsupported manifest schema_version: {schema_version!r}")

    raw_attempts = parsed.get("attempts")
    if not isinstance(raw_attempts, list):
        raise ValueError("manifest.json attempts must be a list")

    attempts: list[AttemptEntry] = []
    prev_seq = 0
    for entry in raw_attempts:
        validated = _validate_attempt_entry(root, entry, prev_seq)
        prev_seq = validated["seq"]
        attempts.append(validated)

    top_cp_b64 = parsed.get("next_checkpoint_base64")
    _decode_base64(top_cp_b64, "manifest.next_checkpoint_base64", allow_empty=len(attempts) == 0)

    return {
        "schema_version": schema_version,
        "next_checkpoint_base64": cast(str, top_cp_b64),
        "attempts": attempts,
    }


def _validate_index_batch(batch: object, expected_schema: pa.Schema, name: str) -> pa.RecordBatch:
    if not isinstance(batch, pa.RecordBatch):
        raise TypeError(f"ChangeSet.{name} must be a pyarrow.RecordBatch")
    batch.validate(full=True)
    if not batch.schema.equals(expected_schema):
        raise ValueError(f"ChangeSet.{name} has unexpected Arrow schema")
    if any(col.null_count for col in batch.columns):
        raise ValueError(f"ChangeSet.{name} columns must not contain NULLs")
    return batch


def _validate_changeset_for_write(changes: ChangeSet) -> None:
    if not isinstance(changes, ChangeSet):
        raise TypeError("changes must be a ChangeSet")
    if not isinstance(changes.next_checkpoint, bytes) or not changes.next_checkpoint:
        raise ValueError("ChangeSet.next_checkpoint must be non-empty bytes")

    tx_batch = _validate_index_batch(changes.transactions, _TRANSACTIONS_SCHEMA, "transactions")
    sp_batch = _validate_index_batch(changes.spans, _SPANS_SCHEMA, "spans")

    if changes.ddl is not None:
        if not isinstance(changes.ddl, DDL):
            raise TypeError("ChangeSet.ddl must be a DDL instance or None")
        if changes.batches or tx_batch.num_rows != 0 or sp_batch.num_rows != 0:
            raise ValueError("DDL ChangeSet must have empty batches, transactions, and spans")
        if changes.ddl.database is not None and not isinstance(changes.ddl.database, str):
            raise TypeError("DDL.database must be str or None")
        if not isinstance(changes.ddl.sql, bytes):
            raise TypeError("DDL.sql must be bytes")
        if not _is_plain_int(changes.ddl.charset_id) or changes.ddl.charset_id < 0:
            raise ValueError("DDL.charset_id must be a non-negative integer")
        if not isinstance(changes.ddl.filename, str) or not changes.ddl.filename:
            raise ValueError("DDL.filename must be a non-empty string")
        if not _is_plain_int(changes.ddl.end_position) or changes.ddl.end_position < 0:
            raise ValueError("DDL.end_position must be a non-negative integer")
        return

    if tx_batch.num_rows < 1:
        raise ValueError("data ChangeSet must contain at least one transaction row")
    if not changes.batches and sp_batch.num_rows != 0:
        raise ValueError("ChangeSet with no batches must have zero spans")

    for idx, tb in enumerate(changes.batches):
        if not isinstance(tb, TableBatch):
            raise TypeError(f"ChangeSet.batches[{idx}] must be a TableBatch")
        if not isinstance(tb.database, str) or not isinstance(tb.table, str):
            raise TypeError(f"TableBatch[{idx}] database and table must be strings")
        if not isinstance(tb.schema_id, bytes):
            raise TypeError(f"TableBatch[{idx}].schema_id must be bytes")
        if not isinstance(tb.primary_key, tuple) or not all(isinstance(k, str) for k in tb.primary_key):
            raise TypeError(f"TableBatch[{idx}].primary_key must be tuple[str, ...]")
        if not isinstance(tb.data, pa.RecordBatch):
            raise TypeError(f"TableBatch[{idx}].data must be a pyarrow.RecordBatch")
        tb.data.validate(full=True)
        if tb.data.schema.names != ["op", "before", "after"]:
            raise ValueError(f"TableBatch[{idx}].data columns must be ['op', 'before', 'after']")
        op_field, before_field, after_field = tb.data.schema
        if op_field.type != pa.uint8() or op_field.nullable or tb.data.column(0).null_count != 0:
            raise ValueError(f"TableBatch[{idx}].data 'op' column must be non-null uint8")
        if (
            not before_field.nullable
            or not after_field.nullable
            or not pa.types.is_struct(before_field.type)
            or before_field.type != after_field.type
        ):
            raise ValueError(f"TableBatch[{idx}].data before/after must be matching nullable structs")


def _empty_index_batch(schema: pa.Schema) -> pa.RecordBatch:
    return pa.RecordBatch.from_arrays([pa.array([], type=field.type) for field in schema], schema=schema)


def _read_ddl_payload(path: Path) -> DDL:
    parsed = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError(f"ddl payload at {path} must be a JSON object")
    database = parsed.get("database")
    if database is not None and not isinstance(database, str):
        raise ValueError("ddl.json database must be str or None")
    sql = _decode_base64(parsed.get("sql_base64"), "ddl.sql_base64", allow_empty=True)
    charset_id = _require_plain_int(parsed.get("charset_id"), "ddl.json charset_id")
    filename = parsed.get("filename")
    if not isinstance(filename, str) or not filename:
        raise ValueError("ddl.json filename must be a non-empty string")
    end_position = _require_plain_int(parsed.get("end_position"), "ddl.json end_position")
    return DDL(
        database=database,
        sql=sql,
        charset_id=charset_id,
        filename=filename,
        end_position=end_position,
    )


class ParquetSink:
    """Append-only durable Parquet sink publishing committed attempts via manifest.json."""

    def __init__(self, directory: str | PathLike[str]) -> None:
        root = _normalize_directory(directory)
        if root.exists() and not root.is_dir():
            raise NotADirectoryError(f"ParquetSink directory path is not a directory: {root}")
        self._directory = root
        self._attempts_dir = root / ATTEMPTS_DIRNAME
        self._manifest_path = root / MANIFEST_FILENAME

        existing = _load_manifest(root)
        if existing is None:
            self._attempts: list[AttemptEntry] = []
            self._next_seq = 1
        else:
            self._attempts = list(existing["attempts"])
            self._next_seq = max((entry["seq"] for entry in self._attempts), default=0) + 1

    def write(self, changes: ChangeSet, /) -> None:
        """Persist a committed ChangeSet into an isolated attempt dir and publish manifest.json."""
        _validate_changeset_for_write(changes)

        dir_existed = self._directory.exists()
        attempts_existed = self._attempts_dir.exists()
        self._attempts_dir.mkdir(parents=True, exist_ok=True)
        if not dir_existed and self._directory.parent.exists():
            _fsync_path(self._directory.parent)
        if not attempts_existed:
            _fsync_path(self._directory)

        seq = self._next_seq
        attempt_id = f"{seq:08d}_{uuid.uuid4().hex}"
        attempt_rel = f"{ATTEMPTS_DIRNAME}/{attempt_id}"
        attempt_dir = self._attempts_dir / attempt_id
        attempt_dir.mkdir(parents=False, exist_ok=False)

        cp_b64 = _encode_base64(changes.next_checkpoint)
        new_entry: AttemptEntry
        if changes.ddl is not None:
            ddl_rel = f"{attempt_rel}/{DDL_FILENAME}"
            ddl_payload: DdlPayload = {
                "database": changes.ddl.database,
                "sql_base64": _encode_base64(changes.ddl.sql),
                "charset_id": changes.ddl.charset_id,
                "filename": changes.ddl.filename,
                "end_position": changes.ddl.end_position,
            }
            _write_json_fsync(attempt_dir / DDL_FILENAME, ddl_payload, exclusive=True)
            new_entry = {
                "seq": seq,
                "attempt_id": attempt_id,
                "kind": "ddl",
                "dir": attempt_rel,
                "ddl_path": ddl_rel,
                "database": changes.ddl.database,
                "filename": changes.ddl.filename,
                "end_position": changes.ddl.end_position,
                "next_checkpoint_base64": cp_b64,
            }
        else:
            tx_rel = f"{attempt_rel}/{TRANSACTIONS_FILENAME}"
            sp_rel = f"{attempt_rel}/{SPANS_FILENAME}"
            _write_parquet_fsync(attempt_dir / TRANSACTIONS_FILENAME, changes.transactions)
            _write_parquet_fsync(attempt_dir / SPANS_FILENAME, changes.spans)

            batch_entries: list[BatchManifestEntry] = []
            if changes.batches:
                batches_dir = attempt_dir / BATCHES_DIRNAME
                batches_dir.mkdir(parents=False, exist_ok=False)
                for idx, tb in enumerate(changes.batches):
                    batch_name = f"{idx:04d}.parquet"
                    _write_parquet_fsync(batches_dir / batch_name, tb.data)
                    batch_entries.append(
                        {
                            "batch_id": idx,
                            "path": f"{attempt_rel}/{BATCHES_DIRNAME}/{batch_name}",
                            "database": tb.database,
                            "table": tb.table,
                            "schema_id": tb.schema_id.hex(),
                            "primary_key": list(tb.primary_key),
                            "num_rows": tb.data.num_rows,
                        }
                    )
                _fsync_path(batches_dir)

            new_entry = {
                "seq": seq,
                "attempt_id": attempt_id,
                "kind": "data",
                "dir": attempt_rel,
                "transactions_path": tx_rel,
                "spans_path": sp_rel,
                "batches": batch_entries,
                "transaction_count": changes.transactions.num_rows,
                "span_count": changes.spans.num_rows,
                "next_checkpoint_base64": cp_b64,
            }

        # Sync the attempt directory and attempts parent before publishing manifest.json.
        _fsync_path(attempt_dir)
        _fsync_path(self._attempts_dir)

        updated_attempts = [*self._attempts, new_entry]
        manifest_doc: ManifestDocument = {
            "schema_version": MANIFEST_SCHEMA_VERSION,
            "next_checkpoint_base64": cp_b64,
            "attempts": updated_attempts,
        }
        _atomic_write_json(self._manifest_path, manifest_doc)

        self._attempts = updated_attempts
        self._next_seq = seq + 1


def read_manifest_history(directory: str | PathLike[str]) -> list[dict[str, Any]]:
    """Read committed attempt entries solely from <directory>/manifest.json."""
    root = _normalize_directory(directory)
    manifest = _load_manifest(root)
    if manifest is None:
        return []
    return [copy.deepcopy(cast(dict[str, Any], entry)) for entry in manifest["attempts"]]


def iter_committed_changesets(directory: str | PathLike[str]) -> list[ChangeSet]:
    """Reconstruct committed ChangeSets using only <directory>/manifest.json references."""
    root = _normalize_directory(directory)
    manifest = _load_manifest(root)
    if manifest is None:
        return []

    changesets: list[ChangeSet] = []
    for attempt in manifest["attempts"]:
        next_cp = _decode_base64(attempt["next_checkpoint_base64"], "attempt.next_checkpoint_base64")
        if attempt["kind"] == "ddl":
            ddl_path = _resolve_manifest_path(root, attempt["ddl_path"], "attempt.ddl_path")
            ddl = _read_ddl_payload(ddl_path)
            changesets.append(
                ChangeSet(
                    batches=(),
                    transactions=_empty_index_batch(_TRANSACTIONS_SCHEMA),
                    spans=_empty_index_batch(_SPANS_SCHEMA),
                    ddl=ddl,
                    next_checkpoint=next_cp,
                )
            )
            continue

        tx_path = _resolve_manifest_path(root, attempt["transactions_path"], "attempt.transactions_path")
        sp_path = _resolve_manifest_path(root, attempt["spans_path"], "attempt.spans_path")
        tx_batch = _read_parquet_batch(tx_path)
        sp_batch = _read_parquet_batch(sp_path)

        batches: list[TableBatch] = []
        for batch_meta in attempt["batches"]:
            batch_path = _resolve_manifest_path(root, batch_meta["path"], "batch.path")
            data_batch = _read_parquet_batch(batch_path)
            batches.append(
                TableBatch(
                    database=batch_meta["database"],
                    table=batch_meta["table"],
                    schema_id=bytes.fromhex(batch_meta["schema_id"]),
                    primary_key=tuple(batch_meta["primary_key"]),
                    data=data_batch,
                )
            )

        changesets.append(
            ChangeSet(
                batches=tuple(batches),
                transactions=tx_batch,
                spans=sp_batch,
                ddl=None,
                next_checkpoint=next_cp,
            )
        )

    return changesets


_RowSig: TypeAlias = tuple[str, str, int, dict[str, Any] | None, dict[str, Any] | None]


def _record_logical_row(
    row_obj: LogicalRow,
    row_sig: _RowSig,
    *,
    deduplicate: bool,
    seen_rows: dict[tuple[bytes, int], _RowSig],
    seen_tx_lengths: dict[bytes, int],
    output: list[LogicalRecord],
) -> None:
    if not deduplicate:
        output.append(row_obj)
        return
    row_key = (row_obj.tx_key, row_obj.tx_row_ordinal)
    prev_row = seen_rows.get(row_key)
    if prev_row is not None:
        if prev_row != row_sig:
            raise ValueError(
                f"conflicting duplicate row at tx_key={row_obj.tx_key.hex()}, ordinal={row_obj.tx_row_ordinal}"
            )
        return
    if row_obj.tx_key in seen_tx_lengths:
        raise ValueError(
            f"conflicting duplicate transaction length for tx_key={row_obj.tx_key.hex()}"
        )
    seen_rows[row_key] = row_sig
    output.append(row_obj)


def _expand_data_changeset(
    cs: ChangeSet,
    *,
    deduplicate: bool,
    seen_rows: dict[tuple[bytes, int], _RowSig],
    seen_tx_lengths: dict[bytes, int],
    output: list[LogicalRecord],
) -> None:
    tx_rows = cs.transactions.to_pylist()
    span_rows = cs.spans.to_pylist()
    tx_keys_in_cs: set[bytes] = set()
    cursor = 0

    for tx_index, tx_meta in enumerate(tx_rows):
        tx_key = cast(bytes, tx_meta["tx_key"])
        if tx_key in tx_keys_in_cs:
            raise ValueError("duplicate tx_key within a single ChangeSet")
        tx_keys_in_cs.add(tx_key)

        first_span = cast(int, tx_meta["first_span"])
        span_count = cast(int, tx_meta["span_count"])
        if first_span != cursor or first_span + span_count > len(span_rows):
            raise ValueError("invalid transaction span range")
        cursor = first_span + span_count

        ordinal = 0
        for span in span_rows[first_span:cursor]:
            if cast(int, span["tx_index"]) != tx_index:
                raise ValueError("span tx_index mismatch")
            batch_id = cast(int, span["batch_id"])
            offset = cast(int, span["offset"])
            length = cast(int, span["length"])
            if batch_id < 0 or batch_id >= len(cs.batches) or offset < 0 or length < 1:
                raise ValueError("invalid span batch_id or length")
            tb = cs.batches[batch_id]
            if offset + length > tb.data.num_rows:
                raise ValueError("span offset/length out of bounds")

            for row in tb.data.slice(offset, length).to_pylist():
                op = cast(int, row["op"])
                before = cast(dict[str, Any] | None, row["before"])
                after = cast(dict[str, Any] | None, row["after"])
                row_sig: _RowSig = (tb.database, tb.table, op, before, after)
                row_obj = LogicalRow(
                    tx_key=tx_key,
                    tx_row_ordinal=ordinal,
                    database=tb.database,
                    table=tb.table,
                    op=op,
                    before=before,
                    after=after,
                )
                _record_logical_row(
                    row_obj,
                    row_sig,
                    deduplicate=deduplicate,
                    seen_rows=seen_rows,
                    seen_tx_lengths=seen_tx_lengths,
                    output=output,
                )
                ordinal += 1

        if deduplicate:
            prev_len = seen_tx_lengths.get(tx_key)
            if prev_len is not None:
                if prev_len != ordinal:
                    raise ValueError(
                        f"conflicting duplicate transaction length for tx_key={tx_key.hex()}"
                    )
            else:
                seen_tx_lengths[tx_key] = ordinal

    if cursor != len(span_rows):
        raise ValueError("unreferenced trailing spans in ChangeSet")


def expand_logical_stream(
    changesets: Iterable[ChangeSet],
    *,
    deduplicate: bool = True,
) -> list[LogicalRecord]:
    """Expand ChangeSets in span order, optionally deduplicating by (tx_key, tx_row_ordinal)."""
    seen_rows: dict[tuple[bytes, int], _RowSig] = {}
    seen_tx_lengths: dict[bytes, int] = {}
    seen_ddls: dict[tuple[str, int], LogicalDDL] = {}
    output: list[LogicalRecord] = []

    for cs in changesets:
        if cs.ddl is not None:
            ddl_rec = LogicalDDL(
                database=cs.ddl.database,
                sql=cs.ddl.sql,
                charset_id=cs.ddl.charset_id,
                filename=cs.ddl.filename,
                end_position=cs.ddl.end_position,
            )
            ddl_key = (cs.ddl.filename, cs.ddl.end_position)
            if deduplicate:
                prev_ddl = seen_ddls.get(ddl_key)
                if prev_ddl is not None:
                    if prev_ddl != ddl_rec:
                        raise ValueError(f"conflicting duplicate DDL at {ddl_key!r}")
                    continue
                seen_ddls[ddl_key] = ddl_rec
            output.append(ddl_rec)
            continue

        _expand_data_changeset(
            cs,
            deduplicate=deduplicate,
            seen_rows=seen_rows,
            seen_tx_lengths=seen_tx_lengths,
            output=output,
        )

    return output


def reconstruct_logical_stream(
    directory: str | PathLike[str],
    *,
    deduplicate: bool = True,
) -> list[LogicalRecord]:
    """Read committed ChangeSets from manifest.json and reconstruct ordered logical records."""
    return expand_logical_stream(iter_committed_changesets(directory), deduplicate=deduplicate)


__all__ = ["ParquetSink"]
