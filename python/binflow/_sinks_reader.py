from __future__ import annotations

import base64
from collections.abc import Iterable
import copy
from dataclasses import dataclass
import json
from os import PathLike
from pathlib import Path, PurePosixPath
from typing import Any, Literal, TypeAlias, TypedDict, TypeGuard

import pyarrow as pa
import pyarrow.parquet as pq

from ._fs import coerce_non_empty_path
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
TRANSACTIONS_SCHEMA = pa.schema(_TX_FIELDS)

_SP_FIELDS: list[pa.Field[Any]] = [
    pa.field("tx_index", pa.uint64(), nullable=False),
    pa.field("batch_id", pa.uint32(), nullable=False),
    pa.field("offset", pa.uint64(), nullable=False),
    pa.field("length", pa.uint64(), nullable=False),
]
SPANS_SCHEMA = pa.schema(_SP_FIELDS)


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


def is_plain_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def require_plain_int(value: object, field_name: str, *, min_value: int = 0) -> int:
    if not is_plain_int(value) or value < min_value:
        raise ValueError(f"{field_name} must be an integer >= {min_value}: {value!r}")
    return value


def _require_non_empty_str(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field_name} must be a non-empty string: {value!r}")
    return value


def decode_base64(value: object, field_name: str, *, allow_empty: bool = False) -> bytes:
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


def encode_base64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def empty_record_batch(schema: pa.Schema) -> pa.RecordBatch:
    batch = pa.RecordBatch.from_arrays(
        [pa.array([], type=field.type) for field in schema],
        schema=schema,
    )
    batch.validate(full=True)
    return batch


def _validate_manifest_relpath(
    root: Path,
    resolved_root: Path,
    rel_path: object,
    field_name: str,
) -> tuple[str, Path]:
    if not isinstance(rel_path, str) or not rel_path or "\\" in rel_path:
        raise ValueError(f"invalid relative path in {field_name}: {rel_path!r}")
    posix = PurePosixPath(rel_path)
    if posix.is_absolute() or ".." in posix.parts or not posix.parts:
        raise ValueError(f"manifest path escapes sink directory in {field_name}: {rel_path!r}")
    if posix.parts[0] != ATTEMPTS_DIRNAME:
        raise ValueError(f"manifest path must reside under {ATTEMPTS_DIRNAME!r}: {rel_path!r}")
    candidate = (resolved_root / Path(*posix.parts)).resolve()
    if not candidate.is_relative_to(resolved_root) or candidate == resolved_root:
        raise ValueError(f"manifest path resolves outside sink directory: {rel_path!r}")
    return rel_path, root / Path(*posix.parts)


def _validate_batch_entry(
    root: Path,
    resolved_root: Path,
    raw: object,
    expected_idx: int,
) -> BatchManifestEntry:
    if not isinstance(raw, dict):
        raise ValueError(f"batch entry {expected_idx} must be an object")
    batch_id = require_plain_int(raw.get("batch_id"), f"batches[{expected_idx}].batch_id")
    if batch_id != expected_idx:
        raise ValueError(f"batch_id mismatch at index {expected_idx}: {batch_id!r}")
    rel_path, _ = _validate_manifest_relpath(
        root, resolved_root, raw.get("path"), f"batches[{expected_idx}].path"
    )
    database = raw.get("database")
    table = raw.get("table")
    schema_id_hex = raw.get("schema_id")
    primary_key = raw.get("primary_key")
    num_rows = require_plain_int(raw.get("num_rows"), f"batches[{expected_idx}].num_rows")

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
        "path": rel_path,
        "database": database,
        "table": table,
        "schema_id": schema_id_hex,
        "primary_key": list(primary_key),
        "num_rows": num_rows,
    }


def _validate_attempt_entry(
    root: Path,
    resolved_root: Path,
    raw: object,
    prev_seq: int,
) -> AttemptEntry:
    if not isinstance(raw, dict):
        raise ValueError("manifest attempt entry must be an object")
    seq = require_plain_int(raw.get("seq"), "attempt.seq", min_value=prev_seq + 1)
    attempt_id = _require_non_empty_str(raw.get("attempt_id"), "attempt_id")
    attempt_dir, _ = _validate_manifest_relpath(root, resolved_root, raw.get("dir"), "attempt.dir")
    next_cp_raw = raw.get("next_checkpoint_base64")
    decode_base64(next_cp_raw, "attempt.next_checkpoint_base64")
    next_cp_b64 = _require_non_empty_str(next_cp_raw, "attempt.next_checkpoint_base64")

    kind = raw.get("kind")
    if kind == "data":
        tx_path, _ = _validate_manifest_relpath(
            root, resolved_root, raw.get("transactions_path"), "attempt.transactions_path"
        )
        sp_path, _ = _validate_manifest_relpath(
            root, resolved_root, raw.get("spans_path"), "attempt.spans_path"
        )
        raw_batches = raw.get("batches")
        if not isinstance(raw_batches, list):
            raise ValueError("data attempt batches must be a list")
        batches = [
            _validate_batch_entry(root, resolved_root, b, idx) for idx, b in enumerate(raw_batches)
        ]
        tx_count = require_plain_int(
            raw.get("transaction_count"), "attempt.transaction_count", min_value=1
        )
        sp_count = require_plain_int(raw.get("span_count"), "attempt.span_count", min_value=0)
        return {
            "seq": seq,
            "attempt_id": attempt_id,
            "kind": "data",
            "dir": attempt_dir,
            "transactions_path": tx_path,
            "spans_path": sp_path,
            "batches": batches,
            "transaction_count": tx_count,
            "span_count": sp_count,
            "next_checkpoint_base64": next_cp_b64,
        }

    if kind == "ddl":
        ddl_path, _ = _validate_manifest_relpath(
            root, resolved_root, raw.get("ddl_path"), "attempt.ddl_path"
        )
        database = raw.get("database")
        if database is not None and not isinstance(database, str):
            raise ValueError("ddl attempt database must be str or None")
        filename = _require_non_empty_str(raw.get("filename"), "ddl attempt filename")
        end_position = require_plain_int(raw.get("end_position"), "attempt.end_position")
        return {
            "seq": seq,
            "attempt_id": attempt_id,
            "kind": "ddl",
            "dir": attempt_dir,
            "ddl_path": ddl_path,
            "database": database,
            "filename": filename,
            "end_position": end_position,
            "next_checkpoint_base64": next_cp_b64,
        }

    raise ValueError(f"unsupported manifest attempt kind: {kind!r}")


def load_manifest(root: Path) -> ManifestDocument | None:
    manifest_path = root / MANIFEST_FILENAME
    try:
        raw_text = manifest_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None

    parsed = json.loads(raw_text)
    if not isinstance(parsed, dict):
        raise ValueError("manifest.json root must be a JSON object")
    schema_version = parsed.get("schema_version")
    if not is_plain_int(schema_version) or schema_version != MANIFEST_SCHEMA_VERSION:
        raise ValueError(f"unsupported manifest schema_version: {schema_version!r}")

    raw_attempts = parsed.get("attempts")
    if not isinstance(raw_attempts, list):
        raise ValueError("manifest.json attempts must be a list")

    resolved_root = root.resolve()
    attempts: list[AttemptEntry] = []
    prev_seq = 0
    for entry in raw_attempts:
        validated = _validate_attempt_entry(root, resolved_root, entry, prev_seq)
        prev_seq = validated["seq"]
        attempts.append(validated)

    top_cp_raw = parsed.get("next_checkpoint_base64")
    decode_base64(top_cp_raw, "manifest.next_checkpoint_base64", allow_empty=len(attempts) == 0)
    top_cp_b64 = top_cp_raw if isinstance(top_cp_raw, str) else ""

    return {
        "schema_version": schema_version,
        "next_checkpoint_base64": top_cp_b64,
        "attempts": attempts,
    }


def _read_parquet_batch(path: Path) -> pa.RecordBatch:
    table = pq.read_table(path)
    if table.num_rows == 0:
        return empty_record_batch(table.schema)
    combined = table.combine_chunks()
    batches = combined.to_batches()
    if len(batches) != 1:
        raise ValueError(f"expected single RecordBatch from {path}, got {len(batches)}")
    batches[0].validate(full=True)
    return batches[0]


def _read_ddl_payload(path: Path) -> DDL:
    parsed = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError(f"ddl payload at {path} must be a JSON object")
    database = parsed.get("database")
    if database is not None and not isinstance(database, str):
        raise ValueError("ddl.json database must be str or None")
    sql = decode_base64(parsed.get("sql_base64"), "ddl.sql_base64", allow_empty=True)
    charset_id = require_plain_int(parsed.get("charset_id"), "ddl.json charset_id")
    filename = _require_non_empty_str(parsed.get("filename"), "ddl.json filename")
    end_position = require_plain_int(parsed.get("end_position"), "ddl.json end_position")
    return DDL(
        database=database,
        sql=sql,
        charset_id=charset_id,
        filename=filename,
        end_position=end_position,
    )


def read_manifest_history(directory: str | PathLike[str]) -> list[AttemptEntry]:
    """Read committed attempt entries solely from `<directory>/manifest.json`."""
    root = coerce_non_empty_path(directory, label="directory")
    manifest = load_manifest(root)
    if manifest is None:
        return []
    return copy.deepcopy(manifest["attempts"])


def iter_committed_changesets(directory: str | PathLike[str]) -> list[ChangeSet]:
    """Reconstruct committed ChangeSets using only `<directory>/manifest.json` references."""
    root = coerce_non_empty_path(directory, label="directory")
    manifest = load_manifest(root)
    if manifest is None:
        return []

    resolved_root = root.resolve()
    changesets: list[ChangeSet] = []
    for attempt in manifest["attempts"]:
        next_cp = decode_base64(attempt["next_checkpoint_base64"], "attempt.next_checkpoint_base64")
        if attempt["kind"] == "ddl":
            _, ddl_path = _validate_manifest_relpath(
                root, resolved_root, attempt["ddl_path"], "attempt.ddl_path"
            )
            ddl = _read_ddl_payload(ddl_path)
            changesets.append(
                ChangeSet(
                    batches=(),
                    transactions=empty_record_batch(TRANSACTIONS_SCHEMA),
                    spans=empty_record_batch(SPANS_SCHEMA),
                    ddl=ddl,
                    next_checkpoint=next_cp,
                )
            )
            continue

        _, tx_path = _validate_manifest_relpath(
            root, resolved_root, attempt["transactions_path"], "attempt.transactions_path"
        )
        _, sp_path = _validate_manifest_relpath(
            root, resolved_root, attempt["spans_path"], "attempt.spans_path"
        )
        tx_batch = _read_parquet_batch(tx_path)
        sp_batch = _read_parquet_batch(sp_path)

        batches: list[TableBatch] = []
        for batch_meta in attempt["batches"]:
            _, batch_path = _validate_manifest_relpath(
                root, resolved_root, batch_meta["path"], "batch.path"
            )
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
        tx_key = tx_meta["tx_key"]
        if not isinstance(tx_key, bytes):
            raise ValueError("transactions.tx_key must be bytes")
        if tx_key in tx_keys_in_cs:
            raise ValueError("duplicate tx_key within a single ChangeSet")
        tx_keys_in_cs.add(tx_key)

        first_span = require_plain_int(tx_meta["first_span"], "transactions.first_span")
        span_count = require_plain_int(tx_meta["span_count"], "transactions.span_count")
        if first_span != cursor or first_span + span_count > len(span_rows):
            raise ValueError("invalid transaction span range")
        cursor = first_span + span_count

        ordinal = 0
        for span in span_rows[first_span:cursor]:
            if span["tx_index"] != tx_index:
                raise ValueError("span tx_index mismatch")
            batch_id = require_plain_int(span["batch_id"], "spans.batch_id")
            offset = require_plain_int(span["offset"], "spans.offset")
            length = require_plain_int(span["length"], "spans.length", min_value=1)
            if batch_id >= len(cs.batches):
                raise ValueError("invalid span batch_id")
            tb = cs.batches[batch_id]
            if offset + length > tb.data.num_rows:
                raise ValueError("span offset/length out of bounds")

            for row in tb.data.slice(offset, length).to_pylist():
                op = require_plain_int(row["op"], "row.op")
                before = row["before"]
                after = row["after"]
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
