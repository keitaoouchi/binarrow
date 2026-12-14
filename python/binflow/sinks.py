from __future__ import annotations

import json
import os
from os import PathLike
from pathlib import Path
import uuid

import pyarrow as pa
import pyarrow.parquet as pq

from ._fs import atomic_write_bytes, coerce_non_empty_path, fsync_dir, fsync_file, mkdir_p_and_fsync
from ._sinks_reader import (
    ATTEMPTS_DIRNAME,
    AttemptEntry,
    BATCHES_DIRNAME,
    BatchManifestEntry,
    DDL_FILENAME,
    DdlPayload,
    MANIFEST_FILENAME,
    MANIFEST_SCHEMA_VERSION,
    ManifestDocument,
    SPANS_FILENAME,
    SPANS_SCHEMA,
    TRANSACTIONS_FILENAME,
    TRANSACTIONS_SCHEMA,
    encode_base64,
    is_plain_int,
    load_manifest,
)
from ._types import DDL, ChangeSet, TableBatch


def _write_json_fsync(path: Path, payload: object) -> None:
    encoded = json.dumps(payload, separators=(",", ":"))
    with open(path, "x", encoding="utf-8") as handle:
        handle.write(encoded)
        handle.flush()
        os.fsync(handle.fileno())


def _write_parquet_fsync(path: Path, batch: pa.RecordBatch) -> None:
    table = pa.Table.from_batches([batch], schema=batch.schema)
    pq.write_table(table, path)
    fsync_file(path)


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

    tx_batch = _validate_index_batch(changes.transactions, TRANSACTIONS_SCHEMA, "transactions")
    sp_batch = _validate_index_batch(changes.spans, SPANS_SCHEMA, "spans")

    if changes.ddl is not None:
        if not isinstance(changes.ddl, DDL):
            raise TypeError("ChangeSet.ddl must be a DDL instance or None")
        if changes.batches or tx_batch.num_rows != 0 or sp_batch.num_rows != 0:
            raise ValueError("DDL ChangeSet must have empty batches, transactions, and spans")
        if changes.ddl.database is not None and not isinstance(changes.ddl.database, str):
            raise TypeError("DDL.database must be str or None")
        if not isinstance(changes.ddl.sql, bytes):
            raise TypeError("DDL.sql must be bytes")
        if not is_plain_int(changes.ddl.charset_id) or changes.ddl.charset_id < 0:
            raise ValueError("DDL.charset_id must be a non-negative integer")
        if not isinstance(changes.ddl.filename, str) or not changes.ddl.filename:
            raise ValueError("DDL.filename must be a non-empty string")
        if not is_plain_int(changes.ddl.end_position) or changes.ddl.end_position < 0:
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


def _write_ddl_attempt(
    attempt_dir: Path,
    *,
    seq: int,
    attempt_id: str,
    attempt_rel: str,
    ddl: DDL,
    cp_b64: str,
) -> AttemptEntry:
    ddl_rel = f"{attempt_rel}/{DDL_FILENAME}"
    ddl_payload: DdlPayload = {
        "database": ddl.database,
        "sql_base64": encode_base64(ddl.sql),
        "charset_id": ddl.charset_id,
        "filename": ddl.filename,
        "end_position": ddl.end_position,
    }
    _write_json_fsync(attempt_dir / DDL_FILENAME, ddl_payload)
    return {
        "seq": seq,
        "attempt_id": attempt_id,
        "kind": "ddl",
        "dir": attempt_rel,
        "ddl_path": ddl_rel,
        "database": ddl.database,
        "filename": ddl.filename,
        "end_position": ddl.end_position,
        "next_checkpoint_base64": cp_b64,
    }


def _write_data_attempt(
    attempt_dir: Path,
    *,
    seq: int,
    attempt_id: str,
    attempt_rel: str,
    changes: ChangeSet,
    cp_b64: str,
) -> AttemptEntry:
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
        fsync_dir(batches_dir)

    return {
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


class ParquetSink:
    """Append-only durable Parquet sink publishing committed attempts via manifest.json."""

    def __init__(self, directory: str | PathLike[str]) -> None:
        root = coerce_non_empty_path(directory, label="directory")
        if root.exists() and not root.is_dir():
            raise NotADirectoryError(f"ParquetSink directory path is not a directory: {root}")
        self._directory = root
        self._attempts_dir = root / ATTEMPTS_DIRNAME
        self._manifest_path = root / MANIFEST_FILENAME

        existing = load_manifest(root)
        if existing is None:
            self._attempts: list[AttemptEntry] = []
            self._next_seq = 1
        else:
            self._attempts = list(existing["attempts"])
            self._next_seq = max((entry["seq"] for entry in self._attempts), default=0) + 1

    def write(self, changes: ChangeSet, /) -> None:
        """Persist a committed ChangeSet into an isolated attempt dir and publish manifest.json."""
        _validate_changeset_for_write(changes)
        mkdir_p_and_fsync(self._attempts_dir)

        seq = self._next_seq
        attempt_id = f"{seq:08d}_{uuid.uuid4().hex}"
        attempt_rel = f"{ATTEMPTS_DIRNAME}/{attempt_id}"
        attempt_dir = self._attempts_dir / attempt_id
        attempt_dir.mkdir(parents=False, exist_ok=False)

        cp_b64 = encode_base64(changes.next_checkpoint)
        if changes.ddl is not None:
            new_entry = _write_ddl_attempt(
                attempt_dir,
                seq=seq,
                attempt_id=attempt_id,
                attempt_rel=attempt_rel,
                ddl=changes.ddl,
                cp_b64=cp_b64,
            )
        else:
            new_entry = _write_data_attempt(
                attempt_dir,
                seq=seq,
                attempt_id=attempt_id,
                attempt_rel=attempt_rel,
                changes=changes,
                cp_b64=cp_b64,
            )

        # Sync the attempt directory and attempts parent before publishing manifest.json.
        fsync_dir(attempt_dir)
        fsync_dir(self._attempts_dir)

        updated_attempts = [*self._attempts, new_entry]
        manifest_doc: ManifestDocument = {
            "schema_version": MANIFEST_SCHEMA_VERSION,
            "next_checkpoint_base64": cp_b64,
            "attempts": updated_attempts,
        }
        encoded = json.dumps(manifest_doc, separators=(",", ":")).encode("utf-8")
        atomic_write_bytes(self._manifest_path, encoded)

        self._attempts = updated_attempts
        self._next_seq = seq + 1


__all__ = ["ParquetSink"]
