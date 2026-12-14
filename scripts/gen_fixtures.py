#!/usr/bin/env python3
"""Generate reproducible MySQL 8.0 and 8.4 binlog fixtures for binflow.

Runs ephemeral Docker containers (`mysql:8.0` and `mysql:8.4`) with deterministic
binlog settings, executes scenario SQL scripts separated by `FLUSH BINARY LOGS`,
copies the raw binlog files out, validates binary framing and CRC32 checksums,
cross-checks the final database state against `expected.json`, and writes
`metadata.json`, `expected.json`, and `SHA256SUMS`.
"""

from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
import time
from typing import Any
import zlib


REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURES_ROOT = REPO_ROOT / "tests" / "fixtures"
ROOT_PASSWORD = "binflow_fixture_pw"
MAX_TOTAL_BINLOG_BYTES = 200 * 1024

MYSQL_FLAGS: tuple[str, ...] = (
    "--server-id=1",
    "--log-bin=mysql-bin",
    "--binlog-format=ROW",
    "--binlog-row-image=FULL",
    "--binlog-row-metadata=FULL",
    "--binlog-checksum=CRC32",
    "--binlog-transaction-compression=OFF",
    "--gtid-mode=ON",
    "--enforce-gtid-consistency=ON",
    "--max-allowed-packet=67108864",
)

# MySQL binlog event type codes (v4).
EVENT_QUERY = 2
EVENT_FORMAT_DESC = 15
EVENT_XID = 16
EVENT_TABLE_MAP = 19
EVENT_WRITE_ROWS_V2 = 30
EVENT_UPDATE_ROWS_V2 = 31
EVENT_DELETE_ROWS_V2 = 32
EVENT_PARTIAL_UPDATE_ROWS = 39
EVENT_TRANSACTION_PAYLOAD = 40

EVENT_TYPE_NAMES: dict[int, str] = {
    2: "Query",
    4: "Rotate",
    15: "Format_desc",
    16: "Xid",
    19: "Table_map",
    30: "Write_rows",
    31: "Update_rows",
    32: "Delete_rows",
    33: "Gtid",
    35: "Previous_gtids",
    39: "Update_rows_partial",
    40: "Transaction_payload",
}

Q_CHARSET_CODE = 0x04

QUERY_VARIABLES: tuple[str, ...] = (
    "version",
    "version_comment",
    "server_id",
    "server_uuid",
    "gtid_executed",
    "binlog_format",
    "binlog_row_image",
    "binlog_row_metadata",
    "binlog_checksum",
    "binlog_transaction_compression",
    "binlog_row_value_options",
    "gtid_mode",
    "enforce_gtid_consistency",
    "max_allowed_packet",
    "character_set_server",
    "collation_server",
    "time_zone",
    "default_storage_engine",
    "transaction_isolation",
)


@dataclass(frozen=True, slots=True)
class TargetSpec:
    """Configuration for one MySQL fixture series."""

    key: str
    image: str
    mysql_series: str
    reset_sql: str


TARGETS: dict[str, TargetSpec] = {
    "mysql80": TargetSpec(
        key="mysql80",
        image="mysql:8.0",
        mysql_series="8.0",
        reset_sql="RESET MASTER;",
    ),
    "mysql84": TargetSpec(
        key="mysql84",
        image="mysql:8.4",
        mysql_series="8.4",
        reset_sql="RESET BINARY LOGS AND GTIDS;",
    ),
}


def bval(raw: bytes) -> dict[str, str]:
    """Encode raw binary bytes deterministically as hex and base64."""
    return {
        "bytes_hex": raw.hex(),
        "bytes_base64": base64.b64encode(raw).decode("ascii"),
    }


def basic_payload(row_id: int) -> bytes | None:
    """Return deterministic BLOB payload for `shop.items_basic`."""
    if row_id == 11:
        return None
    if row_id == 2:
        return b""
    tail = bytes((row_id * 19 + j * 29) & 0xFF for j in range(1 + (row_id % 16)))
    return bytes([0x00, row_id & 0xFF, 0xFF]) + tail


def wide_row_dict(row_idx: int) -> dict[str, int]:
    """Return deterministic 100-column integer row for `shop.wide_100cols`."""
    row: dict[str, int] = {"c00": row_idx}
    for col_idx in range(1, 100):
        row[f"c{col_idx:02d}"] = row_idx * 1000 + col_idx
    return row


def build_scenarios() -> list[dict[str, Any]]:
    """Build deterministic SQL scripts and canonical expected streams."""
    wide_col_defs = ",\n    ".join(
        ["c00 INT UNSIGNED PRIMARY KEY"]
        + [f"c{k:02d} INT UNSIGNED NOT NULL" for k in range(1, 100)]
    )
    wide_col_names = ", ".join(f"c{k:02d}" for k in range(100))

    setup_ddls = [
        (
            "shop",
            "CREATE DATABASE shop CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
            "CREATE DATABASE shop CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;",
        ),
        (
            "shop",
            (
                "CREATE TABLE shop.items_basic (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    payload BLOB NULL,\n"
                "    status INT UNSIGNED NOT NULL\n"
                ") ENGINE=InnoDB"
            ),
            (
                "CREATE TABLE shop.items_basic (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    payload BLOB NULL,\n"
                "    status INT UNSIGNED NOT NULL\n"
                ") ENGINE=InnoDB;"
            ),
        ),
        (
            "shop",
            (
                "CREATE TABLE shop.all_types (\n"
                "    id BIGINT UNSIGNED PRIMARY KEY,\n"
                "    i8 TINYINT,\n"
                "    u8 TINYINT UNSIGNED,\n"
                "    i16 SMALLINT,\n"
                "    u16 SMALLINT UNSIGNED,\n"
                "    i24 MEDIUMINT,\n"
                "    u24 MEDIUMINT UNSIGNED,\n"
                "    i32 INT,\n"
                "    u32 INT UNSIGNED,\n"
                "    i64 BIGINT,\n"
                "    u64 BIGINT UNSIGNED,\n"
                "    txt VARCHAR(64) CHARACTER SET utf8mb4,\n"
                "    bin VARBINARY(32)\n"
                ") ENGINE=InnoDB"
            ),
            (
                "CREATE TABLE shop.all_types (\n"
                "    id BIGINT UNSIGNED PRIMARY KEY,\n"
                "    i8 TINYINT,\n"
                "    u8 TINYINT UNSIGNED,\n"
                "    i16 SMALLINT,\n"
                "    u16 SMALLINT UNSIGNED,\n"
                "    i24 MEDIUMINT,\n"
                "    u24 MEDIUMINT UNSIGNED,\n"
                "    i32 INT,\n"
                "    u32 INT UNSIGNED,\n"
                "    i64 BIGINT,\n"
                "    u64 BIGINT UNSIGNED,\n"
                "    txt VARCHAR(64) CHARACTER SET utf8mb4,\n"
                "    bin VARBINARY(32)\n"
                ") ENGINE=InnoDB;"
            ),
        ),
        (
            "shop",
            (
                "CREATE TABLE shop.orders (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    customer_id INT UNSIGNED NOT NULL,\n"
                "    status VARCHAR(16) CHARACTER SET utf8mb4 NOT NULL\n"
                ") ENGINE=InnoDB"
            ),
            (
                "CREATE TABLE shop.orders (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    customer_id INT UNSIGNED NOT NULL,\n"
                "    status VARCHAR(16) CHARACTER SET utf8mb4 NOT NULL\n"
                ") ENGINE=InnoDB;"
            ),
        ),
        (
            "shop",
            (
                "CREATE TABLE shop.order_items (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    order_id INT UNSIGNED NOT NULL,\n"
                "    sku VARCHAR(32) CHARACTER SET utf8mb4 NOT NULL,\n"
                "    qty INT UNSIGNED NOT NULL\n"
                ") ENGINE=InnoDB"
            ),
            (
                "CREATE TABLE shop.order_items (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    order_id INT UNSIGNED NOT NULL,\n"
                "    sku VARCHAR(32) CHARACTER SET utf8mb4 NOT NULL,\n"
                "    qty INT UNSIGNED NOT NULL\n"
                ") ENGINE=InnoDB;"
            ),
        ),
        (
            "shop",
            (
                "CREATE TABLE shop.excluded_audit (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    msg VARCHAR(64) CHARACTER SET utf8mb4 NOT NULL\n"
                ") ENGINE=InnoDB"
            ),
            (
                "CREATE TABLE shop.excluded_audit (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    msg VARCHAR(64) CHARACTER SET utf8mb4 NOT NULL\n"
                ") ENGINE=InnoDB;"
            ),
        ),
        (
            "shop",
            (
                "CREATE TABLE shop.temp_reuse (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    old_code INT NOT NULL\n"
                ") ENGINE=InnoDB"
            ),
            (
                "CREATE TABLE shop.temp_reuse (\n"
                "    id INT UNSIGNED PRIMARY KEY,\n"
                "    old_code INT NOT NULL\n"
                ") ENGINE=InnoDB;"
            ),
        ),
        (
            "shop",
            (
                "CREATE TABLE shop.extra_types (\n"
                "    id INT PRIMARY KEY,\n"
                "    dec_col DECIMAL(10,2),\n"
                "    dt DATETIME,\n"
                "    j JSON\n"
                ") ENGINE=InnoDB"
            ),
            (
                "CREATE TABLE shop.extra_types (\n"
                "    id INT PRIMARY KEY,\n"
                "    dec_col DECIMAL(10,2),\n"
                "    dt DATETIME,\n"
                "    j JSON\n"
                ") ENGINE=InnoDB;"
            ),
        ),
        (
            "shop",
            f"CREATE TABLE shop.wide_100cols (\n    {wide_col_defs}\n) ENGINE=InnoDB",
            f"CREATE TABLE shop.wide_100cols (\n    {wide_col_defs}\n) ENGINE=InnoDB;",
        ),
    ]

    setup_sql_lines = [setup_ddls[0][2], "USE shop;"]
    setup_sql_lines.extend(stmt for _, _, stmt in setup_ddls[1:])
    setup_expected = {
        "supported_by_v1": True,
        "stream": [
            {"kind": "ddl", "binlog_index": 0, "ddl": {"database": db, "sql": sql}}
            for db, sql, _ in setup_ddls
        ],
    }

    # 01_basic_insert
    basic_tuples: list[str] = []
    basic_rows_expected: list[dict[str, Any]] = []
    for row_id in range(1, 17):
        payload = basic_payload(row_id)
        status = row_id % 5
        payload_sql = "NULL" if payload is None else f"X'{payload.hex()}'"
        basic_tuples.append(f"({row_id}, {payload_sql}, {status})")
        basic_rows_expected.append(
            {
                "database": "shop",
                "table": "items_basic",
                "primary_key": ["id"],
                "op": 1,
                "op_name": "insert",
                "before": None,
                "after": {
                    "id": row_id,
                    "payload": None if payload is None else bval(payload),
                    "status": status,
                },
            }
        )
    sql_01 = (
        "USE shop;\n"
        "BEGIN;\n"
        "INSERT INTO shop.items_basic (id, payload, status) VALUES\n    "
        + ",\n    ".join(basic_tuples)
        + ";\n"
        "COMMIT;\n"
    )
    expected_01 = {
        "supported_by_v1": True,
        "stream": [{"kind": "transaction", "binlog_index": 0, "rows": basic_rows_expected}],
    }

    # 02_types_and_mutations
    row_min = {
        "id": 0,
        "i8": -128,
        "u8": 0,
        "i16": -32768,
        "u16": 0,
        "i24": -8388608,
        "u24": 0,
        "i32": -2147483648,
        "u32": 0,
        "i64": -9223372036854775808,
        "u64": 0,
        "txt": "",
        "bin": bval(b""),
    }
    row_max = {
        "id": 18446744073709551615,
        "i8": 127,
        "u8": 255,
        "i16": 32767,
        "u16": 65535,
        "i24": 8388607,
        "u24": 16777215,
        "i32": 2147483647,
        "u32": 4294967295,
        "i64": 9223372036854775807,
        "u64": 18446744073709551615,
        "txt": "東京",
        "bin": bval(bytes.fromhex("610062")),
    }
    row_nulls = {
        "id": 10,
        "i8": None,
        "u8": None,
        "i16": None,
        "u16": None,
        "i24": None,
        "u24": None,
        "i32": None,
        "u32": None,
        "i64": None,
        "u64": None,
        "txt": None,
        "bin": None,
    }
    row_emoji_before = {
        "id": 20,
        "i8": -1,
        "u8": 1,
        "i16": -1,
        "u16": 1,
        "i24": -1,
        "u24": 1,
        "i32": -1,
        "u32": 1,
        "i64": -1,
        "u64": 1,
        "txt": "🍣",
        "bin": bval(bytes.fromhex("00ff7f80")),
    }
    row_emoji_updated = {
        **row_emoji_before,
        "i8": -42,
        "u8": 42,
        "i32": 42,
        "txt": "東京🍣",
        "bin": bval(bytes.fromhex("deadbeef")),
    }
    row_emoji_pk_changed = {
        **row_emoji_updated,
        "id": 21,
    }

    sql_02 = (
        "USE shop;\n"
        "BEGIN;\n"
        "INSERT INTO shop.all_types (id, i8, u8, i16, u16, i24, u24, i32, u32, i64, u64, txt, bin) VALUES\n"
        "    (0, -128, 0, -32768, 0, -8388608, 0, -2147483648, 0, -9223372036854775808, 0, '', X'');\n"
        "COMMIT;\n\n"
        "BEGIN;\n"
        "INSERT INTO shop.all_types (id, i8, u8, i16, u16, i24, u24, i32, u32, i64, u64, txt, bin) VALUES\n"
        "    (18446744073709551615, 127, 255, 32767, 65535, 8388607, 16777215, 2147483647, 4294967295, 9223372036854775807, 18446744073709551615, '東京', UNHEX('610062'));\n"
        "COMMIT;\n\n"
        "BEGIN;\n"
        "INSERT INTO shop.all_types (id, i8, u8, i16, u16, i24, u24, i32, u32, i64, u64, txt, bin) VALUES\n"
        "    (10, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),\n"
        "    (20, -1, 1, -1, 1, -1, 1, -1, 1, -1, 1, '🍣', UNHEX('00ff7f80'));\n"
        "COMMIT;\n\n"
        "BEGIN;\n"
        "UPDATE shop.all_types SET i8 = -42, u8 = 42, i32 = 42, txt = '東京🍣', bin = UNHEX('deadbeef') WHERE id = 20;\n"
        "COMMIT;\n\n"
        "BEGIN;\n"
        "UPDATE shop.all_types SET id = 21 WHERE id = 20;\n"
        "COMMIT;\n\n"
        "BEGIN;\n"
        "DELETE FROM shop.all_types WHERE id = 10;\n"
        "COMMIT;\n\n"
        "BEGIN;\n"
        "INSERT INTO shop.all_types (id, i8, txt, bin) VALUES (999, 7, 'rolled_back', UNHEX('cafe'));\n"
        "ROLLBACK;\n"
    )
    expected_02 = {
        "supported_by_v1": True,
        "rolled_back_transactions_omitted": 1,
        "stream": [
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "all_types",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": row_min,
                    }
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "all_types",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": row_max,
                    }
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "all_types",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": row_nulls,
                    },
                    {
                        "database": "shop",
                        "table": "all_types",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": row_emoji_before,
                    },
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "all_types",
                        "primary_key": ["id"],
                        "op": 2,
                        "op_name": "update",
                        "before": row_emoji_before,
                        "after": row_emoji_updated,
                    }
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "all_types",
                        "primary_key": ["id"],
                        "op": 2,
                        "op_name": "update",
                        "before": row_emoji_updated,
                        "after": row_emoji_pk_changed,
                    }
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "all_types",
                        "primary_key": ["id"],
                        "op": 3,
                        "op_name": "delete",
                        "before": row_nulls,
                        "after": None,
                    }
                ],
            },
        ],
    }

    # 03_multitable_ddl_rotate (spans two binlog files via FLUSH BINARY LOGS)
    sql_03 = (
        "USE shop;\n"
        "BEGIN;\n"
        "INSERT INTO shop.orders (id, customer_id, status) VALUES (1, 100, 'created');\n"
        "INSERT INTO shop.order_items (id, order_id, sku, qty) VALUES (1, 1, 'SKU-A', 2);\n"
        "UPDATE shop.orders SET status = 'confirmed' WHERE id = 1;\n"
        "COMMIT;\n\n"
        "BEGIN;\n"
        "INSERT INTO shop.excluded_audit (id, msg) VALUES (1, 'audit-only-tx');\n"
        "COMMIT;\n\n"
        "ALTER TABLE shop.orders ADD COLUMN note VARCHAR(32) NULL;\n"
        "BEGIN;\n"
        "INSERT INTO shop.orders (id, customer_id, status, note) VALUES (2, 101, 'created', 'rush');\n"
        "COMMIT;\n\n"
        "BEGIN;\n"
        "INSERT INTO shop.temp_reuse (id, old_code) VALUES (1, 10);\n"
        "COMMIT;\n"
        "DROP TABLE shop.temp_reuse;\n"
        "CREATE TABLE shop.temp_reuse (id INT UNSIGNED PRIMARY KEY, val VARCHAR(16) CHARACTER SET utf8mb4) ENGINE=InnoDB;\n"
        "BEGIN;\n"
        "INSERT INTO shop.temp_reuse (id, val) VALUES (1, 'reused-1'), (2, 'reused-2');\n"
        "COMMIT;\n\n"
        "FLUSH BINARY LOGS;\n\n"
        "BEGIN;\n"
        "INSERT INTO shop.orders (id, customer_id, status, note) VALUES (3, 102, 'created', NULL);\n"
        "UPDATE shop.orders SET status = 'shipped', note = 'boxed' WHERE id = 2;\n"
        "COMMIT;\n"
    )
    expected_03 = {
        "supported_by_v1": True,
        "stream": [
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "orders",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {"id": 1, "customer_id": 100, "status": "created"},
                    },
                    {
                        "database": "shop",
                        "table": "order_items",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {"id": 1, "order_id": 1, "sku": "SKU-A", "qty": 2},
                    },
                    {
                        "database": "shop",
                        "table": "orders",
                        "primary_key": ["id"],
                        "op": 2,
                        "op_name": "update",
                        "before": {"id": 1, "customer_id": 100, "status": "created"},
                        "after": {"id": 1, "customer_id": 100, "status": "confirmed"},
                    },
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "excluded_audit",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {"id": 1, "msg": "audit-only-tx"},
                    }
                ],
            },
            {
                "kind": "ddl",
                "binlog_index": 0,
                "ddl": {
                    "database": "shop",
                    "sql": "ALTER TABLE shop.orders ADD COLUMN note VARCHAR(32) NULL",
                },
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "orders",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {
                            "id": 2,
                            "customer_id": 101,
                            "status": "created",
                            "note": "rush",
                        },
                    }
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "temp_reuse",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {"id": 1, "old_code": 10},
                    }
                ],
            },
            {
                "kind": "ddl",
                "binlog_index": 0,
                "ddl": {
                    "database": "shop",
                    "sql": "DROP TABLE `temp_reuse` /* generated by server */",
                },
            },
            {
                "kind": "ddl",
                "binlog_index": 0,
                "ddl": {
                    "database": "shop",
                    "sql": "CREATE TABLE shop.temp_reuse (id INT UNSIGNED PRIMARY KEY, val VARCHAR(16) CHARACTER SET utf8mb4) ENGINE=InnoDB",
                },
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "temp_reuse",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {"id": 1, "val": "reused-1"},
                    },
                    {
                        "database": "shop",
                        "table": "temp_reuse",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {"id": 2, "val": "reused-2"},
                    },
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 1,
                "rows": [
                    {
                        "database": "shop",
                        "table": "orders",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {
                            "id": 3,
                            "customer_id": 102,
                            "status": "created",
                            "note": None,
                        },
                    },
                    {
                        "database": "shop",
                        "table": "orders",
                        "primary_key": ["id"],
                        "op": 2,
                        "op_name": "update",
                        "before": {
                            "id": 2,
                            "customer_id": 101,
                            "status": "created",
                            "note": "rush",
                        },
                        "after": {
                            "id": 2,
                            "customer_id": 101,
                            "status": "shipped",
                            "note": "boxed",
                        },
                    },
                ],
            },
        ],
    }

    # 04a_compressed
    sql_04a = (
        "USE shop;\n"
        "SET SESSION binlog_transaction_compression=ON;\n"
        "BEGIN;\n"
        "INSERT INTO shop.items_basic (id, payload, status) VALUES\n"
        "    (201, REPEAT(X'41', 64), 1),\n"
        "    (202, REPEAT(X'42', 64), 2);\n"
        "COMMIT;\n"
        "SET SESSION binlog_transaction_compression=OFF;\n"
    )
    expected_04a = {
        "supported_by_v1": False,
        "expected_error": "UnsupportedEvent",
        "error_reason": "Transaction_payload compressed binlog event must be rejected before decompression",
        "stream": [
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "items_basic",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {"id": 201, "payload": bval(b"A" * 64), "status": 1},
                    },
                    {
                        "database": "shop",
                        "table": "items_basic",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {"id": 202, "payload": bval(b"B" * 64), "status": 2},
                    },
                ],
            }
        ],
    }

    # 04b_minimal_image
    sql_04b = (
        "USE shop;\n"
        "SET SESSION binlog_row_image=MINIMAL;\n"
        "BEGIN;\n"
        "INSERT INTO shop.items_basic (id, status) VALUES (101, 2);\n"
        "COMMIT;\n\n"
        "BEGIN;\n"
        "UPDATE shop.items_basic SET status = 99 WHERE id = 1;\n"
        "COMMIT;\n"
        "SET SESSION binlog_row_image=FULL;\n"
    )
    expected_04b = {
        "supported_by_v1": False,
        "expected_error": "UnsupportedEvent",
        "error_reason": "binlog_row_image=MINIMAL omits unlogged columns from row images",
        "stream": [
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "items_basic",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {"id": 101, "status": 2},
                    }
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "items_basic",
                        "primary_key": ["id"],
                        "op": 2,
                        "op_name": "update",
                        "before": {"id": 1},
                        "after": {"status": 99},
                    }
                ],
            },
        ],
    }

    # 04c_unsupported_types
    json_before = {"a": 1, "b": "hello world padding for partial json update"}
    json_after = {"a": 2, "b": "hello world padding for partial json update"}
    sql_04c = (
        "USE shop;\n"
        "BEGIN;\n"
        "INSERT INTO shop.extra_types (id, dec_col, dt, j) VALUES\n"
        "    (1, 12.34, '2026-12-14 01:02:03', '{\"a\": 1, \"b\": \"hello world padding for partial json update\"}');\n"
        "COMMIT;\n\n"
        "SET SESSION binlog_row_value_options='PARTIAL_JSON';\n"
        "BEGIN;\n"
        "UPDATE shop.extra_types SET j = JSON_SET(j, '$.a', 2) WHERE id = 1;\n"
        "COMMIT;\n"
        "SET SESSION binlog_row_value_options='';\n"
    )
    expected_04c = {
        "supported_by_v1": False,
        "expected_error": "UnsupportedEvent",
        "error_reason": "DECIMAL, DATETIME, JSON columns and PARTIAL_UPDATE_ROWS_EVENT are unsupported in v1",
        "stream": [
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "extra_types",
                        "primary_key": ["id"],
                        "op": 1,
                        "op_name": "insert",
                        "before": None,
                        "after": {
                            "id": 1,
                            "dec_col": {"unsupported_type": "DECIMAL", "value": "12.34"},
                            "dt": {
                                "unsupported_type": "DATETIME",
                                "value": "2026-12-14 01:02:03",
                            },
                            "j": {"unsupported_type": "JSON", "value": json_before},
                        },
                    }
                ],
            },
            {
                "kind": "transaction",
                "binlog_index": 0,
                "rows": [
                    {
                        "database": "shop",
                        "table": "extra_types",
                        "primary_key": ["id"],
                        "op": 2,
                        "op_name": "update",
                        "before": {
                            "id": 1,
                            "dec_col": {"unsupported_type": "DECIMAL", "value": "12.34"},
                            "dt": {
                                "unsupported_type": "DATETIME",
                                "value": "2026-12-14 01:02:03",
                            },
                            "j": {"unsupported_type": "JSON", "value": json_before},
                        },
                        "after": {
                            "id": 1,
                            "dec_col": {"unsupported_type": "DECIMAL", "value": "12.34"},
                            "dt": {
                                "unsupported_type": "DATETIME",
                                "value": "2026-12-14 01:02:03",
                            },
                            "j": {"unsupported_type": "JSON", "value": json_after},
                        },
                    }
                ],
            },
        ],
    }

    # 04d_wide_100cols
    wide_rows_sql: list[str] = []
    wide_rows_expected: list[dict[str, Any]] = []
    for row_idx in range(8):
        row_obj = wide_row_dict(row_idx)
        vals = ", ".join(str(row_obj[f"c{k:02d}"]) for k in range(100))
        wide_rows_sql.append(f"({vals})")
        wide_rows_expected.append(
            {
                "database": "shop",
                "table": "wide_100cols",
                "primary_key": ["c00"],
                "op": 1,
                "op_name": "insert",
                "before": None,
                "after": row_obj,
            }
        )
    sql_04d = (
        "USE shop;\n"
        "BEGIN;\n"
        f"INSERT INTO shop.wide_100cols ({wide_col_names}) VALUES\n    "
        + ",\n    ".join(wide_rows_sql)
        + ";\n"
        "COMMIT;\n"
    )
    expected_04d = {
        "supported_by_v1": True,
        "stream": [{"kind": "transaction", "binlog_index": 0, "rows": wide_rows_expected}],
    }

    return [
        {
            "name": "00_setup",
            "sql": "\n".join(setup_sql_lines) + "\n",
            "expected": setup_expected,
            "expected_file_count": 1,
            "flush_after": True,
        },
        {
            "name": "01_basic_insert",
            "sql": sql_01,
            "expected": expected_01,
            "expected_file_count": 1,
            "flush_after": True,
        },
        {
            "name": "02_types_and_mutations",
            "sql": sql_02,
            "expected": expected_02,
            "expected_file_count": 1,
            "flush_after": True,
        },
        {
            "name": "03_multitable_ddl_rotate",
            "sql": sql_03,
            "expected": expected_03,
            "expected_file_count": 2,
            "flush_after": True,
        },
        {
            "name": "04a_compressed",
            "sql": sql_04a,
            "expected": expected_04a,
            "expected_file_count": 1,
            "flush_after": True,
        },
        {
            "name": "04b_minimal_image",
            "sql": sql_04b,
            "expected": expected_04b,
            "expected_file_count": 1,
            "flush_after": True,
        },
        {
            "name": "04c_unsupported_types",
            "sql": sql_04c,
            "expected": expected_04c,
            "expected_file_count": 1,
            "flush_after": True,
        },
        {
            "name": "04d_wide_100cols",
            "sql": sql_04d,
            "expected": expected_04d,
            "expected_file_count": 1,
            "flush_after": False,
        },
    ]


def run_cmd(cmd: list[str], *, input_text: str | None = None, check: bool = True, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    """Run a subprocess capturing UTF-8 text output."""
    return subprocess.run(
        cmd,
        input=input_text,
        capture_output=True,
        text=True,
        check=check,
        cwd=cwd,
    )


def exec_mysql(container: str, sql: str) -> str:
    """Execute SQL inside a running MySQL container via `docker exec`."""
    res = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            "-e",
            f"MYSQL_PWD={ROOT_PASSWORD}",
            container,
            "mysql",
            "-uroot",
            "--default-character-set=utf8mb4",
            "--batch",
        ],
        input=sql,
        capture_output=True,
        text=True,
    )
    if res.returncode != 0:
        raise RuntimeError(
            f"mysql failed inside {container} (rc={res.returncode}):\n"
            f"STDERR:\n{res.stderr}\nSTDOUT:\n{res.stdout}"
        )
    return res.stdout


def _unescape_mysql_batch_field(val: str) -> str:
    """Unescape `--batch` escape sequences (`\\n`, `\\r`, `\\t`, `\\0`, `\\\\`)."""
    out: list[str] = []
    i = 0
    n = len(val)
    while i < n:
        ch = val[i]
        if ch == "\\" and i + 1 < n:
            nxt = val[i + 1]
            if nxt == "n":
                out.append("\n")
            elif nxt == "r":
                out.append("\r")
            elif nxt == "t":
                out.append("\t")
            elif nxt == "0":
                out.append("\0")
            elif nxt == "\\":
                out.append("\\")
            else:
                out.append(ch)
                out.append(nxt)
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def parse_tsv_rows(output: str) -> list[dict[str, str]]:
    """Parse `--batch` TSV output from `mysql` CLI into dicts."""
    lines = output.splitlines()
    if not lines:
        return []
    headers = lines[0].split("\t")
    rows: list[dict[str, str]] = []
    for line in lines[1:]:
        cols = [_unescape_mysql_batch_field(c) for c in line.split("\t")]
        rows.append(dict(zip(headers, cols, strict=True)))
    return rows


def wait_for_mysql(container: str, timeout_s: float = 120.0) -> None:
    """Poll `SELECT 1` inside container until MySQL accepts connections."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        res = subprocess.run(
            [
                "docker",
                "exec",
                "-e",
                f"MYSQL_PWD={ROOT_PASSWORD}",
                container,
                "mysql",
                "-uroot",
                "-e",
                "SELECT 1",
            ],
            capture_output=True,
            text=True,
        )
        if res.returncode == 0:
            return
        time.sleep(1.0)
    logs = run_cmd(["docker", "logs", container], check=False)
    raise TimeoutError(
        f"Timed out waiting for MySQL in {container}.\n"
        f"STDOUT:\n{logs.stdout}\nSTDERR:\n{logs.stderr}"
    )


def parse_binlog_events_raw(path: Path) -> list[dict[str, Any]]:
    """Validate binlog magic, event framing, and CRC32 checksums in pure Python."""
    data = path.read_bytes()
    if data[:4] != b"\xfe\x62\x69\x6e":
        raise ValueError(f"{path.name}: invalid binlog magic {data[:4]!r}")

    pos = 4
    events: list[dict[str, Any]] = []
    while pos < len(data):
        if pos + 19 > len(data):
            raise ValueError(f"{path.name}: truncated event header at offset {pos}")
        ts, ev_type, server_id, ev_size, log_pos, flags = struct.unpack_from(
            "<IBIIIH", data, pos
        )
        if ev_size < 23 or pos + ev_size > len(data):
            raise ValueError(
                f"{path.name}: invalid event_size={ev_size} at offset {pos} (len={len(data)})"
            )
        end_pos = pos + ev_size
        if log_pos != end_pos:
            raise ValueError(
                f"{path.name}: non-contiguous log_pos={log_pos} != {end_pos} at offset {pos}"
            )
        crc_input = bytearray(data[pos : end_pos - 4])
        if ev_type == EVENT_FORMAT_DESC and (flags & 0x0001):
            # MySQL sets LOG_EVENT_BINLOG_IN_USE_F (0x0001) after computing FDE CRC32.
            struct.pack_into("<H", crc_input, 17, flags & ~0x0001)
        actual_crc = zlib.crc32(crc_input) & 0xFFFFFFFF
        stored_crc = struct.unpack_from("<I", data, end_pos - 4)[0]
        if actual_crc != stored_crc:
            raise ValueError(
                f"{path.name}: CRC32 mismatch at offset {pos}: "
                f"computed={actual_crc:#010x} stored={stored_crc:#010x}"
            )

        ev_info: dict[str, Any] = {
            "pos": pos,
            "end_log_pos": end_pos,
            "event_type_code": ev_type,
            "event_type": EVENT_TYPE_NAMES.get(ev_type, f"type_{ev_type}"),
            "server_id": server_id,
            "flags": flags,
            "size": ev_size,
        }

        if ev_type == EVENT_QUERY:
            payload = data[pos + 19 : end_pos - 4]
            schema_len = payload[8]
            status_vars_len = struct.unpack_from("<H", payload, 11)[0]
            status_vars = payload[13 : 13 + status_vars_len]
            db_start = 13 + status_vars_len
            db_bytes = payload[db_start : db_start + schema_len]
            sql_bytes = payload[db_start + schema_len + 1 :]
            ev_info["database"] = db_bytes.decode("utf-8") if db_bytes else None
            ev_info["sql"] = sql_bytes.decode("utf-8")
            ev_info["charset_id"] = extract_query_charset_id(status_vars)

        if ev_type == EVENT_WRITE_ROWS_V2:
            ev_info["rows_bitmap"] = inspect_rows_presence(data[pos + 19 : end_pos - 4], is_update=False)
        elif ev_type == EVENT_UPDATE_ROWS_V2:
            ev_info["rows_bitmap"] = inspect_rows_presence(data[pos + 19 : end_pos - 4], is_update=True)

        events.append(ev_info)
        pos = end_pos

    return events


def extract_query_charset_id(status_vars: bytes) -> int | None:
    """Extract client collation ID (`Q_CHARSET_CODE`) from Query_log_event status vars."""
    idx = 0
    while idx < len(status_vars):
        code = status_vars[idx]
        idx += 1
        if code == 0:  # Q_FLAGS2_CODE
            idx += 4
        elif code == 1:  # Q_SQL_MODE_CODE
            idx += 8
        elif code == 2:  # Q_CATALOG_CODE
            n = status_vars[idx]
            idx += 1 + n + 1
        elif code == 3:  # Q_AUTO_INCREMENT
            idx += 4
        elif code == Q_CHARSET_CODE:
            client_cs, _conn_cs, _srv_cs = struct.unpack_from("<HHH", status_vars, idx)
            return client_cs
        elif code == 5:  # Q_TIME_ZONE_CODE
            n = status_vars[idx]
            idx += 1 + n
        elif code == 6:  # Q_CATALOG_NZ_CODE
            n = status_vars[idx]
            idx += 1 + n
        elif code == 7:  # Q_LC_TIME_NAMES_CODE
            idx += 2
        elif code == 8:  # Q_CHARSET_DATABASE_CODE
            idx += 2
        elif code == 9:  # Q_TABLE_MAP_FOR_UPDATE_CODE
            idx += 8
        elif code == 10:  # Q_MASTER_DATA_WRITTEN_CODE
            idx += 4
        elif code == 11:  # Q_INVOKER
            u_len = status_vars[idx]
            idx += 1 + u_len
            h_len = status_vars[idx]
            idx += 1 + h_len
        elif code == 12:  # Q_UPDATED_DB_NAMES
            cnt = status_vars[idx]
            idx += 1
            if cnt != 254:
                for _ in range(cnt):
                    nul = status_vars.index(0, idx)
                    idx = nul + 1
        elif code == 13:  # Q_MICROSECONDS
            idx += 3
        elif code == 14:  # Q_COMMIT_TS
            idx += 0
        elif code == 15:  # Q_COMMIT_TS2
            idx += 0
        elif code == 16:  # Q_EXPLICIT_DEFAULTS_FOR_TIMESTAMP
            idx += 1
        elif code == 17:  # Q_DDL_LOGGED_WITH_XID
            idx += 8
        elif code == 18:  # Q_DEFAULT_COLLATION_FOR_UTF8MB4
            idx += 2
        elif code == 19:  # Q_SQL_REQUIRE_PRIMARY_KEY
            idx += 1
        elif code == 20:  # Q_DEFAULT_TABLE_ENCRYPTION
            idx += 1
        else:
            return None
    return None


def read_lenenc_int(buf: bytes, offset: int) -> tuple[int, int]:
    """Decode MySQL length-encoded integer starting at `offset`."""
    first = buf[offset]
    if first < 0xFB:
        return first, offset + 1
    if first == 0xFC:
        return struct.unpack_from("<H", buf, offset + 1)[0], offset + 3
    if first == 0xFD:
        lo, hi = struct.unpack_from("<HB", buf, offset + 1)
        return lo | (hi << 16), offset + 4
    if first == 0xFE:
        return struct.unpack_from("<Q", buf, offset + 1)[0], offset + 9
    raise ValueError(f"Unexpected lenenc prefix {first:#x}")


def inspect_rows_presence(payload: bytes, *, is_update: bool) -> dict[str, Any]:
    """Decode column-count and presence bitmaps from Rows_log_event v2."""
    # table_id (6 bytes) + flags (2 bytes) + extra_data_len (2 bytes, includes len field)
    extra_len = struct.unpack_from("<H", payload, 8)[0]
    offset = 8 + extra_len
    col_count, offset = read_lenenc_int(payload, offset)
    bitmap_len = (col_count + 7) // 8
    before_bitmap = payload[offset : offset + bitmap_len]
    offset += bitmap_len
    info: dict[str, Any] = {
        "col_count": col_count,
        "bitmap_a_hex": before_bitmap.hex(),
    }
    if is_update:
        after_bitmap = payload[offset : offset + bitmap_len]
        info["bitmap_b_hex"] = after_bitmap.hex()
    return info


def verify_scenario_binary_features(
    scenarios: list[dict[str, Any]],
    parsed_by_file: dict[str, list[dict[str, Any]]],
    scenario_files: dict[str, list[str]],
) -> None:
    """Prove each scenario's binlog file(s) actually contain the expected event types and DDLs."""
    for sc in scenarios:
        name = sc["name"]
        files = scenario_files[name]
        events_by_idx = [parsed_by_file[fname] for fname in files]

        # Cross-check DDL queries and non-empty transaction count against expected.json.
        expected_ddls = [
            (item["binlog_index"], item["ddl"]["database"], item["ddl"]["sql"])
            for item in sc["expected"]["stream"]
            if item["kind"] == "ddl"
        ]
        observed_ddls: list[tuple[int, str | None, str]] = []
        for idx, evs in enumerate(events_by_idx):
            for ev in evs:
                if ev["event_type_code"] == EVENT_QUERY and ev["sql"] not in {"BEGIN", "COMMIT"}:
                    observed_ddls.append((idx, ev["database"], ev["sql"]))
        if observed_ddls != expected_ddls:
            raise AssertionError(
                f"{name}: DDL mismatch between binlog and expected.json:\n"
                f"observed={observed_ddls}\nexpected={expected_ddls}"
            )

        all_types = {ev["event_type_code"] for evs in events_by_idx for ev in evs}
        if name == "04a_compressed":
            if EVENT_TRANSACTION_PAYLOAD not in all_types:
                raise AssertionError(f"{name}: missing Transaction_payload event in {files}")
        elif name == "04b_minimal_image":
            # shop.items_basic has 3 columns (bits 0,1,2 => full=0x07).
            # Expect Write_rows with bitmap 0x05 (id, status; payload omitted)
            # and Update_rows with before=0x01 (id), after=0x04 (status).
            write_bitmaps = [
                ev["rows_bitmap"]["bitmap_a_hex"]
                for evs in events_by_idx
                for ev in evs
                if ev["event_type_code"] == EVENT_WRITE_ROWS_V2
            ]
            update_bitmaps = [
                (ev["rows_bitmap"]["bitmap_a_hex"], ev["rows_bitmap"]["bitmap_b_hex"])
                for evs in events_by_idx
                for ev in evs
                if ev["event_type_code"] == EVENT_UPDATE_ROWS_V2
            ]
            if "05" not in write_bitmaps:
                raise AssertionError(f"{name}: expected MINIMAL Write_rows bitmap '05', got {write_bitmaps}")
            if ("01", "04") not in update_bitmaps:
                raise AssertionError(f"{name}: expected MINIMAL Update_rows ('01', '04'), got {update_bitmaps}")
        elif name == "04c_unsupported_types":
            if EVENT_PARTIAL_UPDATE_ROWS not in all_types:
                raise AssertionError(f"{name}: missing PARTIAL_UPDATE_ROWS_EVENT (39) in {files}")


def normalize_expected_value(val: Any) -> Any:
    """Convert expected.json tagged values into plain Python objects for DB comparison."""
    if isinstance(val, dict):
        if "bytes_hex" in val:
            return bytes.fromhex(val["bytes_hex"])
        if "unsupported_type" in val:
            if val["unsupported_type"] == "JSON":
                return val["value"]
            return val["value"]
    return val


def simulate_final_state(scenarios: list[dict[str, Any]]) -> dict[str, dict[Any, dict[str, Any]]]:
    """Replay `expected.json` stream in order to compute expected final DB rows."""
    tables: dict[str, dict[Any, dict[str, Any]]] = {}
    for sc in scenarios:
        for item in sc["expected"]["stream"]:
            if item["kind"] == "ddl":
                sql = item["ddl"]["sql"]
                if sql.startswith("DROP TABLE"):
                    tables.pop("shop.temp_reuse", None)
                elif sql == "ALTER TABLE shop.orders ADD COLUMN note VARCHAR(32) NULL":
                    for row in tables.get("shop.orders", {}).values():
                        row.setdefault("note", None)
                continue
            for row in item["rows"]:
                fq = f"{row['database']}.{row['table']}"
                tstate = tables.setdefault(fq, {})
                pk_cols = row["primary_key"]
                op = row["op"]
                if op == 1:  # insert
                    after = {k: normalize_expected_value(v) for k, v in row["after"].items()}
                    if fq == "shop.items_basic":
                        after.setdefault("payload", None)
                    pk = tuple(after[c] for c in pk_cols)
                    tstate[pk] = after
                elif op == 2:  # update
                    before = {k: normalize_expected_value(v) for k, v in row["before"].items()}
                    after = {k: normalize_expected_value(v) for k, v in row["after"].items()}
                    old_pk = tuple(before[c] for c in pk_cols)
                    existing = tstate.pop(old_pk)
                    merged = {**existing, **after}
                    new_pk = tuple(merged[c] for c in pk_cols)
                    tstate[new_pk] = merged
                elif op == 3:  # delete
                    before = {k: normalize_expected_value(v) for k, v in row["before"].items()}
                    old_pk = tuple(before[c] for c in pk_cols)
                    tstate.pop(old_pk)
    return tables


def verify_live_db_state(container: str, scenarios: list[dict[str, Any]]) -> dict[str, int]:
    """Query all tables in live MySQL and assert exact equality with simulated expected.json."""
    expected_state = simulate_final_state(scenarios)
    counts: dict[str, int] = {}

    def query_json_rows(sql: str) -> list[dict[str, Any]]:
        out = exec_mysql(container, sql)
        return parse_tsv_rows(out)

    # 1. items_basic
    obs_items = {
        int(r["id"]): {
            "id": int(r["id"]),
            "payload": None if r["payload_hex"] == "NULL" else bytes.fromhex(r["payload_hex"]),
            "status": int(r["status"]),
        }
        for r in query_json_rows(
            "SELECT id, IFNULL(HEX(payload), 'NULL') AS payload_hex, status FROM shop.items_basic ORDER BY id;"
        )
    }
    exp_items = {pk[0]: row for pk, row in expected_state["shop.items_basic"].items()}
    assert obs_items == exp_items, f"items_basic mismatch:\nobs={obs_items}\nexp={exp_items}"
    counts["shop.items_basic"] = len(obs_items)

    # 2. all_types
    int_cols = ["id", "i8", "u8", "i16", "u16", "i24", "u24", "i32", "u32", "i64", "u64"]
    obs_all = {}
    for r in query_json_rows(
        "SELECT id, i8, u8, i16, u16, i24, u24, i32, u32, i64, u64, "
        "IF(txt IS NULL, 'NULL', HEX(CAST(txt AS BINARY))) AS txt_hex, "
        "IFNULL(HEX(bin), 'NULL') AS bin_hex FROM shop.all_types ORDER BY id;"
    ):
        row_dict: dict[str, Any] = {
            c: None if r[c] == "NULL" else int(r[c]) for c in int_cols
        }
        row_dict["txt"] = None if r["txt_hex"] == "NULL" else bytes.fromhex(r["txt_hex"]).decode("utf-8")
        row_dict["bin"] = None if r["bin_hex"] == "NULL" else bytes.fromhex(r["bin_hex"])
        obs_all[row_dict["id"]] = row_dict
    exp_all = {pk[0]: row for pk, row in expected_state["shop.all_types"].items()}
    assert obs_all == exp_all, f"all_types mismatch:\nobs={obs_all}\nexp={exp_all}"
    counts["shop.all_types"] = len(obs_all)

    # 3. orders
    obs_orders = {
        int(r["id"]): {
            "id": int(r["id"]),
            "customer_id": int(r["customer_id"]),
            "status": r["status"],
            "note": None if r["note"] == "NULL" else r["note"],
        }
        for r in query_json_rows(
            "SELECT id, customer_id, status, IFNULL(note, 'NULL') AS note FROM shop.orders ORDER BY id;"
        )
    }
    exp_orders = {pk[0]: row for pk, row in expected_state["shop.orders"].items()}
    assert obs_orders == exp_orders, f"orders mismatch:\nobs={obs_orders}\nexp={exp_orders}"
    counts["shop.orders"] = len(obs_orders)

    # 4. order_items
    obs_oi = {
        int(r["id"]): {
            "id": int(r["id"]),
            "order_id": int(r["order_id"]),
            "sku": r["sku"],
            "qty": int(r["qty"]),
        }
        for r in query_json_rows(
            "SELECT id, order_id, sku, qty FROM shop.order_items ORDER BY id;"
        )
    }
    exp_oi = {pk[0]: row for pk, row in expected_state["shop.order_items"].items()}
    assert obs_oi == exp_oi, f"order_items mismatch:\nobs={obs_oi}\nexp={exp_oi}"
    counts["shop.order_items"] = len(obs_oi)

    # 5. excluded_audit
    obs_audit = {
        int(r["id"]): {"id": int(r["id"]), "msg": r["msg"]}
        for r in query_json_rows("SELECT id, msg FROM shop.excluded_audit ORDER BY id;")
    }
    exp_audit = {pk[0]: row for pk, row in expected_state["shop.excluded_audit"].items()}
    assert obs_audit == exp_audit, f"excluded_audit mismatch:\nobs={obs_audit}\nexp={exp_audit}"
    counts["shop.excluded_audit"] = len(obs_audit)

    # 6. temp_reuse
    obs_reuse = {
        int(r["id"]): {"id": int(r["id"]), "val": r["val"]}
        for r in query_json_rows("SELECT id, val FROM shop.temp_reuse ORDER BY id;")
    }
    exp_reuse = {pk[0]: row for pk, row in expected_state["shop.temp_reuse"].items()}
    assert obs_reuse == exp_reuse, f"temp_reuse mismatch:\nobs={obs_reuse}\nexp={exp_reuse}"
    counts["shop.temp_reuse"] = len(obs_reuse)

    # 7. extra_types
    obs_extra = {
        int(r["id"]): {
            "id": int(r["id"]),
            "dec_col": r["dec_col"],
            "dt": r["dt"],
            "j": json.loads(r["j"]),
        }
        for r in query_json_rows(
            "SELECT id, CAST(dec_col AS CHAR) AS dec_col, DATE_FORMAT(dt, '%Y-%m-%d %H:%i:%s') AS dt, j FROM shop.extra_types ORDER BY id;"
        )
    }
    exp_extra = {pk[0]: row for pk, row in expected_state["shop.extra_types"].items()}
    assert obs_extra == exp_extra, f"extra_types mismatch:\nobs={obs_extra}\nexp={exp_extra}"
    counts["shop.extra_types"] = len(obs_extra)

    # 8. wide_100cols
    wide_cols = ", ".join(f"c{k:02d}" for k in range(100))
    obs_wide = {
        int(r["c00"]): {f"c{k:02d}": int(r[f"c{k:02d}"]) for k in range(100)}
        for r in query_json_rows(f"SELECT {wide_cols} FROM shop.wide_100cols ORDER BY c00;")
    }
    exp_wide = {pk[0]: row for pk, row in expected_state["shop.wide_100cols"].items()}
    assert obs_wide == exp_wide, "wide_100cols mismatch"
    counts["shop.wide_100cols"] = len(obs_wide)

    return counts


def write_sha256sums(target_dir: Path) -> None:
    """Write deterministic SHA256SUMS for all files under `target_dir` and verify it."""
    entries: list[str] = []
    for file_path in sorted(target_dir.rglob("*")):
        if not file_path.is_file() or file_path.name == "SHA256SUMS":
            continue
        rel = file_path.relative_to(target_dir).as_posix()
        digest = hashlib.sha256(file_path.read_bytes()).hexdigest()
        entries.append(f"{digest}  {rel}")
    sums_path = target_dir / "SHA256SUMS"
    sums_path.write_text("\n".join(entries) + "\n", encoding="utf-8")
    res = run_cmd(["shasum", "-a", "256", "-c", "SHA256SUMS"], cwd=target_dir)
    if res.returncode != 0:
        raise RuntimeError(f"shasum verification failed in {target_dir}:\n{res.stdout}\n{res.stderr}")


def generate_for_target(spec: TargetSpec) -> dict[str, Any]:
    """Run ephemeral MySQL container for `spec`, generate fixtures, and validate outputs."""
    container = f"binflow-b02-{spec.key}-{os.getpid()}"
    target_dir = FIXTURES_ROOT / spec.key
    sql_dir = target_dir / "sql"
    binlog_dir = target_dir / "binlogs"

    # Reset target directory cleanly so regeneration never leaves stale artifacts.
    if target_dir.exists():
        shutil.rmtree(target_dir)
    sql_dir.mkdir(parents=True, exist_ok=True)
    binlog_dir.mkdir(parents=True, exist_ok=True)

    scenarios = build_scenarios()
    run_cmd(["docker", "rm", "-f", container], check=False)

    try:
        print(f"[{spec.key}] Starting {spec.image} container {container}...")
        run_cmd(
            [
                "docker",
                "run",
                "-d",
                "--name",
                container,
                "-e",
                f"MYSQL_ROOT_PASSWORD={ROOT_PASSWORD}",
                spec.image,
                *MYSQL_FLAGS,
            ]
        )
        wait_for_mysql(container)
        exec_mysql(container, spec.reset_sql)

        # Query server variables after reset.
        var_exprs = ", ".join(f"@@{v} AS `{v}`" for v in QUERY_VARIABLES)
        vars_row = parse_tsv_rows(exec_mysql(container, f"SELECT {var_exprs};"))[0]

        scenario_meta: dict[str, Any] = {}
        scenario_files: dict[str, list[str]] = {}
        seen_binlogs: set[str] = set()

        for sc in scenarios:
            name = sc["name"]
            sql_text = sc["sql"]
            sql_file = sql_dir / f"{name}.sql"
            sql_file.write_text(sql_text, encoding="utf-8")

            gtid_before = parse_tsv_rows(exec_mysql(container, "SELECT @@gtid_executed AS g;"))[0]["g"]
            logs_before = [r["Log_name"] for r in parse_tsv_rows(exec_mysql(container, "SHOW BINARY LOGS;"))]
            if not seen_binlogs:
                # Before first scenario, mysql-bin.000001 is the active clean file.
                active_at_start = logs_before[-1]
            else:
                new_logs = [fn for fn in logs_before if fn not in seen_binlogs]
                if len(new_logs) != 1:
                    raise RuntimeError(f"{name}: expected 1 new active binlog, got {new_logs}")
                active_at_start = new_logs[0]

            exec_mysql(container, sql_text)
            gtid_after = parse_tsv_rows(exec_mysql(container, "SELECT @@gtid_executed AS g;"))[0]["g"]
            if sc["flush_after"]:
                exec_mysql(container, "FLUSH BINARY LOGS;")

            logs_now = [r["Log_name"] for r in parse_tsv_rows(exec_mysql(container, "SHOW BINARY LOGS;"))]
            if sc["flush_after"]:
                # All logs from active_at_start up to the file before the newly rotated empty tail belong to this scenario.
                start_idx = logs_now.index(active_at_start)
                owned_files = logs_now[start_idx:-1]
            else:
                start_idx = logs_now.index(active_at_start)
                owned_files = logs_now[start_idx:]

            if len(owned_files) != sc["expected_file_count"]:
                raise RuntimeError(
                    f"{name}: expected {sc['expected_file_count']} binlog files, got {owned_files}"
                )
            seen_binlogs.update(owned_files)
            scenario_files[name] = owned_files

            show_events: list[dict[str, Any]] = []
            for fname in owned_files:
                for ev in parse_tsv_rows(exec_mysql(container, f"SHOW BINLOG EVENTS IN '{fname}';")):
                    show_events.append(
                        {
                            "log_name": ev["Log_name"],
                            "pos": int(ev["Pos"]),
                            "event_type": ev["Event_type"],
                            "server_id": int(ev["Server_id"]),
                            "end_log_pos": int(ev["End_log_pos"]),
                            "info": ev["Info"],
                        }
                    )

            scenario_meta[name] = {
                "sql_file": f"sql/{name}.sql",
                "binlog_files": owned_files,
                "start_position": {"filename": owned_files[0], "position": 4},
                "end_position": {
                    "filename": owned_files[-1],
                    "position": show_events[-1]["end_log_pos"],
                },
                "gtid_executed_before": gtid_before,
                "gtid_executed_after": gtid_after,
                "show_binlog_events": show_events,
            }

        # Verify live database state matches expected.json before extracting files.
        table_counts = verify_live_db_state(container, scenarios)

        # Record SHOW BINARY LOGS and copy raw binlog files out.
        binary_logs = [
            {
                "log_name": r["Log_name"],
                "file_size": int(r["File_size"]),
                "encrypted": r["Encrypted"],
            }
            for r in parse_tsv_rows(exec_mysql(container, "SHOW BINARY LOGS;"))
        ]
        vars_row_final = parse_tsv_rows(exec_mysql(container, f"SELECT {var_exprs};"))[0]

        ls_out = run_cmd(["docker", "exec", container, "ls", "-1", "/var/lib/mysql"]).stdout
        container_binlogs = sorted(
            fn for fn in ls_out.splitlines() if re.fullmatch(r"mysql-bin\.\d+", fn)
        )
        if container_binlogs != [entry["log_name"] for entry in binary_logs]:
            raise RuntimeError(
                f"Container binlog files {container_binlogs} != SHOW BINARY LOGS {binary_logs}"
            )

        parsed_by_file: dict[str, list[dict[str, Any]]] = {}
        total_binlog_bytes = 0
        for entry in binary_logs:
            fname = entry["log_name"]
            dest = binlog_dir / fname
            run_cmd(["docker", "cp", f"{container}:/var/lib/mysql/{fname}", str(dest)])
            actual_size = dest.stat().st_size
            if actual_size != entry["file_size"]:
                raise RuntimeError(
                    f"{fname}: copied size {actual_size} != SHOW BINARY LOGS size {entry['file_size']}"
                )
            total_binlog_bytes += actual_size
            parsed_by_file[fname] = parse_binlog_events_raw(dest)

        if total_binlog_bytes >= MAX_TOTAL_BINLOG_BYTES:
            raise RuntimeError(
                f"{spec.key}: total binlog size {total_binlog_bytes} >= {MAX_TOTAL_BINLOG_BYTES}"
            )

        verify_scenario_binary_features(scenarios, parsed_by_file, scenario_files)

        # Attach raw parsed positions/flags to scenario metadata.
        for name, meta in scenario_meta.items():
            meta["raw_events"] = {
                fname: parsed_by_file[fname] for fname in meta["binlog_files"]
            }

        metadata = {
            "schema_version": 1,
            "image": spec.image,
            "mysql_series": spec.mysql_series,
            "docker_flags": list(MYSQL_FLAGS),
            "server": {
                "version": vars_row_final["version"],
                "version_comment": vars_row_final["version_comment"],
                "server_id": int(vars_row_final["server_id"]),
                "server_uuid": vars_row_final["server_uuid"],
                "gtid_executed": vars_row_final["gtid_executed"],
            },
            "variables": {
                k: (int(v) if k in {"server_id", "max_allowed_packet"} else v)
                for k, v in vars_row.items()
            },
            "binary_logs": binary_logs,
            "total_binlog_bytes": total_binlog_bytes,
            "final_table_row_counts": table_counts,
            "scenarios": scenario_meta,
        }
        (target_dir / "metadata.json").write_text(
            json.dumps(metadata, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

        expected = {
            "schema_version": 1,
            "mysql_series": spec.mysql_series,
            "value_encoding": {
                "null": "SQL NULL",
                "integer": "JSON integer (exact signed/unsigned value)",
                "string": "JSON string (utf8mb4)",
                "binary": {"bytes_hex": "lowercase hex", "bytes_base64": "standard base64"},
                "omitted_key_in_row_image": "Column omitted from binlog row image (binlog_row_image=MINIMAL), distinct from SQL NULL",
                "unsupported_decimal": {"unsupported_type": "DECIMAL", "value": "decimal string"},
                "unsupported_datetime": {"unsupported_type": "DATETIME", "value": "YYYY-MM-DD HH:MM:SS"},
                "unsupported_json": {"unsupported_type": "JSON", "value": "JSON object"},
            },
            "scenarios": {sc["name"]: sc["expected"] for sc in scenarios},
        }
        (target_dir / "expected.json").write_text(
            json.dumps(expected, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

        write_sha256sums(target_dir)
        print(
            f"[{spec.key}] Done: MySQL {metadata['server']['version']}, "
            f"{len(binary_logs)} binlogs, {total_binlog_bytes} bytes total."
        )
        return metadata
    finally:
        run_cmd(["docker", "rm", "-f", container], check=False)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate MySQL 8.0/8.4 binlog fixtures.")
    parser.add_argument(
        "--targets",
        nargs="+",
        choices=sorted(TARGETS),
        default=["mysql80", "mysql84"],
        help="Target MySQL fixture series to generate.",
    )
    args = parser.parse_args(argv)

    for key in args.targets:
        generate_for_target(TARGETS[key])
    return 0


if __name__ == "__main__":
    sys.exit(main())
