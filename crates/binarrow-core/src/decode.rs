//! TableMap metadata resolution, DecodePlan compilation, and zero-DTO Arrow decoding.

use std::{collections::HashSet, sync::Arc};

use arrow_array::{
    builder::{
        BinaryBuilder, Int16Builder, Int32Builder, Int64Builder, Int8Builder, StringBuilder,
        UInt16Builder, UInt32Builder, UInt64Builder, UInt8Builder,
    },
    ArrayRef, RecordBatch, StructArray,
};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::{DataType, Field, Fields, Schema};
use mysql_common::{
    binlog::{
        consts::BinlogVersion,
        events::{FormatDescriptionEvent, OptionalMetaExtractor, TableMapEvent},
        BinlogCtx,
    },
    collations::{Collation, CollationId},
    constants::ColumnType,
    io::ParseBuf,
    proto::MyDeserialize,
};
use sha2::{Digest, Sha256};

use crate::{
    error::BinarrowError,
    event::event_type,
    position::{ColumnSelection, Subscription},
};

/// Row operation codes stored in `TableBatch.data` column `op: uint8`.
pub const OP_INSERT: u8 = 1;
pub const OP_UPDATE: u8 = 2;
pub const OP_DELETE: u8 = 3;

const SCHEMA_ID_DOMAIN: &[u8] = b"binarrow:schema:v1\0";
const CHARSET_BINARY: u16 = CollationId::BINARY as u16;
pub(crate) const MAX_ARROW_I32_BYTES: usize = i32::MAX as usize;

/// Supported column types in binarrow v0.1 direct Arrow decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupportedColType {
    Int8,
    UInt8,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Int64,
    UInt64,
    Binary,
    Utf8,
}

impl SupportedColType {
    /// Returns the Arrow `DataType` produced for this column.
    pub fn arrow_type(self) -> DataType {
        match self {
            Self::Int8 => DataType::Int8,
            Self::UInt8 => DataType::UInt8,
            Self::Int16 => DataType::Int16,
            Self::UInt16 => DataType::UInt16,
            Self::Int32 => DataType::Int32,
            Self::UInt32 => DataType::UInt32,
            Self::Int64 => DataType::Int64,
            Self::UInt64 => DataType::UInt64,
            Self::Binary => DataType::Binary,
            Self::Utf8 => DataType::Utf8,
        }
    }
}

/// Wire layout used to decode or fast-skip a column in a `RowsEvent` row image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireLayout {
    I8,
    U8,
    I16,
    U16,
    I24,
    U24,
    I32,
    U32,
    I64,
    U64,
    Blob { len_bytes: u8 },
    VarBytes { len_is_two_bytes: bool },
    FixedBytes { len: usize },
    FixedLen(usize),
}

/// Metadata for a single column extracted from `TableMapEvent` + `FULL` optional metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSchema {
    pub name: String,
    pub raw_type: u8,
    pub col_type: ColumnType,
    pub meta: [u8; 2],
    pub meta_len: u8,
    pub is_unsigned: bool,
    pub charset_id: Option<u16>,
    pub nullable: bool,
}

/// Normalized physical table schema extracted from a `TableMapEvent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    pub table_id: u64,
    pub database: String,
    pub table: String,
    pub columns: Vec<ColumnSchema>,
    pub primary_key: Vec<String>,
    pub schema_id: Vec<u8>,
}

/// Pre-compiled step for a wire column in row order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnOp {
    Decode {
        target_idx: usize,
        arrow_col: SupportedColType,
        wire: WireLayout,
    },
    Skip {
        wire: WireLayout,
    },
}

/// Result of matching a `TableSchema` against a `Subscription`.
#[derive(Debug, Clone)]
pub enum TableAction {
    Ignored,
    Decode(Arc<DecodePlan>),
}

/// Pre-resolved decoding plan for one `(TableSchema, ColumnSelection)` pair.
#[derive(Debug, Clone)]
pub struct DecodePlan {
    pub table_id: u64,
    pub database: String,
    pub table: String,
    pub schema_id: Vec<u8>,
    pub primary_key: Vec<String>,
    pub row_fields: Fields,
    pub batch_schema: Arc<Schema>,
    pub wire_ops: Vec<ColumnOp>,
    pub wire_to_target: Vec<Option<usize>>,
    pub target_types: Vec<SupportedColType>,
    pub target_nullables: Vec<bool>,
}

/// Constructs a default Binlog v4 `FormatDescriptionEvent` for `mysql_common` parsing helpers.
pub fn default_v4_fde() -> FormatDescriptionEvent<'static> {
    FormatDescriptionEvent::new(BinlogVersion::Version4)
}

/// Parses a `TABLE_MAP_EVENT` payload (19-byte header and trailing CRC32 already stripped)
/// into a normalized `TableSchema`, enforcing `binlog_row_metadata=FULL`.
pub fn parse_table_map(payload: &[u8]) -> Result<TableSchema, BinarrowError> {
    let fde = default_v4_fde();
    let ctx = BinlogCtx::new(payload.len(), &fde, event_type::TABLE_MAP_EVENT);
    let mut pb = ParseBuf(payload);
    let tme = TableMapEvent::deserialize(ctx, &mut pb).map_err(|err| {
        BinarrowError::InvalidEvent(format!("failed to parse TABLE_MAP_EVENT: {err}"))
    })?;

    let table_id = tme.table_id();
    let database = std::str::from_utf8(tme.database_name_raw())
        .map_err(|err| BinarrowError::InvalidEvent(format!("invalid database name UTF-8: {err}")))?
        .to_owned();
    let table = std::str::from_utf8(tme.table_name_raw())
        .map_err(|err| BinarrowError::InvalidEvent(format!("invalid table name UTF-8: {err}")))?
        .to_owned();

    let col_count = usize::try_from(tme.columns_count()).map_err(|_| {
        BinarrowError::InvalidEvent("TABLE_MAP_EVENT column count exceeds usize".into())
    })?;
    if col_count == 0 {
        return Err(BinarrowError::InvalidEvent(format!(
            "TABLE_MAP_EVENT for {database}.{table} has 0 columns"
        )));
    }
    let opt_meta = OptionalMetaExtractor::new(tme.iter_optional_meta()).map_err(|err| {
        BinarrowError::InvalidEvent(format!("invalid TABLE_MAP_EVENT optional metadata: {err}"))
    })?;

    let names: Vec<String> = opt_meta
        .iter_column_name()
        .map(|res| {
            res.map_err(|err| {
                BinarrowError::InvalidEvent(format!("invalid column name metadata: {err}"))
            })
            .and_then(|cn| {
                std::str::from_utf8(cn.name_raw())
                    .map(str::to_owned)
                    .map_err(|err| {
                        BinarrowError::InvalidEvent(format!("invalid column name UTF-8: {err}"))
                    })
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    if names.len() != col_count {
        return Err(BinarrowError::UnsupportedEvent(format!(
            "TABLE_MAP_EVENT for {database}.{table} lacks FULL column_name metadata (got {} of {col_count}; binlog_row_metadata=FULL is required)",
            names.len()
        )));
    }

    let mut signedness_iter = opt_meta.iter_signedness();
    let mut charset_iter = opt_meta.iter_charset();
    let null_bitmask = tme.null_bitmask();

    // Parse per-column metadata and real types in a single O(N) cursor pass over the raw slice
    // rather than calling TableMapEvent::get_column_metadata/get_column_type (which rescan 0..=i).
    let mut meta_rem = extract_table_map_metadata_slice(
        payload,
        tme.database_name_raw().len(),
        tme.table_name_raw().len(),
        col_count,
    )?;
    let mut columns = Vec::with_capacity(col_count);

    for (idx, col_name) in names.into_iter().enumerate() {
        let raw_type_opt = tme.get_raw_column_type(idx).map_err(|err| {
            BinarrowError::UnsupportedEvent(format!(
                "unknown column type in {database}.{table} column {col_name}: {err}"
            ))
        })?;
        let raw_col_type = raw_type_opt.ok_or_else(|| {
            BinarrowError::InvalidEvent(format!(
                "missing column type at index {idx} in {database}.{table}"
            ))
        })?;
        let (meta_bytes, next_meta_rem) = take_column_metadata(raw_col_type, meta_rem, false, idx)?;
        meta_rem = next_meta_rem;
        let real_col_type = resolve_real_column_type(raw_col_type, meta_bytes).map_err(|err| {
            BinarrowError::UnsupportedEvent(format!(
                "unsupported column type in {database}.{table} column {col_name}: {err}"
            ))
        })?;

        let meta_len = u8::try_from(meta_bytes.len()).unwrap_or(u8::MAX);
        let mut meta = [0u8; 2];
        if !meta_bytes.is_empty() {
            meta[0] = meta_bytes[0];
        }
        if meta_bytes.len() >= 2 {
            meta[1] = meta_bytes[1];
        }

        let is_unsigned = if raw_col_type.is_numeric_type() {
            signedness_iter.next().ok_or_else(|| {
                BinarrowError::UnsupportedEvent(format!(
                    "TABLE_MAP_EVENT for {database}.{table} lacks SIGNEDNESS metadata (binlog_row_metadata=FULL required)"
                ))
            })?
        } else {
            false
        };

        let charset_id = if real_col_type.is_character_type() {
            let cs = charset_iter
                .next()
                .ok_or_else(|| {
                    BinarrowError::UnsupportedEvent(format!(
                        "TABLE_MAP_EVENT for {database}.{table} lacks CHARSET metadata (binlog_row_metadata=FULL required)"
                    ))
                })?
                .map_err(|err| {
                    BinarrowError::InvalidEvent(format!(
                        "invalid charset metadata in {database}.{table}: {err}"
                    ))
                })?;
            Some(cs)
        } else {
            None
        };

        let nullable = null_bitmask.get(idx).as_deref().copied().unwrap_or(true);

        columns.push(ColumnSchema {
            name: col_name,
            raw_type: real_col_type as u8,
            col_type: real_col_type,
            meta,
            meta_len,
            is_unsigned,
            charset_id,
            nullable,
        });
    }

    let mut primary_key = Vec::new();
    for pk_res in opt_meta.iter_primary_key() {
        let pk_idx = pk_res.map_err(|err| {
            BinarrowError::InvalidEvent(format!("invalid primary key metadata: {err}"))
        })?;
        let pk_idx_usize = usize::try_from(pk_idx)
            .map_err(|_| BinarrowError::InvalidEvent("primary key column index overflow".into()))?;
        let col = columns.get(pk_idx_usize).ok_or_else(|| {
            BinarrowError::InvalidEvent(format!(
                "primary key index {pk_idx_usize} out of bounds for {database}.{table}"
            ))
        })?;
        primary_key.push(col.name.clone());
    }

    let schema_id = compute_schema_id(&database, &table, &columns, &primary_key);
    Ok(TableSchema {
        table_id,
        database,
        table,
        columns,
        primary_key,
        schema_id,
    })
}

fn extract_table_map_metadata_slice(
    payload: &[u8],
    db_len: usize,
    tbl_len: usize,
    col_count: usize,
) -> Result<&[u8], BinarrowError> {
    // Post-header (table_id 6B + flags 2B) + 1B db_len + db + NUL + 1B tbl_len + tbl + NUL.
    let offset = 8usize
        .checked_add(1 + db_len + 1)
        .and_then(|o| o.checked_add(1 + tbl_len + 1))
        .ok_or_else(|| BinarrowError::InvalidEvent("TABLE_MAP_EVENT offset overflow".into()))?;
    let after_names = payload.get(offset..).ok_or_else(|| {
        BinarrowError::InvalidEvent("truncated TABLE_MAP_EVENT before column count".into())
    })?;
    let (_cols_u64, after_col_cnt) = decode_lenenc_u64(after_names)?;
    let after_types = after_col_cnt.get(col_count..).ok_or_else(|| {
        BinarrowError::InvalidEvent("truncated TABLE_MAP_EVENT column types".into())
    })?;
    let (meta_block_len_u64, after_meta_len) = decode_lenenc_u64(after_types)?;
    let meta_block_len = usize::try_from(meta_block_len_u64).map_err(|_| {
        BinarrowError::InvalidEvent("TABLE_MAP_EVENT metadata length overflow".into())
    })?;
    after_meta_len.get(..meta_block_len).ok_or_else(|| {
        BinarrowError::InvalidEvent("truncated TABLE_MAP_EVENT column metadata block".into())
    })
}

fn take_column_metadata(
    col_type: ColumnType,
    rem: &[u8],
    is_array: bool,
    col_idx: usize,
) -> Result<(&[u8], &[u8]), BinarrowError> {
    let take_exact = |n: usize| -> Result<(&[u8], &[u8]), BinarrowError> {
        rem.split_at_checked(n).ok_or_else(|| {
            BinarrowError::UnsupportedEvent(format!(
                "unable to parse column metadata at column index {col_idx}"
            ))
        })
    };
    match col_type {
        ColumnType::MYSQL_TYPE_TINY_BLOB
        | ColumnType::MYSQL_TYPE_BLOB
        | ColumnType::MYSQL_TYPE_MEDIUM_BLOB
        | ColumnType::MYSQL_TYPE_LONG_BLOB
        | ColumnType::MYSQL_TYPE_DOUBLE
        | ColumnType::MYSQL_TYPE_FLOAT
        | ColumnType::MYSQL_TYPE_GEOMETRY
        | ColumnType::MYSQL_TYPE_TIME2
        | ColumnType::MYSQL_TYPE_DATETIME2
        | ColumnType::MYSQL_TYPE_TIMESTAMP2
        | ColumnType::MYSQL_TYPE_JSON
        | ColumnType::MYSQL_TYPE_VECTOR => take_exact(1),
        ColumnType::MYSQL_TYPE_VARCHAR => take_exact(if is_array { 3 } else { 2 }),
        ColumnType::MYSQL_TYPE_NEWDECIMAL
        | ColumnType::MYSQL_TYPE_SET
        | ColumnType::MYSQL_TYPE_ENUM
        | ColumnType::MYSQL_TYPE_STRING
        | ColumnType::MYSQL_TYPE_BIT => take_exact(2),
        ColumnType::MYSQL_TYPE_TYPED_ARRAY => {
            let Some((&first, after_first)) = rem.split_first() else {
                return Err(BinarrowError::UnsupportedEvent(format!(
                    "unable to parse column metadata at column index {col_idx}"
                )));
            };
            let elem_ty = ColumnType::try_from(first).map_err(|_| {
                BinarrowError::UnsupportedEvent(format!(
                    "unable to parse column metadata at column index {col_idx}"
                ))
            })?;
            take_column_metadata(elem_ty, after_first, true, col_idx)
        }
        ColumnType::MYSQL_TYPE_DECIMAL
        | ColumnType::MYSQL_TYPE_TINY
        | ColumnType::MYSQL_TYPE_SHORT
        | ColumnType::MYSQL_TYPE_LONG
        | ColumnType::MYSQL_TYPE_NULL
        | ColumnType::MYSQL_TYPE_TIMESTAMP
        | ColumnType::MYSQL_TYPE_LONGLONG
        | ColumnType::MYSQL_TYPE_INT24
        | ColumnType::MYSQL_TYPE_DATE
        | ColumnType::MYSQL_TYPE_TIME
        | ColumnType::MYSQL_TYPE_DATETIME
        | ColumnType::MYSQL_TYPE_YEAR
        | ColumnType::MYSQL_TYPE_NEWDATE
        | ColumnType::MYSQL_TYPE_UNKNOWN
        | ColumnType::MYSQL_TYPE_VAR_STRING => Ok((&[], rem)),
    }
}

fn resolve_real_column_type(
    raw_col_type: ColumnType,
    meta_bytes: &[u8],
) -> Result<ColumnType, String> {
    match raw_col_type {
        ColumnType::MYSQL_TYPE_DATE => Ok(ColumnType::MYSQL_TYPE_NEWDATE),
        ColumnType::MYSQL_TYPE_STRING => {
            let Some(&f1) = meta_bytes.first() else {
                return Ok(ColumnType::MYSQL_TYPE_STRING);
            };
            let real_byte = if f1 != 0 {
                f1 | 0x30
            } else {
                raw_col_type as u8
            };
            match real_byte {
                247 => Ok(ColumnType::MYSQL_TYPE_ENUM),
                248 => Ok(ColumnType::MYSQL_TYPE_SET),
                254 => Ok(ColumnType::MYSQL_TYPE_STRING),
                other => Err(format!("unexpected MYSQL_TYPE_STRING real type {other}")),
            }
        }
        _ => Ok(raw_col_type),
    }
}

fn compute_schema_id(
    database: &str,
    table: &str,
    columns: &[ColumnSchema],
    primary_key: &[String],
) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(SCHEMA_ID_DOMAIN);
    hash_str(&mut hasher, database);
    hash_str(&mut hasher, table);
    hash_usize(&mut hasher, columns.len());
    for col in columns {
        hash_str(&mut hasher, &col.name);
        hasher.update([col.raw_type, col.meta_len, col.meta[0], col.meta[1]]);
        hasher.update([u8::from(col.is_unsigned), u8::from(col.nullable)]);
        match col.charset_id {
            Some(cs) => {
                hasher.update([1u8]);
                hasher.update(cs.to_be_bytes());
            }
            None => hasher.update([0u8, 0, 0]),
        }
    }
    hash_usize(&mut hasher, primary_key.len());
    for pk in primary_key {
        hash_str(&mut hasher, pk);
    }
    hasher.finalize().to_vec()
}

fn hash_usize(hasher: &mut Sha256, v: usize) {
    hasher.update(u32::try_from(v).unwrap_or(u32::MAX).to_be_bytes());
}

fn hash_str(hasher: &mut Sha256, s: &str) {
    hash_usize(hasher, s.len());
    hasher.update(s.as_bytes());
}

/// Compiles a `DecodePlan` (or `Ignored`) for `schema` under `subscription`.
pub fn compile_table_action(
    schema: &TableSchema,
    subscription: &Subscription,
) -> Result<TableAction, BinarrowError> {
    let Some(selection) = subscription.selection_for(&schema.database, &schema.table) else {
        return Ok(TableAction::Ignored);
    };

    let selected_indices: Vec<usize> = match selection {
        ColumnSelection::All => (0..schema.columns.len()).collect(),
        ColumnSelection::Projected(requested) => {
            let mut indices = Vec::with_capacity(requested.len());
            let mut chosen = HashSet::with_capacity(requested.len());
            for req in requested {
                let Some(idx) = schema.columns.iter().position(|c| &c.name == req) else {
                    return Err(BinarrowError::SchemaMismatch(format!(
                        "projected column {req:?} does not exist in {}.{}",
                        schema.database, schema.table
                    )));
                };
                chosen.insert(req.as_str());
                indices.push(idx);
            }
            for pk_col in &schema.primary_key {
                if !chosen.contains(pk_col.as_str()) {
                    return Err(BinarrowError::SchemaMismatch(format!(
                        "projected columns for {}.{} omit primary key column {pk_col:?}",
                        schema.database, schema.table
                    )));
                }
            }
            indices
        }
    };

    let mut wire_to_target = vec![None; schema.columns.len()];
    let mut target_types = Vec::with_capacity(selected_indices.len());
    let mut target_nullables = Vec::with_capacity(selected_indices.len());
    let mut fields = Vec::with_capacity(selected_indices.len());
    let mut cached_projected: Vec<Option<(usize, SupportedColType, WireLayout)>> =
        vec![None; schema.columns.len()];

    for (target_idx, &wire_idx) in selected_indices.iter().enumerate() {
        wire_to_target[wire_idx] = Some(target_idx);
        let col = &schema.columns[wire_idx];
        let (arrow_col, wire) = resolve_supported_column(schema, col)?;
        cached_projected[wire_idx] = Some((target_idx, arrow_col, wire));
        target_types.push(arrow_col);
        target_nullables.push(col.nullable);
        fields.push(Field::new(&col.name, arrow_col.arrow_type(), col.nullable));
    }

    let mut wire_ops = Vec::with_capacity(schema.columns.len());
    for (wire_idx, col) in schema.columns.iter().enumerate() {
        if let Some((target_idx, arrow_col, wire)) = cached_projected[wire_idx] {
            wire_ops.push(ColumnOp::Decode {
                target_idx,
                arrow_col,
                wire,
            });
        } else {
            let (wire, _arrow_opt) = resolve_wire_layout(schema, col)?;
            wire_ops.push(ColumnOp::Skip { wire });
        }
    }

    let row_fields = Fields::from(fields);
    let struct_type = DataType::Struct(row_fields.clone());
    let batch_schema = Arc::new(Schema::new(vec![
        Field::new("op", DataType::UInt8, false),
        Field::new("before", struct_type.clone(), true),
        Field::new("after", struct_type, true),
    ]));

    Ok(TableAction::Decode(Arc::new(DecodePlan {
        table_id: schema.table_id,
        database: schema.database.clone(),
        table: schema.table.clone(),
        schema_id: schema.schema_id.clone(),
        primary_key: schema.primary_key.clone(),
        row_fields,
        batch_schema,
        wire_ops,
        wire_to_target,
        target_types,
        target_nullables,
    })))
}

fn is_utf8mb4_collation(cs: u16) -> bool {
    let cid = CollationId::from(cs);
    let collation = Collation::from(cid);
    collation.charset().eq_ignore_ascii_case("utf8mb4")
}

fn string_max_byte_len(meta: [u8; 2], meta_len: u8) -> usize {
    if meta_len >= 2 && meta[0] >= 1 {
        let b0 = meta[0] as usize;
        let b1 = meta[1] as usize;
        if (b0 & 0x30) != 0x30 {
            b1 | (((b0 & 0x30) ^ 0x30) << 4)
        } else {
            b1
        }
    } else if meta_len >= 2 {
        u16::from_le_bytes(meta) as usize
    } else {
        0
    }
}

fn resolve_bytes_or_utf8(
    schema: &TableSchema,
    col: &ColumnSchema,
    wire: WireLayout,
) -> (WireLayout, Option<SupportedColType>) {
    let supported = match col.charset_id {
        Some(CHARSET_BINARY) => Some(SupportedColType::Binary),
        Some(cs) if is_utf8mb4_collation(cs) => Some(SupportedColType::Utf8),
        _ => None,
    };
    let _ = schema;
    (wire, supported)
}

fn validate_blob_len_bytes(
    schema: &TableSchema,
    col: &ColumnSchema,
    len_bytes: u8,
) -> Result<u8, BinarrowError> {
    if !(1..=4).contains(&len_bytes) {
        return Err(BinarrowError::InvalidEvent(format!(
            "invalid variable length metadata {} on {}.{}.{}",
            len_bytes, schema.database, schema.table, col.name
        )));
    }
    Ok(len_bytes)
}

fn resolve_supported_column(
    schema: &TableSchema,
    col: &ColumnSchema,
) -> Result<(SupportedColType, WireLayout), BinarrowError> {
    let (wire, supported_opt) = resolve_wire_layout(schema, col)?;
    match supported_opt {
        Some(arrow_col) => Ok((arrow_col, wire)),
        None => Err(BinarrowError::UnsupportedEvent(format!(
            "unsupported column type {:?} (charset {:?}) on {}.{}.{}",
            col.col_type, col.charset_id, schema.database, schema.table, col.name
        ))),
    }
}

fn resolve_wire_layout(
    schema: &TableSchema,
    col: &ColumnSchema,
) -> Result<(WireLayout, Option<SupportedColType>), BinarrowError> {
    use ColumnType::*;
    match col.col_type {
        MYSQL_TYPE_TINY => Ok((
            if col.is_unsigned {
                WireLayout::U8
            } else {
                WireLayout::I8
            },
            Some(if col.is_unsigned {
                SupportedColType::UInt8
            } else {
                SupportedColType::Int8
            }),
        )),
        MYSQL_TYPE_SHORT => Ok((
            if col.is_unsigned {
                WireLayout::U16
            } else {
                WireLayout::I16
            },
            Some(if col.is_unsigned {
                SupportedColType::UInt16
            } else {
                SupportedColType::Int16
            }),
        )),
        MYSQL_TYPE_INT24 => Ok((
            if col.is_unsigned {
                WireLayout::U24
            } else {
                WireLayout::I24
            },
            Some(if col.is_unsigned {
                SupportedColType::UInt32
            } else {
                SupportedColType::Int32
            }),
        )),
        MYSQL_TYPE_LONG => Ok((
            if col.is_unsigned {
                WireLayout::U32
            } else {
                WireLayout::I32
            },
            Some(if col.is_unsigned {
                SupportedColType::UInt32
            } else {
                SupportedColType::Int32
            }),
        )),
        MYSQL_TYPE_LONGLONG => Ok((
            if col.is_unsigned {
                WireLayout::U64
            } else {
                WireLayout::I64
            },
            Some(if col.is_unsigned {
                SupportedColType::UInt64
            } else {
                SupportedColType::Int64
            }),
        )),
        MYSQL_TYPE_TINY_BLOB | MYSQL_TYPE_MEDIUM_BLOB | MYSQL_TYPE_LONG_BLOB | MYSQL_TYPE_BLOB => {
            let len_bytes = validate_blob_len_bytes(schema, col, col.meta[0])?;
            Ok(resolve_bytes_or_utf8(
                schema,
                col,
                WireLayout::Blob { len_bytes },
            ))
        }
        MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING => {
            let max_len = u16::from_le_bytes(col.meta) as usize;
            Ok(resolve_bytes_or_utf8(
                schema,
                col,
                WireLayout::VarBytes {
                    len_is_two_bytes: max_len >= 256,
                },
            ))
        }
        MYSQL_TYPE_STRING => {
            let max_len = string_max_byte_len(col.meta, col.meta_len);
            Ok(resolve_bytes_or_utf8(
                schema,
                col,
                WireLayout::VarBytes {
                    len_is_two_bytes: max_len >= 256,
                },
            ))
        }
        MYSQL_TYPE_FLOAT | MYSQL_TYPE_TIMESTAMP | MYSQL_TYPE_DATE | MYSQL_TYPE_NEWDATE => {
            Ok((WireLayout::FixedLen(4), None))
        }
        MYSQL_TYPE_DOUBLE | MYSQL_TYPE_DATETIME => Ok((WireLayout::FixedLen(8), None)),
        MYSQL_TYPE_YEAR => Ok((WireLayout::FixedLen(1), None)),
        MYSQL_TYPE_TIME => Ok((WireLayout::FixedLen(3), None)),
        MYSQL_TYPE_TIMESTAMP2 => {
            let frac_bytes = col.meta[0].div_ceil(2) as usize;
            Ok((WireLayout::FixedLen(4 + frac_bytes), None))
        }
        MYSQL_TYPE_DATETIME2 => {
            let frac_bytes = col.meta[0].div_ceil(2) as usize;
            Ok((WireLayout::FixedLen(5 + frac_bytes), None))
        }
        MYSQL_TYPE_TIME2 => {
            let frac_bytes = col.meta[0].div_ceil(2) as usize;
            Ok((WireLayout::FixedLen(3 + frac_bytes), None))
        }
        MYSQL_TYPE_BIT => {
            let n_bits = col.meta[1] as usize * 8 + col.meta[0] as usize;
            Ok((
                WireLayout::FixedBytes {
                    len: n_bits.div_ceil(8),
                },
                None,
            ))
        }
        MYSQL_TYPE_JSON => Ok((WireLayout::Blob { len_bytes: 4 }, None)),
        MYSQL_TYPE_GEOMETRY | MYSQL_TYPE_VECTOR => {
            let len_bytes = validate_blob_len_bytes(schema, col, col.meta[0])?;
            Ok((WireLayout::Blob { len_bytes }, None))
        }
        other => Err(BinarrowError::UnsupportedEvent(format!(
            "unsupported column type {other:?} on {}.{}.{}",
            schema.database, schema.table, col.name
        ))),
    }
}

/// Strongly typed Arrow column builder eliminating `Box<dyn ArrayBuilder>` virtual dispatch.
#[derive(Debug)]
pub enum TypedColumnBuilder {
    Int8(Int8Builder),
    UInt8(UInt8Builder),
    Int16(Int16Builder),
    UInt16(UInt16Builder),
    Int32(Int32Builder),
    UInt32(UInt32Builder),
    Int64(Int64Builder),
    UInt64(UInt64Builder),
    Binary(BinaryBuilder),
    Utf8(StringBuilder),
}

impl TypedColumnBuilder {
    pub fn new(kind: SupportedColType, capacity: usize) -> Self {
        match kind {
            SupportedColType::Int8 => Self::Int8(Int8Builder::with_capacity(capacity)),
            SupportedColType::UInt8 => Self::UInt8(UInt8Builder::with_capacity(capacity)),
            SupportedColType::Int16 => Self::Int16(Int16Builder::with_capacity(capacity)),
            SupportedColType::UInt16 => Self::UInt16(UInt16Builder::with_capacity(capacity)),
            SupportedColType::Int32 => Self::Int32(Int32Builder::with_capacity(capacity)),
            SupportedColType::UInt32 => Self::UInt32(UInt32Builder::with_capacity(capacity)),
            SupportedColType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            SupportedColType::UInt64 => Self::UInt64(UInt64Builder::with_capacity(capacity)),
            SupportedColType::Binary => {
                Self::Binary(BinaryBuilder::with_capacity(capacity, capacity * 32))
            }
            SupportedColType::Utf8 => {
                Self::Utf8(StringBuilder::with_capacity(capacity, capacity * 32))
            }
        }
    }

    /// Appends a SQL NULL when `nullable == true`, or a valid zero/empty placeholder when `nullable == false`
    /// (required by Arrow when a parent `StructArray` row image itself is NULL).
    pub fn append_absent(&mut self, nullable: bool) {
        if nullable {
            self.append_null();
        } else {
            match self {
                Self::Int8(b) => b.append_value(0),
                Self::UInt8(b) => b.append_value(0),
                Self::Int16(b) => b.append_value(0),
                Self::UInt16(b) => b.append_value(0),
                Self::Int32(b) => b.append_value(0),
                Self::UInt32(b) => b.append_value(0),
                Self::Int64(b) => b.append_value(0),
                Self::UInt64(b) => b.append_value(0),
                Self::Binary(b) => b.append_value([]),
                Self::Utf8(b) => b.append_value(""),
            }
        }
    }

    pub fn append_null(&mut self) {
        match self {
            Self::Int8(b) => b.append_null(),
            Self::UInt8(b) => b.append_null(),
            Self::Int16(b) => b.append_null(),
            Self::UInt16(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::UInt32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::UInt64(b) => b.append_null(),
            Self::Binary(b) => b.append_null(),
            Self::Utf8(b) => b.append_null(),
        }
    }

    pub fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Int8(b) => Arc::new(b.finish()),
            Self::UInt8(b) => Arc::new(b.finish()),
            Self::Int16(b) => Arc::new(b.finish()),
            Self::UInt16(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::UInt32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::UInt64(b) => Arc::new(b.finish()),
            Self::Binary(b) => Arc::new(b.finish()),
            Self::Utf8(b) => Arc::new(b.finish()),
        }
    }

    pub fn approx_bytes(&self) -> usize {
        let len_hint = match self {
            Self::Int8(b) => b.capacity(),
            Self::UInt8(b) => b.capacity(),
            Self::Int16(b) => b.capacity() * 2,
            Self::UInt16(b) => b.capacity() * 2,
            Self::Int32(b) => b.capacity() * 4,
            Self::UInt32(b) => b.capacity() * 4,
            Self::Int64(b) => b.capacity() * 8,
            Self::UInt64(b) => b.capacity() * 8,
            Self::Binary(b) => b.values_slice().len() + b.offsets_slice().len() * 4,
            Self::Utf8(b) => b.values_slice().len() + b.offsets_slice().len() * 4,
        };
        len_hint + self.bitmap_bytes()
    }

    fn bitmap_bytes(&self) -> usize {
        use arrow_array::builder::ArrayBuilder as _;
        let len = match self {
            Self::Int8(b) => b.len(),
            Self::UInt8(b) => b.len(),
            Self::Int16(b) => b.len(),
            Self::UInt16(b) => b.len(),
            Self::Int32(b) => b.len(),
            Self::UInt32(b) => b.len(),
            Self::Int64(b) => b.len(),
            Self::UInt64(b) => b.len(),
            Self::Binary(b) => b.len(),
            Self::Utf8(b) => b.len(),
        };
        len.div_ceil(8)
    }
}

/// Struct column builder for `before` or `after` row images.
#[derive(Debug)]
pub struct RowImageBuilder {
    fields: Fields,
    cols: Vec<TypedColumnBuilder>,
    nullables: Vec<bool>,
    nulls: NullBufferBuilder,
}

impl RowImageBuilder {
    pub fn new(plan: &DecodePlan, capacity: usize) -> Self {
        let cols = plan
            .target_types
            .iter()
            .map(|&kind| TypedColumnBuilder::new(kind, capacity))
            .collect();
        Self {
            fields: plan.row_fields.clone(),
            cols,
            nullables: plan.target_nullables.clone(),
            nulls: NullBufferBuilder::new(capacity),
        }
    }

    pub fn append_null_image(&mut self) {
        for (col, &nullable) in self.cols.iter_mut().zip(&self.nullables) {
            col.append_absent(nullable);
        }
        self.nulls.append_null();
    }

    pub fn append_valid_header(&mut self) {
        self.nulls.append_non_null();
    }

    pub fn finish(&mut self) -> Result<StructArray, BinarrowError> {
        let arrays: Vec<ArrayRef> = self
            .cols
            .iter_mut()
            .map(TypedColumnBuilder::finish)
            .collect();
        let nulls = self.nulls.finish();
        if arrays.is_empty() {
            Ok(StructArray::new_empty_fields(
                nulls.as_ref().map_or(0, arrow_buffer::NullBuffer::len),
                nulls,
            ))
        } else {
            StructArray::try_new(self.fields.clone(), arrays, nulls).map_err(|err| {
                BinarrowError::InvalidEvent(format!("failed to build RowImage StructArray: {err}"))
            })
        }
    }

    pub fn approx_bytes(&self) -> usize {
        let children: usize = self.cols.iter().map(TypedColumnBuilder::approx_bytes).sum();
        children + self.nulls.len().div_ceil(8)
    }
}

/// Arrow builder accumulating `op`, `before`, `after` rows for one `(table, schema_id)`.
#[derive(Debug)]
pub struct TableBatchBuilder {
    pub plan: Arc<DecodePlan>,
    pub op: UInt8Builder,
    pub before: RowImageBuilder,
    pub after: RowImageBuilder,
    pub row_count: usize,
}

impl TableBatchBuilder {
    pub fn new(plan: Arc<DecodePlan>, capacity: usize) -> Self {
        let before = RowImageBuilder::new(&plan, capacity);
        let after = RowImageBuilder::new(&plan, capacity);
        Self {
            plan,
            op: UInt8Builder::with_capacity(capacity),
            before,
            after,
            row_count: 0,
        }
    }

    pub fn num_rows(&self) -> usize {
        self.row_count
    }

    pub fn approx_bytes(&self) -> usize {
        self.op.capacity() + self.before.approx_bytes() + self.after.approx_bytes()
    }

    /// Consumes accumulated rows and builds a validated Arrow `RecordBatch`.
    pub fn finish(mut self) -> Result<RecordBatch, BinarrowError> {
        let op_arr: ArrayRef = Arc::new(self.op.finish());
        let before_arr: ArrayRef = Arc::new(self.before.finish()?);
        let after_arr: ArrayRef = Arc::new(self.after.finish()?);
        RecordBatch::try_new(
            self.plan.batch_schema.clone(),
            vec![op_arr, before_arr, after_arr],
        )
        .map_err(|err| {
            BinarrowError::InvalidEvent(format!("failed to build TableBatch RecordBatch: {err}"))
        })
    }
}

/// Row operation kind decoded from a `Rows_log_event` v2 header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowsOp {
    Insert,
    Update,
    Delete,
}

/// Zero-copy view over a `WRITE_ROWS_EVENT_V2`, `UPDATE_ROWS_EVENT_V2`, or `DELETE_ROWS_EVENT_V2`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedRowsEvent<'a> {
    pub op: RowsOp,
    pub table_id: u64,
    pub flags: u16,
    pub num_columns: usize,
    pub before_bitmap: Option<&'a [u8]>,
    pub after_bitmap: Option<&'a [u8]>,
    pub rows_data: &'a [u8],
}

/// Decodes a MySQL length-encoded integer slice (`lenenc_int`), returning `(value, remaining)`.
pub fn decode_lenenc_u64(input: &[u8]) -> Result<(u64, &[u8]), BinarrowError> {
    let Some((&first, rest)) = input.split_first() else {
        return Err(BinarrowError::InvalidEvent(
            "unexpected EOF decoding length-encoded integer".into(),
        ));
    };
    match first {
        0..=0xfa => Ok((u64::from(first), rest)),
        0xfc => {
            let Some((b, tail)) = rest.split_first_chunk::<2>() else {
                return Err(BinarrowError::InvalidEvent(format!(
                    "truncated u16 length-encoded integer: need 2 bytes, remaining {}",
                    rest.len()
                )));
            };
            Ok((u64::from(u16::from_le_bytes(*b)), tail))
        }
        0xfd => {
            let Some((b, tail)) = rest.split_first_chunk::<3>() else {
                return Err(BinarrowError::InvalidEvent(format!(
                    "truncated u24 length-encoded integer: need 3 bytes, remaining {}",
                    rest.len()
                )));
            };
            Ok((u64::from(u32::from_le_bytes([b[0], b[1], b[2], 0])), tail))
        }
        0xfe => {
            let Some((b, tail)) = rest.split_first_chunk::<8>() else {
                return Err(BinarrowError::InvalidEvent(format!(
                    "truncated u64 length-encoded integer: need 8 bytes, remaining {}",
                    rest.len()
                )));
            };
            Ok((u64::from_le_bytes(*b), tail))
        }
        other => Err(BinarrowError::InvalidEvent(format!(
            "invalid length-encoded integer prefix 0x{other:02x}"
        ))),
    }
}

fn read_lenenc_u64(cursor: &mut RowCursor<'_>) -> Result<u64, BinarrowError> {
    let (val, tail) = decode_lenenc_u64(cursor.rest)?;
    cursor.rest = tail;
    Ok(val)
}

fn bitmap_all_set(bitmap: &[u8], num_columns: usize) -> bool {
    let full_bytes = num_columns / 8;
    if bitmap.len() < num_columns.div_ceil(8) {
        return false;
    }
    if bitmap[..full_bytes].iter().any(|&b| b != 0xff) {
        return false;
    }
    let rem = num_columns % 8;
    if rem > 0 {
        let mask = (1u8 << rem) - 1;
        if (bitmap[full_bytes] & mask) != mask {
            return false;
        }
    }
    true
}

/// Parses a `WRITE_ROWS_EVENT_V2` / `UPDATE_ROWS_EVENT_V2` / `DELETE_ROWS_EVENT_V2` payload
/// (19-byte header and trailing CRC32 stripped).
pub fn parse_rows_event<'a>(
    raw_event_type: u8,
    payload: &'a [u8],
) -> Result<ParsedRowsEvent<'a>, BinarrowError> {
    let op = match raw_event_type {
        event_type::WRITE_ROWS_EVENT_V2 => RowsOp::Insert,
        event_type::UPDATE_ROWS_EVENT_V2 => RowsOp::Update,
        event_type::DELETE_ROWS_EVENT_V2 => RowsOp::Delete,
        event_type::PARTIAL_UPDATE_ROWS_EVENT => {
            return Err(BinarrowError::UnsupportedEvent(
                "PARTIAL_UPDATE_ROWS_EVENT (type 39) is unsupported in v0.1".into(),
            ));
        }
        other => {
            return Err(BinarrowError::UnsupportedEvent(format!(
                "unsupported rows event type {other}"
            )));
        }
    };

    let mut cursor = RowCursor::new(payload);
    let tid = cursor.take_arr::<6>()?;
    let table_id = u64::from_le_bytes([tid[0], tid[1], tid[2], tid[3], tid[4], tid[5], 0, 0]);
    let flags = u16::from_le_bytes(cursor.take_arr::<2>()?);
    let extra_len = usize::from(u16::from_le_bytes(cursor.take_arr::<2>()?));
    if extra_len < 2 {
        return Err(BinarrowError::InvalidEvent(format!(
            "invalid RowsEvent extra_data_len {extra_len} (< 2)"
        )));
    }
    let _extra = cursor.take(extra_len - 2, "RowsEvent extra_data")?;
    let num_cols_u64 = read_lenenc_u64(&mut cursor)?;
    let num_columns = usize::try_from(num_cols_u64)
        .map_err(|_| BinarrowError::InvalidEvent("RowsEvent column count overflow".into()))?;
    let bitmap_len = num_columns.div_ceil(8);

    let (before_bitmap, after_bitmap) = match op {
        RowsOp::Insert => (None, Some(cursor.take(bitmap_len, "after_image bitmap")?)),
        RowsOp::Update => (
            Some(cursor.take(bitmap_len, "before_image bitmap")?),
            Some(cursor.take(bitmap_len, "after_image bitmap")?),
        ),
        RowsOp::Delete => (Some(cursor.take(bitmap_len, "before_image bitmap")?), None),
    };

    Ok(ParsedRowsEvent {
        op,
        table_id,
        flags,
        num_columns,
        before_bitmap,
        after_bitmap,
        rows_data: cursor.rest,
    })
}

/// Ensures the RowsEvent column presence bitmaps have ALL bits set (`binlog_row_image=FULL`).
pub fn verify_full_row_images(rows_event: &ParsedRowsEvent<'_>) -> Result<(), BinarrowError> {
    if let Some(before_bm) = rows_event.before_bitmap {
        if !bitmap_all_set(before_bm, rows_event.num_columns) {
            return Err(BinarrowError::UnsupportedEvent(
                "binlog_row_image is not FULL (missing columns in before-image bitmap)".into(),
            ));
        }
    }
    if let Some(after_bm) = rows_event.after_bitmap {
        if !bitmap_all_set(after_bm, rows_event.num_columns) {
            return Err(BinarrowError::UnsupportedEvent(
                "binlog_row_image is not FULL (missing columns in after-image bitmap)".into(),
            ));
        }
    }
    Ok(())
}

/// Pre-validates a `ParsedRowsEvent` without allocating any Arrow builders and measures
/// `(row_count, projected_variable_payload_bytes)` in O(rows) pointer steps.
pub fn measure_rows_event_prealloc(
    rows_event: &ParsedRowsEvent<'_>,
    plan: &DecodePlan,
) -> Result<(usize, usize), BinarrowError> {
    let col_count = plan.wire_ops.len();
    if rows_event.num_columns != col_count {
        return Err(BinarrowError::SchemaMismatch(format!(
            "RowsEvent column count {} does not match TableMap column count {col_count} for {}.{}",
            rows_event.num_columns, plan.database, plan.table
        )));
    }
    verify_full_row_images(rows_event)?;

    let mut cursor = RowCursor::new(rows_event.rows_data);
    let null_bitmap_len = col_count.div_ceil(8);
    let images_per_row = match rows_event.op {
        RowsOp::Update => 2usize,
        RowsOp::Insert | RowsOp::Delete => 1usize,
    };
    let mut row_count = 0usize;
    let mut projected_var_bytes = 0usize;

    while !cursor.is_empty() {
        for _ in 0..images_per_row {
            let null_bitmap = cursor.take(null_bitmap_len, "row null bitmap")?;
            for (col_idx, op) in plan.wire_ops.iter().enumerate() {
                let is_null = (null_bitmap[col_idx / 8] >> (col_idx % 8)) & 1 != 0;
                match op {
                    ColumnOp::Decode {
                        target_idx, wire, ..
                    } => {
                        if is_null {
                            if !plan.target_nullables[*target_idx] {
                                return Err(BinarrowError::InvalidEvent(format!(
                                    "NULL value in row bitmap for non-nullable column {}.{}",
                                    plan.table,
                                    plan.row_fields[*target_idx].name()
                                )));
                            }
                            continue;
                        }
                        let var_len = advance_cell(&mut cursor, *wire)?;
                        projected_var_bytes = projected_var_bytes.saturating_add(var_len);
                    }
                    ColumnOp::Skip { wire } => {
                        if !is_null {
                            advance_cell(&mut cursor, *wire)?;
                        }
                    }
                }
            }
        }
        row_count += 1;
    }

    Ok((row_count, projected_var_bytes))
}

/// Decodes all rows of a `ParsedRowsEvent` directly into `builder` according to `plan`,
/// returning the number of rows appended.
pub fn decode_rows_into_builder(
    rows_event: &ParsedRowsEvent<'_>,
    plan: &DecodePlan,
    builder: &mut TableBatchBuilder,
) -> Result<usize, BinarrowError> {
    let col_count = plan.wire_ops.len();
    if rows_event.num_columns != col_count {
        return Err(BinarrowError::SchemaMismatch(format!(
            "RowsEvent column count {} does not match TableMap column count {col_count} for {}.{}",
            rows_event.num_columns, plan.database, plan.table
        )));
    }
    verify_full_row_images(rows_event)?;

    let mut cursor = RowCursor::new(rows_event.rows_data);
    let null_bitmap_len = col_count.div_ceil(8);
    let mut appended = 0usize;

    match rows_event.op {
        RowsOp::Insert => {
            while !cursor.is_empty() {
                builder.op.append_value(OP_INSERT);
                builder.before.append_null_image();
                decode_one_row_image(
                    &mut cursor,
                    &plan.wire_ops,
                    null_bitmap_len,
                    &mut builder.after,
                )?;
                builder.row_count += 1;
                appended += 1;
            }
        }
        RowsOp::Update => {
            while !cursor.is_empty() {
                builder.op.append_value(OP_UPDATE);
                decode_one_row_image(
                    &mut cursor,
                    &plan.wire_ops,
                    null_bitmap_len,
                    &mut builder.before,
                )?;
                decode_one_row_image(
                    &mut cursor,
                    &plan.wire_ops,
                    null_bitmap_len,
                    &mut builder.after,
                )?;
                builder.row_count += 1;
                appended += 1;
            }
        }
        RowsOp::Delete => {
            while !cursor.is_empty() {
                builder.op.append_value(OP_DELETE);
                decode_one_row_image(
                    &mut cursor,
                    &plan.wire_ops,
                    null_bitmap_len,
                    &mut builder.before,
                )?;
                builder.after.append_null_image();
                builder.row_count += 1;
                appended += 1;
            }
        }
    }

    Ok(appended)
}

fn decode_one_row_image(
    cursor: &mut RowCursor<'_>,
    wire_ops: &[ColumnOp],
    null_bitmap_len: usize,
    image_builder: &mut RowImageBuilder,
) -> Result<(), BinarrowError> {
    let null_bitmap = cursor.take(null_bitmap_len, "row null bitmap")?;
    image_builder.append_valid_header();

    for (col_idx, op) in wire_ops.iter().enumerate() {
        let is_null = (null_bitmap[col_idx / 8] >> (col_idx % 8)) & 1 != 0;
        match op {
            ColumnOp::Decode {
                target_idx, wire, ..
            } => {
                if is_null {
                    if !image_builder.nullables[*target_idx] {
                        return Err(BinarrowError::InvalidEvent(format!(
                            "NULL value in row bitmap for non-nullable column {}",
                            image_builder.fields[*target_idx].name()
                        )));
                    }
                    image_builder.cols[*target_idx].append_null();
                } else {
                    decode_cell(cursor, *wire, &mut image_builder.cols[*target_idx])?;
                }
            }
            ColumnOp::Skip { wire } => {
                if !is_null {
                    skip_cell(cursor, *wire)?;
                }
            }
        }
    }

    Ok(())
}

fn decode_cell(
    cursor: &mut RowCursor<'_>,
    wire: WireLayout,
    builder: &mut TypedColumnBuilder,
) -> Result<(), BinarrowError> {
    match (wire, builder) {
        (WireLayout::I8, TypedColumnBuilder::Int8(b)) => {
            let v = cursor.take_u8()? as i8;
            b.append_value(v);
        }
        (WireLayout::U8, TypedColumnBuilder::UInt8(b)) => {
            let v = cursor.take_u8()?;
            b.append_value(v);
        }
        (WireLayout::I16, TypedColumnBuilder::Int16(b)) => {
            let bytes = cursor.take_arr::<2>()?;
            b.append_value(i16::from_le_bytes(bytes));
        }
        (WireLayout::U16, TypedColumnBuilder::UInt16(b)) => {
            let bytes = cursor.take_arr::<2>()?;
            b.append_value(u16::from_le_bytes(bytes));
        }
        (WireLayout::I24, TypedColumnBuilder::Int32(b)) => {
            let bytes = cursor.take_arr::<3>()?;
            let sign = if (bytes[2] & 0x80) != 0 { 0xff } else { 0x00 };
            b.append_value(i32::from_le_bytes([bytes[0], bytes[1], bytes[2], sign]));
        }
        (WireLayout::U24, TypedColumnBuilder::UInt32(b)) => {
            let bytes = cursor.take_arr::<3>()?;
            b.append_value(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], 0]));
        }
        (WireLayout::I32, TypedColumnBuilder::Int32(b)) => {
            let bytes = cursor.take_arr::<4>()?;
            b.append_value(i32::from_le_bytes(bytes));
        }
        (WireLayout::U32, TypedColumnBuilder::UInt32(b)) => {
            let bytes = cursor.take_arr::<4>()?;
            b.append_value(u32::from_le_bytes(bytes));
        }
        (WireLayout::I64, TypedColumnBuilder::Int64(b)) => {
            let bytes = cursor.take_arr::<8>()?;
            b.append_value(i64::from_le_bytes(bytes));
        }
        (WireLayout::U64, TypedColumnBuilder::UInt64(b)) => {
            let bytes = cursor.take_arr::<8>()?;
            b.append_value(u64::from_le_bytes(bytes));
        }
        (WireLayout::Blob { len_bytes }, TypedColumnBuilder::Binary(b)) => {
            let slice = take_blob_slice(cursor, len_bytes)?;
            check_arrow_i32_byte_capacity(
                b.values_slice().len(),
                b.offsets_slice().len(),
                slice.len(),
            )?;
            b.append_value(slice);
        }
        (WireLayout::Blob { len_bytes }, TypedColumnBuilder::Utf8(b)) => {
            let slice = take_blob_slice(cursor, len_bytes)?;
            let s = std::str::from_utf8(slice).map_err(|err| {
                BinarrowError::InvalidEvent(format!("invalid UTF-8 in text column: {err}"))
            })?;
            check_arrow_i32_byte_capacity(
                b.values_slice().len(),
                b.offsets_slice().len(),
                s.len(),
            )?;
            b.append_value(s);
        }
        (WireLayout::VarBytes { len_is_two_bytes }, TypedColumnBuilder::Binary(b)) => {
            let slice = take_var_slice(cursor, len_is_two_bytes)?;
            check_arrow_i32_byte_capacity(
                b.values_slice().len(),
                b.offsets_slice().len(),
                slice.len(),
            )?;
            b.append_value(slice);
        }
        (WireLayout::VarBytes { len_is_two_bytes }, TypedColumnBuilder::Utf8(b)) => {
            let slice = take_var_slice(cursor, len_is_two_bytes)?;
            let s = std::str::from_utf8(slice).map_err(|err| {
                BinarrowError::InvalidEvent(format!("invalid UTF-8 in utf8mb4 column: {err}"))
            })?;
            check_arrow_i32_byte_capacity(
                b.values_slice().len(),
                b.offsets_slice().len(),
                s.len(),
            )?;
            b.append_value(s);
        }
        _ => {
            return Err(BinarrowError::InvalidEvent(
                "internal decode plan builder/wire mismatch".into(),
            ));
        }
    }
    Ok(())
}

pub(crate) fn check_arrow_i32_byte_capacity(
    current_bytes: usize,
    current_offsets: usize,
    add_bytes: usize,
) -> Result<(), BinarrowError> {
    if current_bytes
        .checked_add(add_bytes)
        .is_none_or(|n| n > MAX_ARROW_I32_BYTES)
        || current_offsets > MAX_ARROW_I32_BYTES
    {
        return Err(BinarrowError::BatchBudgetExceeded(format!(
            "Arrow variable-length column buffer exceeds i32::MAX ({MAX_ARROW_I32_BYTES} bytes)"
        )));
    }
    Ok(())
}

fn skip_cell(cursor: &mut RowCursor<'_>, wire: WireLayout) -> Result<(), BinarrowError> {
    advance_cell(cursor, wire).map(|_| ())
}

fn advance_cell(cursor: &mut RowCursor<'_>, wire: WireLayout) -> Result<usize, BinarrowError> {
    match wire {
        WireLayout::I8 | WireLayout::U8 => {
            cursor.take(1, "1-byte int")?;
            Ok(0)
        }
        WireLayout::I16 | WireLayout::U16 => {
            cursor.take(2, "2-byte int")?;
            Ok(0)
        }
        WireLayout::I24 | WireLayout::U24 => {
            cursor.take(3, "3-byte int")?;
            Ok(0)
        }
        WireLayout::I32 | WireLayout::U32 => {
            cursor.take(4, "4-byte int")?;
            Ok(0)
        }
        WireLayout::I64 | WireLayout::U64 => {
            cursor.take(8, "8-byte int")?;
            Ok(0)
        }
        WireLayout::Blob { len_bytes } => Ok(take_blob_slice(cursor, len_bytes)?.len()),
        WireLayout::VarBytes { len_is_two_bytes } => {
            Ok(take_var_slice(cursor, len_is_two_bytes)?.len())
        }
        WireLayout::FixedBytes { len } | WireLayout::FixedLen(len) => {
            cursor.take(len, "fixed-length skipped column")?;
            Ok(0)
        }
    }
}

fn take_blob_slice<'a>(
    cursor: &mut RowCursor<'a>,
    len_bytes: u8,
) -> Result<&'a [u8], BinarrowError> {
    let n = match len_bytes {
        1 => usize::from(cursor.take_u8()?),
        2 => usize::from(u16::from_le_bytes(cursor.take_arr::<2>()?)),
        3 => {
            let b = cursor.take_arr::<3>()?;
            u32::from_le_bytes([b[0], b[1], b[2], 0]) as usize
        }
        4 => u32::from_le_bytes(cursor.take_arr::<4>()?) as usize,
        _ => {
            return Err(BinarrowError::InvalidEvent(format!(
                "invalid BLOB length prefix width {len_bytes}"
            )));
        }
    };
    cursor.take(n, "BLOB payload")
}

fn take_var_slice<'a>(
    cursor: &mut RowCursor<'a>,
    len_is_two_bytes: bool,
) -> Result<&'a [u8], BinarrowError> {
    let n = if len_is_two_bytes {
        usize::from(u16::from_le_bytes(cursor.take_arr::<2>()?))
    } else {
        usize::from(cursor.take_u8()?)
    };
    cursor.take(n, "VARCHAR payload")
}

struct RowCursor<'a> {
    rest: &'a [u8],
}

impl<'a> RowCursor<'a> {
    fn new(rest: &'a [u8]) -> Self {
        Self { rest }
    }

    fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    fn take(&mut self, len: usize, what: &str) -> Result<&'a [u8], BinarrowError> {
        let Some((head, tail)) = self.rest.split_at_checked(len) else {
            return Err(BinarrowError::InvalidEvent(format!(
                "truncated RowsEvent reading {what}: need {len} bytes, remaining {}",
                self.rest.len()
            )));
        };
        self.rest = tail;
        Ok(head)
    }

    fn take_u8(&mut self) -> Result<u8, BinarrowError> {
        Ok(self.take(1, "u8")?[0])
    }

    fn take_arr<const N: usize>(&mut self) -> Result<[u8; N], BinarrowError> {
        let slice = self.take(N, "fixed integer")?;
        slice
            .try_into()
            .map_err(|_| BinarrowError::InvalidEvent("fixed array length mismatch".into()))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::{
        event::VerifiedEvent, position::Subscription, tracker::TransactionTracker, BatchPolicy,
        BinlogHeader, BINLOG_HEADER_LEN,
    };

    fn push_test_lenenc(dst: &mut Vec<u8>, v: u64) {
        if v < 251 {
            dst.push(v as u8);
        } else if v < 65536 {
            dst.push(0xfc);
            dst.extend_from_slice(&(v as u16).to_le_bytes());
        } else {
            dst.push(0xfd);
            let b = (v as u32).to_le_bytes();
            dst.extend_from_slice(&b[..3]);
        }
    }

    fn build_tme_payload(
        table_id: u64,
        db: &str,
        table: &str,
        col_types: &[u8],
        col_meta: &[u8],
        col_names: &[&str],
        opt_extra: &[u8],
    ) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&table_id.to_le_bytes()[..6]);
        p.extend_from_slice(&0u16.to_le_bytes());
        p.push(db.len() as u8);
        p.extend_from_slice(db.as_bytes());
        p.push(0);
        p.push(table.len() as u8);
        p.extend_from_slice(table.as_bytes());
        p.push(0);
        push_test_lenenc(&mut p, col_types.len() as u64);
        p.extend_from_slice(col_types);
        push_test_lenenc(&mut p, col_meta.len() as u64);
        p.extend_from_slice(col_meta);
        p.extend(std::iter::repeat_n(0u8, col_types.len().div_ceil(8)));

        // SIMPLE_PRIMARY_KEY (type=7): column 0
        p.push(7);
        push_test_lenenc(&mut p, 1);
        p.push(0);

        // COLUMN_NAME (type=4)
        let mut cn = Vec::new();
        for name in col_names {
            push_test_lenenc(&mut cn, name.len() as u64);
            cn.extend_from_slice(name.as_bytes());
        }
        p.push(4);
        push_test_lenenc(&mut p, cn.len() as u64);
        p.extend_from_slice(&cn);

        p.extend_from_slice(opt_extra);
        p
    }

    fn make_verified(ev_type: u8, end_pos: u32, payload: Vec<u8>) -> VerifiedEvent {
        let event_size = (BINLOG_HEADER_LEN + payload.len() + 4) as u32;
        VerifiedEvent {
            start_position: u64::from(end_pos).saturating_sub(u64::from(event_size)),
            header: BinlogHeader {
                timestamp: 1_700_000_000,
                event_type: ev_type,
                server_id: 1,
                event_size,
                log_pos: end_pos,
                flags: 0,
            },
            payload,
        }
    }

    fn make_query_body(db: &str, sql: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&1u32.to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        body.push(db.len() as u8);
        body.extend_from_slice(&0u16.to_le_bytes());
        body.extend_from_slice(&0u16.to_le_bytes());
        body.extend_from_slice(db.as_bytes());
        body.push(0);
        body.extend_from_slice(sql);
        body
    }

    #[test]
    fn h1_enum_set_do_not_consume_character_charset_metadata() {
        // 1a. ENUM-only table uses ENUM_AND_SET_DEFAULT_CHARSET (10) without DEFAULT_CHARSET (2)
        // and succeeds even when parsed for an unsubscribed table in TransactionTracker.
        let mut opt_enum_only = vec![
            1, 1, 0x00, // SIGNEDNESS (1 numeric col: id signed)
            10, 1, 255, // ENUM_AND_SET_DEFAULT_CHARSET: default 255? -> encoded below
        ];
        opt_enum_only.clear();
        opt_enum_only.extend_from_slice(&[1, 1, 0x00]);
        let mut es_cs = Vec::new();
        push_test_lenenc(&mut es_cs, 255);
        opt_enum_only.push(10); // ENUM_AND_SET_DEFAULT_CHARSET
        push_test_lenenc(&mut opt_enum_only, es_cs.len() as u64);
        opt_enum_only.extend_from_slice(&es_cs);

        let tmap_enum_only = build_tme_payload(
            55,
            "other",
            "enum_only",
            &[3, 254], // INT, MYSQL_TYPE_STRING
            &[247, 1], // real=MYSQL_TYPE_ENUM (0xf7), pack_len=1
            &["id", "status"],
            &opt_enum_only,
        );
        let schema_enum = parse_table_map(&tmap_enum_only).unwrap();
        assert_eq!(schema_enum.columns[1].col_type, ColumnType::MYSQL_TYPE_ENUM);
        assert_eq!(schema_enum.columns[1].charset_id, None);

        let sub = Subscription::new([("shop.orders", ColumnSelection::All)]).unwrap();
        let mut tracker = TransactionTracker::new(
            b"uuid-h1".to_vec(),
            "ep-h1".into(),
            sub,
            BatchPolicy::default(),
            "mysql-bin.000001".into(),
        )
        .unwrap();
        tracker
            .push_event(make_verified(
                event_type::QUERY_EVENT,
                100,
                make_query_body("other", b"BEGIN"),
            ))
            .unwrap();
        tracker
            .push_event(make_verified(
                event_type::TABLE_MAP_EVENT,
                200,
                tmap_enum_only,
            ))
            .unwrap();
        let rows_enum = vec![55, 0, 0, 0, 0, 0, 1, 0, 2, 0, 2, 0x03, 0x00, 1, 0, 0, 0, 1];
        tracker
            .push_event(make_verified(
                event_type::WRITE_ROWS_EVENT_V2,
                250,
                rows_enum,
            ))
            .unwrap();
        tracker
            .push_event(make_verified(
                event_type::XID_EVENT,
                290,
                1u64.to_le_bytes().to_vec(),
            ))
            .unwrap();
        tracker.finish_eof().unwrap();
        let cs = tracker.pop_ready().expect("empty-progress tx emitted");
        assert_eq!(cs.transactions.num_rows(), 1);
        assert!(cs.batches.is_empty());

        // 1b. SET + VARCHAR with COLUMN_CHARSET (3) having 1 entry (only for VARCHAR).
        let mut opt_set_varchar = vec![1, 1, 0x00];
        let mut col_cs = Vec::new();
        push_test_lenenc(&mut col_cs, 255);
        opt_set_varchar.push(3); // COLUMN_CHARSET
        push_test_lenenc(&mut opt_set_varchar, col_cs.len() as u64);
        opt_set_varchar.extend_from_slice(&col_cs);
        let tmap_set_varchar = build_tme_payload(
            56,
            "shop",
            "set_v",
            &[3, 254, 15],
            &[248, 1, 32, 0], // SET, VARCHAR(32)
            &["id", "flags", "name"],
            &opt_set_varchar,
        );
        let schema_sv = parse_table_map(&tmap_set_varchar).unwrap();
        assert_eq!(schema_sv.columns[1].col_type, ColumnType::MYSQL_TYPE_SET);
        assert_eq!(schema_sv.columns[1].charset_id, None);
        assert_eq!(schema_sv.columns[2].charset_id, Some(255));

        // 1c. ENUM + BLOB + VARCHAR with DEFAULT_CHARSET(default=255, non_default=[(0, 63)]):
        // character-column index 0 is BLOB (63) and index 1 is VARCHAR (255), NOT ENUM.
        let mut opt_mixed = vec![1, 1, 0x00];
        let mut def_cs = Vec::new();
        push_test_lenenc(&mut def_cs, 255);
        push_test_lenenc(&mut def_cs, 0); // first character column (`b BLOB`)
        push_test_lenenc(&mut def_cs, 63); // binary charset 63
        opt_mixed.push(2); // DEFAULT_CHARSET
        push_test_lenenc(&mut opt_mixed, def_cs.len() as u64);
        opt_mixed.extend_from_slice(&def_cs);

        let tmap_mixed = build_tme_payload(
            57,
            "shop",
            "mixed",
            &[3, 254, 252, 15], // id INT, e ENUM, b BLOB, v VARCHAR
            &[247, 1, 2, 64, 0],
            &["id", "e", "b", "v"],
            &opt_mixed,
        );
        let schema_mixed = parse_table_map(&tmap_mixed).unwrap();
        assert_eq!(
            schema_mixed.columns[1].col_type,
            ColumnType::MYSQL_TYPE_ENUM
        );
        assert_eq!(schema_mixed.columns[1].charset_id, None);
        assert_eq!(
            schema_mixed.columns[2].col_type,
            ColumnType::MYSQL_TYPE_BLOB
        );
        assert_eq!(schema_mixed.columns[2].charset_id, Some(63));
        assert_eq!(schema_mixed.columns[3].charset_id, Some(255));

        let sub_mixed_other = Subscription::new([("shop.orders", ColumnSelection::All)]).unwrap();
        assert!(matches!(
            compile_table_action(&schema_mixed, &sub_mixed_other).unwrap(),
            TableAction::Ignored
        ));
    }

    #[test]
    fn m1_parse_table_map_16000_columns_is_linear_time() {
        const N_COLS: usize = 16_000;
        let mut col_types = Vec::with_capacity(N_COLS);
        let mut col_meta = Vec::with_capacity(N_COLS * 2);
        let mut names = Vec::with_capacity(N_COLS);
        for i in 0..N_COLS {
            names.push(format!("c{i}"));
            match i % 3 {
                0 => {
                    col_types.push(3); // MYSQL_TYPE_LONG (0B meta)
                }
                1 => {
                    col_types.push(15); // MYSQL_TYPE_VARCHAR (2B meta)
                    col_meta.extend_from_slice(&[64, 0]);
                }
                _ => {
                    col_types.push(254); // MYSQL_TYPE_STRING (2B meta)
                    col_meta.extend_from_slice(&[0xfe, 16]);
                }
            }
        }
        let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let num_cnt = N_COLS.div_ceil(3);
        let mut opt_extra = Vec::new();
        opt_extra.push(1); // SIGNEDNESS
        let sbmp_len = num_cnt.div_ceil(8);
        push_test_lenenc(&mut opt_extra, sbmp_len as u64);
        opt_extra.extend(std::iter::repeat_n(0u8, sbmp_len));
        opt_extra.push(2); // DEFAULT_CHARSET
        let mut def_cs = Vec::new();
        push_test_lenenc(&mut def_cs, 255);
        push_test_lenenc(&mut opt_extra, def_cs.len() as u64);
        opt_extra.extend_from_slice(&def_cs);

        let payload = build_tme_payload(
            88, "shop", "wide_16k", &col_types, &col_meta, &name_refs, &opt_extra,
        );
        let t0 = Instant::now();
        let schema = parse_table_map(&payload).unwrap();
        let elapsed = t0.elapsed();
        assert_eq!(schema.columns.len(), N_COLS);
        assert!(
            elapsed < std::time::Duration::from_millis(250),
            "parse_table_map({N_COLS} cols) regressed to {elapsed:?}"
        );
    }

    #[test]
    fn m4_arrow_i32_byte_capacity_guard_prevents_overflow() {
        assert!(check_arrow_i32_byte_capacity(MAX_ARROW_I32_BYTES - 4, 10, 4).is_ok());
        assert!(matches!(
            check_arrow_i32_byte_capacity(MAX_ARROW_I32_BYTES - 3, 10, 4),
            Err(BinarrowError::BatchBudgetExceeded(_))
        ));
        assert!(matches!(
            check_arrow_i32_byte_capacity(0, MAX_ARROW_I32_BYTES + 1, 1),
            Err(BinarrowError::BatchBudgetExceeded(_))
        ));
        assert!(matches!(
            check_arrow_i32_byte_capacity(usize::MAX, 1, 1),
            Err(BinarrowError::BatchBudgetExceeded(_))
        ));
    }
}
