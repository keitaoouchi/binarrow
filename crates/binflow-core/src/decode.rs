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
    error::BinflowError,
    event::event_type,
    position::{ColumnSelection, Subscription},
};

/// Row operation codes stored in `TableBatch.data` column `op: uint8`.
pub const OP_INSERT: u8 = 1;
pub const OP_UPDATE: u8 = 2;
pub const OP_DELETE: u8 = 3;

const SCHEMA_ID_DOMAIN: &[u8] = b"binflow:schema:v1\0";
const CHARSET_BINARY: u16 = CollationId::BINARY as u16;

/// Supported column types in binflow v0.1 direct Arrow decoding.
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
pub fn parse_table_map(payload: &[u8]) -> Result<TableSchema, BinflowError> {
    let fde = default_v4_fde();
    let ctx = BinlogCtx::new(payload.len(), &fde, event_type::TABLE_MAP_EVENT);
    let mut pb = ParseBuf(payload);
    let tme = TableMapEvent::deserialize(ctx, &mut pb).map_err(|err| {
        BinflowError::InvalidEvent(format!("failed to parse TABLE_MAP_EVENT: {err}"))
    })?;

    let table_id = tme.table_id();
    let database = std::str::from_utf8(tme.database_name_raw())
        .map_err(|err| BinflowError::InvalidEvent(format!("invalid database name UTF-8: {err}")))?
        .to_owned();
    let table = std::str::from_utf8(tme.table_name_raw())
        .map_err(|err| BinflowError::InvalidEvent(format!("invalid table name UTF-8: {err}")))?
        .to_owned();

    let col_count = usize::try_from(tme.columns_count()).map_err(|_| {
        BinflowError::InvalidEvent("TABLE_MAP_EVENT column count exceeds usize".into())
    })?;
    if col_count == 0 {
        return Err(BinflowError::InvalidEvent(format!(
            "TABLE_MAP_EVENT for {database}.{table} has 0 columns"
        )));
    }
    let opt_meta = OptionalMetaExtractor::new(tme.iter_optional_meta()).map_err(|err| {
        BinflowError::InvalidEvent(format!("invalid TABLE_MAP_EVENT optional metadata: {err}"))
    })?;

    let names: Vec<String> = opt_meta
        .iter_column_name()
        .map(|res| {
            res.map_err(|err| {
                BinflowError::InvalidEvent(format!("invalid column name metadata: {err}"))
            })
            .and_then(|cn| {
                std::str::from_utf8(cn.name_raw())
                    .map(str::to_owned)
                    .map_err(|err| {
                        BinflowError::InvalidEvent(format!("invalid column name UTF-8: {err}"))
                    })
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    if names.len() != col_count {
        return Err(BinflowError::UnsupportedEvent(format!(
            "TABLE_MAP_EVENT for {database}.{table} lacks FULL column_name metadata (got {} of {col_count}; binlog_row_metadata=FULL is required)",
            names.len()
        )));
    }

    let mut signedness_iter = opt_meta.iter_signedness();
    let mut charset_iter = opt_meta.iter_charset();
    let null_bitmask = tme.null_bitmask();

    // Parse per-column metadata in a single O(N) pass rather than TableMapEvent::get_column_metadata.
    let mut meta_cursor = collect_column_metadata_bytes(&tme, col_count)?;
    let mut columns = Vec::with_capacity(col_count);

    for (idx, col_name) in names.into_iter().enumerate() {
        let raw_type_opt = tme.get_raw_column_type(idx).map_err(|err| {
            BinflowError::UnsupportedEvent(format!(
                "unknown column type in {database}.{table} column {col_name}: {err}"
            ))
        })?;
        let raw_col_type = raw_type_opt.ok_or_else(|| {
            BinflowError::InvalidEvent(format!(
                "missing column type at index {idx} in {database}.{table}"
            ))
        })?;
        let real_col_type = tme
            .get_column_type(idx)
            .map_err(|err| {
                BinflowError::UnsupportedEvent(format!(
                    "unsupported column type in {database}.{table} column {col_name}: {err}"
                ))
            })?
            .ok_or_else(|| {
                BinflowError::InvalidEvent(format!(
                    "missing resolved column type at index {idx} in {database}.{table}"
                ))
            })?;

        let (meta_bytes, meta_len) = meta_cursor.next().unwrap_or((&[][..], 0));
        let mut meta = [0u8; 2];
        if !meta_bytes.is_empty() {
            meta[0] = meta_bytes[0];
        }
        if meta_bytes.len() >= 2 {
            meta[1] = meta_bytes[1];
        }

        let is_unsigned = if raw_col_type.is_numeric_type() {
            signedness_iter.next().ok_or_else(|| {
                BinflowError::UnsupportedEvent(format!(
                    "TABLE_MAP_EVENT for {database}.{table} lacks SIGNEDNESS metadata (binlog_row_metadata=FULL required)"
                ))
            })?
        } else {
            false
        };

        let charset_id = if raw_col_type.is_character_type() {
            let cs = charset_iter
                .next()
                .ok_or_else(|| {
                    BinflowError::UnsupportedEvent(format!(
                        "TABLE_MAP_EVENT for {database}.{table} lacks CHARSET metadata (binlog_row_metadata=FULL required)"
                    ))
                })?
                .map_err(|err| {
                    BinflowError::InvalidEvent(format!(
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
            BinflowError::InvalidEvent(format!("invalid primary key metadata: {err}"))
        })?;
        let pk_idx_usize = usize::try_from(pk_idx)
            .map_err(|_| BinflowError::InvalidEvent("primary key column index overflow".into()))?;
        let col = columns.get(pk_idx_usize).ok_or_else(|| {
            BinflowError::InvalidEvent(format!(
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

fn collect_column_metadata_bytes<'a>(
    tme: &'a TableMapEvent<'a>,
    col_count: usize,
) -> Result<std::vec::IntoIter<(&'a [u8], u8)>, BinflowError> {
    let mut out = Vec::with_capacity(col_count);
    for i in 0..col_count {
        let slice = tme.get_column_metadata(i).ok_or_else(|| {
            BinflowError::UnsupportedEvent(format!(
                "unable to parse column metadata at column index {i}"
            ))
        })?;
        let len = u8::try_from(slice.len()).unwrap_or(u8::MAX);
        out.push((slice, len));
    }
    Ok(out.into_iter())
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
) -> Result<TableAction, BinflowError> {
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
                    return Err(BinflowError::SchemaMismatch(format!(
                        "projected column {req:?} does not exist in {}.{}",
                        schema.database, schema.table
                    )));
                };
                chosen.insert(req.as_str());
                indices.push(idx);
            }
            for pk_col in &schema.primary_key {
                if !chosen.contains(pk_col.as_str()) {
                    return Err(BinflowError::SchemaMismatch(format!(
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
    let mut cached_projected: Vec<Option<(SupportedColType, WireLayout)>> =
        vec![None; schema.columns.len()];

    for (target_idx, &wire_idx) in selected_indices.iter().enumerate() {
        wire_to_target[wire_idx] = Some(target_idx);
        let col = &schema.columns[wire_idx];
        let (arrow_col, wire) = resolve_supported_column(schema, col)?;
        cached_projected[wire_idx] = Some((arrow_col, wire));
        target_types.push(arrow_col);
        target_nullables.push(col.nullable);
        fields.push(Field::new(&col.name, arrow_col.arrow_type(), col.nullable));
    }

    let mut wire_ops = Vec::with_capacity(schema.columns.len());
    for (wire_idx, col) in schema.columns.iter().enumerate() {
        if let Some(target_idx) = wire_to_target[wire_idx] {
            let (arrow_col, wire) = cached_projected[wire_idx].expect("projected column resolved");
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
) -> Result<u8, BinflowError> {
    if !(1..=4).contains(&len_bytes) {
        return Err(BinflowError::InvalidEvent(format!(
            "invalid variable length metadata {} on {}.{}.{}",
            len_bytes, schema.database, schema.table, col.name
        )));
    }
    Ok(len_bytes)
}

fn resolve_supported_column(
    schema: &TableSchema,
    col: &ColumnSchema,
) -> Result<(SupportedColType, WireLayout), BinflowError> {
    let (wire, supported_opt) = resolve_wire_layout(schema, col)?;
    match supported_opt {
        Some(arrow_col) => Ok((arrow_col, wire)),
        None => Err(BinflowError::UnsupportedEvent(format!(
            "unsupported column type {:?} (charset {:?}) on {}.{}.{}",
            col.col_type, col.charset_id, schema.database, schema.table, col.name
        ))),
    }
}

fn resolve_wire_layout(
    schema: &TableSchema,
    col: &ColumnSchema,
) -> Result<(WireLayout, Option<SupportedColType>), BinflowError> {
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
        other => Err(BinflowError::UnsupportedEvent(format!(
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

    pub fn finish(&mut self) -> Result<StructArray, BinflowError> {
        let arrays: Vec<ArrayRef> = self
            .cols
            .iter_mut()
            .map(TypedColumnBuilder::finish)
            .collect();
        let nulls = self.nulls.finish();
        if arrays.is_empty() {
            Ok(StructArray::new_empty_fields(
                nulls.as_ref().map_or(0, |n| n.len()),
                nulls,
            ))
        } else {
            StructArray::try_new(self.fields.clone(), arrays, nulls).map_err(|err| {
                BinflowError::InvalidEvent(format!("failed to build RowImage StructArray: {err}"))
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
    pub fn finish(mut self) -> Result<RecordBatch, BinflowError> {
        let op_arr: ArrayRef = Arc::new(self.op.finish());
        let before_arr: ArrayRef = Arc::new(self.before.finish()?);
        let after_arr: ArrayRef = Arc::new(self.after.finish()?);
        RecordBatch::try_new(
            self.plan.batch_schema.clone(),
            vec![op_arr, before_arr, after_arr],
        )
        .map_err(|err| {
            BinflowError::InvalidEvent(format!("failed to build TableBatch RecordBatch: {err}"))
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
pub fn decode_lenenc_u64(input: &[u8]) -> Result<(u64, &[u8]), BinflowError> {
    let Some((&first, rest)) = input.split_first() else {
        return Err(BinflowError::InvalidEvent(
            "unexpected EOF decoding length-encoded integer".into(),
        ));
    };
    let take_arr = |n: usize, name: &str| -> Result<(&[u8], &[u8]), BinflowError> {
        rest.split_at_checked(n).ok_or_else(|| {
            BinflowError::InvalidEvent(format!(
                "truncated {name} length-encoded integer: need {n} bytes, remaining {}",
                rest.len()
            ))
        })
    };
    match first {
        0..=0xfa => Ok((u64::from(first), rest)),
        0xfc => {
            let (b, tail) = take_arr(2, "u16")?;
            Ok((u64::from(u16::from_le_bytes([b[0], b[1]])), tail))
        }
        0xfd => {
            let (b, tail) = take_arr(3, "u24")?;
            Ok((u64::from(u32::from_le_bytes([b[0], b[1], b[2], 0])), tail))
        }
        0xfe => {
            let (b, tail) = take_arr(8, "u64")?;
            let arr: [u8; 8] = b.try_into().expect("8-byte slice");
            Ok((u64::from_le_bytes(arr), tail))
        }
        other => Err(BinflowError::InvalidEvent(format!(
            "invalid length-encoded integer prefix 0x{other:02x}"
        ))),
    }
}

fn read_lenenc_u64(cursor: &mut RowCursor<'_>) -> Result<u64, BinflowError> {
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
) -> Result<ParsedRowsEvent<'a>, BinflowError> {
    let op = match raw_event_type {
        event_type::WRITE_ROWS_EVENT_V2 => RowsOp::Insert,
        event_type::UPDATE_ROWS_EVENT_V2 => RowsOp::Update,
        event_type::DELETE_ROWS_EVENT_V2 => RowsOp::Delete,
        event_type::PARTIAL_UPDATE_ROWS_EVENT => {
            return Err(BinflowError::UnsupportedEvent(
                "PARTIAL_UPDATE_ROWS_EVENT (type 39) is unsupported in v0.1".into(),
            ));
        }
        other => {
            return Err(BinflowError::UnsupportedEvent(format!(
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
        return Err(BinflowError::InvalidEvent(format!(
            "invalid RowsEvent extra_data_len {extra_len} (< 2)"
        )));
    }
    let _extra = cursor.take(extra_len - 2, "RowsEvent extra_data")?;
    let num_cols_u64 = read_lenenc_u64(&mut cursor)?;
    let num_columns = usize::try_from(num_cols_u64)
        .map_err(|_| BinflowError::InvalidEvent("RowsEvent column count overflow".into()))?;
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
pub fn verify_full_row_images(rows_event: &ParsedRowsEvent<'_>) -> Result<(), BinflowError> {
    if let Some(before_bm) = rows_event.before_bitmap {
        if !bitmap_all_set(before_bm, rows_event.num_columns) {
            return Err(BinflowError::UnsupportedEvent(
                "binlog_row_image is not FULL (missing columns in before-image bitmap)".into(),
            ));
        }
    }
    if let Some(after_bm) = rows_event.after_bitmap {
        if !bitmap_all_set(after_bm, rows_event.num_columns) {
            return Err(BinflowError::UnsupportedEvent(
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
) -> Result<(usize, usize), BinflowError> {
    let col_count = plan.wire_ops.len();
    if rows_event.num_columns != col_count {
        return Err(BinflowError::SchemaMismatch(format!(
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
                                return Err(BinflowError::InvalidEvent(format!(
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
) -> Result<usize, BinflowError> {
    let col_count = plan.wire_ops.len();
    if rows_event.num_columns != col_count {
        return Err(BinflowError::SchemaMismatch(format!(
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
) -> Result<(), BinflowError> {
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
                        return Err(BinflowError::InvalidEvent(format!(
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
) -> Result<(), BinflowError> {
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
            b.append_value(slice);
        }
        (WireLayout::Blob { len_bytes }, TypedColumnBuilder::Utf8(b)) => {
            let slice = take_blob_slice(cursor, len_bytes)?;
            let s = std::str::from_utf8(slice).map_err(|err| {
                BinflowError::InvalidEvent(format!("invalid UTF-8 in text column: {err}"))
            })?;
            b.append_value(s);
        }
        (WireLayout::VarBytes { len_is_two_bytes }, TypedColumnBuilder::Binary(b)) => {
            let slice = take_var_slice(cursor, len_is_two_bytes)?;
            b.append_value(slice);
        }
        (WireLayout::VarBytes { len_is_two_bytes }, TypedColumnBuilder::Utf8(b)) => {
            let slice = take_var_slice(cursor, len_is_two_bytes)?;
            let s = std::str::from_utf8(slice).map_err(|err| {
                BinflowError::InvalidEvent(format!("invalid UTF-8 in utf8mb4 column: {err}"))
            })?;
            b.append_value(s);
        }
        _ => {
            return Err(BinflowError::InvalidEvent(
                "internal decode plan builder/wire mismatch".into(),
            ));
        }
    }
    Ok(())
}

fn skip_cell(cursor: &mut RowCursor<'_>, wire: WireLayout) -> Result<(), BinflowError> {
    advance_cell(cursor, wire).map(|_| ())
}

fn advance_cell(cursor: &mut RowCursor<'_>, wire: WireLayout) -> Result<usize, BinflowError> {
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
) -> Result<&'a [u8], BinflowError> {
    let n = match len_bytes {
        1 => usize::from(cursor.take_u8()?),
        2 => usize::from(u16::from_le_bytes(cursor.take_arr::<2>()?)),
        3 => {
            let b = cursor.take_arr::<3>()?;
            u32::from_le_bytes([b[0], b[1], b[2], 0]) as usize
        }
        4 => u32::from_le_bytes(cursor.take_arr::<4>()?) as usize,
        _ => {
            return Err(BinflowError::InvalidEvent(format!(
                "invalid BLOB length prefix width {len_bytes}"
            )));
        }
    };
    cursor.take(n, "BLOB payload")
}

fn take_var_slice<'a>(
    cursor: &mut RowCursor<'a>,
    len_is_two_bytes: bool,
) -> Result<&'a [u8], BinflowError> {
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

    fn take(&mut self, len: usize, what: &str) -> Result<&'a [u8], BinflowError> {
        let Some((head, tail)) = self.rest.split_at_checked(len) else {
            return Err(BinflowError::InvalidEvent(format!(
                "truncated RowsEvent reading {what}: need {len} bytes, remaining {}",
                self.rest.len()
            )));
        };
        self.rest = tail;
        Ok(head)
    }

    fn take_u8(&mut self) -> Result<u8, BinflowError> {
        Ok(self.take(1, "u8")?[0])
    }

    fn take_arr<const N: usize>(&mut self) -> Result<[u8; N], BinflowError> {
        let slice = self.take(N, "fixed integer")?;
        slice
            .try_into()
            .map_err(|_| BinflowError::InvalidEvent("fixed array length mismatch".into()))
    }
}
