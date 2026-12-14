use std::{collections::HashMap, sync::Arc};

use arrow_array::{
    builder::{
        BinaryBuilder, Int32Builder, StringBuilder, UInt32Builder, UInt64Builder, UInt8Builder,
    },
    ArrayRef, RecordBatch, StructArray,
};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::DataType;
use binarrow_core::{
    compile_table_action, event_type, parse_query_event, parse_table_map, BinarrowError,
    CoreChangeSet, CoreTableBatch, DecodePlan, Subscription, TableAction, TableSchema,
    VerifiedEvent, OP_INSERT,
};
use mysql_common::{
    binlog::{
        consts::BinlogVersion,
        events::{FormatDescriptionEvent, TableMapEvent, WriteRowsEvent},
        value::BinlogValue,
        BinlogCtx,
    },
    constants::ColumnType,
    io::ParseBuf,
    proto::MyDeserialize,
    value::Value,
};

#[derive(Clone)]
pub(super) enum DtoCell {
    Null,
    U32(u32),
    I32(i32),
    Bytes(Vec<u8>),
    Str(String),
}

/// Baseline reference using `mysql_common`'s Row API to materialize per-row `Vec<DtoCell>` DTOs
/// before building equivalent Arrow `RecordBatch`es for comparison with direct decode.
pub(super) fn run_row_api_decode(
    events: &[VerifiedEvent],
    sub: &Subscription,
) -> Result<Vec<CoreChangeSet>, BinarrowError> {
    let fde = FormatDescriptionEvent::new(BinlogVersion::Version4);
    let mut tmes: HashMap<u64, TableMapEvent<'static>> = HashMap::new();
    let mut schemas: HashMap<u64, TableSchema> = HashMap::new();

    let mut staged_dtos: Vec<(u64, Vec<Vec<DtoCell>>)> = Vec::new();
    let mut tx_batches: Vec<Vec<(String, RecordBatch)>> = Vec::new();

    for ev in events {
        match ev.header.event_type {
            event_type::QUERY_EVENT => {
                let q = parse_query_event(&ev.payload)?;
                if q.sql.eq_ignore_ascii_case(b"BEGIN") {
                    staged_dtos.clear();
                } else {
                    return Err(BinarrowError::UnsupportedEvent(
                        "unexpected non-BEGIN QUERY_EVENT in row_api bench".into(),
                    ));
                }
            }
            event_type::TABLE_MAP_EVENT => {
                let ctx = BinlogCtx::new(ev.payload.len(), &fde, event_type::TABLE_MAP_EVENT);
                let mut pb = ParseBuf(&ev.payload);
                let tme = TableMapEvent::deserialize(ctx, &mut pb)
                    .map_err(|e| BinarrowError::InvalidEvent(e.to_string()))?
                    .into_owned();
                let ts = parse_table_map(&ev.payload)?;
                tmes.insert(ts.table_id, tme);
                schemas.insert(ts.table_id, ts);
            }
            event_type::WRITE_ROWS_EVENT_V2 => {
                let ctx = BinlogCtx::new(ev.payload.len(), &fde, event_type::WRITE_ROWS_EVENT_V2);
                let mut pb = ParseBuf(&ev.payload);
                let re = WriteRowsEvent::deserialize(ctx, &mut pb)
                    .map_err(|e| BinarrowError::InvalidEvent(e.to_string()))?;
                let tid = re.table_id();
                let tme = tmes.get(&tid).ok_or_else(|| {
                    BinarrowError::InvalidEvent(format!(
                        "missing TABLE_MAP_EVENT for table_id {tid}"
                    ))
                })?;
                let ts = schemas.get(&tid).ok_or_else(|| {
                    BinarrowError::InvalidEvent(format!("missing TableSchema for table_id {tid}"))
                })?;
                let TableAction::Decode(plan) = compile_table_action(ts, sub)? else {
                    continue;
                };
                let mut dto_rows = Vec::new();
                for row_res in re.rows(tme) {
                    let (_b, a_opt) =
                        row_res.map_err(|e| BinarrowError::InvalidEvent(e.to_string()))?;
                    let a = a_opt
                        .ok_or_else(|| BinarrowError::InvalidEvent("missing after image".into()))?;
                    let mut cells = Vec::with_capacity(plan.row_fields.len());
                    for (ci, col) in ts.columns.iter().enumerate() {
                        if !plan.row_fields.iter().any(|f| f.name() == &col.name) {
                            continue;
                        }
                        let val =
                            match a.as_ref(ci) {
                                None | Some(BinlogValue::Value(Value::NULL)) => DtoCell::Null,
                                Some(BinlogValue::Value(Value::Int(i))) => {
                                    if col.is_unsigned {
                                        DtoCell::U32(*i as u32)
                                    } else {
                                        DtoCell::I32(*i as i32)
                                    }
                                }
                                Some(BinlogValue::Value(Value::UInt(u))) => DtoCell::U32(*u as u32),
                                Some(BinlogValue::Value(Value::Bytes(b))) => {
                                    if col.charset_id == Some(63)
                                        || (col.col_type == ColumnType::MYSQL_TYPE_BLOB
                                            && col.charset_id != Some(255))
                                    {
                                        DtoCell::Bytes(b.clone())
                                    } else {
                                        DtoCell::Str(String::from_utf8(b.clone()).map_err(|e| {
                                            BinarrowError::InvalidEvent(e.to_string())
                                        })?)
                                    }
                                }
                                other => {
                                    return Err(BinarrowError::UnsupportedEvent(format!(
                                        "row_api dto {other:?}"
                                    )));
                                }
                            };
                        cells.push(val);
                    }
                    dto_rows.push(cells);
                }
                staged_dtos.push((tid, dto_rows));
            }
            event_type::XID_EVENT => {
                let mut per_tx = Vec::with_capacity(staged_dtos.len());
                for (tid, dto_rows) in staged_dtos.drain(..) {
                    let ts = schemas.get(&tid).ok_or_else(|| {
                        BinarrowError::InvalidEvent(format!(
                            "missing TableSchema on commit for table_id {tid}"
                        ))
                    })?;
                    let TableAction::Decode(plan) = compile_table_action(ts, sub)? else {
                        continue;
                    };
                    let batch = build_arrow_batch_from_dtos(&plan, &dto_rows)?;
                    per_tx.push((ts.table.clone(), batch));
                }
                tx_batches.push(per_tx);
            }
            _ => {}
        }
    }

    let mut tx_key_b = BinaryBuilder::new();
    let mut tx_fs_b = UInt64Builder::new();
    let mut tx_sc_b = UInt64Builder::new();
    let mut sp_tx_b = UInt64Builder::new();
    let mut sp_bid_b = UInt32Builder::new();
    let mut sp_off_b = UInt64Builder::new();
    let mut sp_len_b = UInt64Builder::new();

    let mut table_batches = Vec::new();
    let mut next_span = 0u64;
    for (tx_i, per_tx) in tx_batches.into_iter().enumerate() {
        tx_key_b.append_value(format!("row-api-{tx_i}").as_bytes());
        tx_fs_b.append_value(next_span);
        tx_sc_b.append_value(per_tx.len() as u64);
        for (tbl, rb) in per_tx {
            let bid = table_batches.len() as u32;
            sp_tx_b.append_value(tx_i as u64);
            sp_bid_b.append_value(bid);
            sp_off_b.append_value(0);
            sp_len_b.append_value(rb.num_rows() as u64);
            table_batches.push(CoreTableBatch {
                database: "shop".into(),
                table: tbl,
                schema_id: vec![0; 32],
                primary_key: vec!["id".into()],
                data: rb,
            });
            next_span += 1;
        }
    }
    let tx_rb = RecordBatch::try_new(
        binarrow_core::transactions_schema(),
        vec![
            Arc::new(tx_key_b.finish()),
            Arc::new(tx_fs_b.finish()),
            Arc::new(tx_sc_b.finish()),
        ],
    )
    .map_err(|e| BinarrowError::InvalidEvent(e.to_string()))?;
    let sp_rb = RecordBatch::try_new(
        binarrow_core::spans_schema(),
        vec![
            Arc::new(sp_tx_b.finish()),
            Arc::new(sp_bid_b.finish()),
            Arc::new(sp_off_b.finish()),
            Arc::new(sp_len_b.finish()),
        ],
    )
    .map_err(|e| BinarrowError::InvalidEvent(e.to_string()))?;
    Ok(vec![CoreChangeSet {
        batches: table_batches,
        transactions: tx_rb,
        spans: sp_rb,
        ddl: None,
        next_checkpoint: b"bench-cp".to_vec(),
    }])
}

fn build_struct_from_dto_cols(
    plan: &DecodePlan,
    n: usize,
    cols: &[Vec<DtoCell>],
    mut nb: NullBufferBuilder,
) -> Result<StructArray, BinarrowError> {
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(plan.row_fields.len());
    for (fi, field) in plan.row_fields.iter().enumerate() {
        let col = &cols[fi];
        let nullable = field.is_nullable();
        match field.data_type() {
            DataType::UInt32 => {
                let mut b = UInt32Builder::with_capacity(n);
                for v in col {
                    match v {
                        DtoCell::U32(x) => b.append_value(*x),
                        _ if !nullable => b.append_value(0),
                        _ => b.append_null(),
                    }
                }
                arrays.push(Arc::new(b.finish()));
            }
            DataType::Int32 => {
                let mut b = Int32Builder::with_capacity(n);
                for v in col {
                    match v {
                        DtoCell::I32(x) => b.append_value(*x),
                        _ if !nullable => b.append_value(0),
                        _ => b.append_null(),
                    }
                }
                arrays.push(Arc::new(b.finish()));
            }
            DataType::Binary => {
                let mut b = BinaryBuilder::new();
                for v in col {
                    match v {
                        DtoCell::Bytes(bytes) => b.append_value(bytes),
                        _ if !nullable => b.append_value(b""),
                        _ => b.append_null(),
                    }
                }
                arrays.push(Arc::new(b.finish()));
            }
            DataType::Utf8 => {
                let mut b = StringBuilder::new();
                for v in col {
                    match v {
                        DtoCell::Str(s) => b.append_value(s),
                        _ if !nullable => b.append_value(""),
                        _ => b.append_null(),
                    }
                }
                arrays.push(Arc::new(b.finish()));
            }
            other => {
                return Err(BinarrowError::UnsupportedEvent(format!(
                    "unexpected bench dto dtype {other:?}"
                )));
            }
        }
    }
    Ok(StructArray::new(
        plan.row_fields.clone(),
        arrays,
        nb.finish(),
    ))
}

fn build_arrow_batch_from_dtos(
    plan: &DecodePlan,
    rows: &[Vec<DtoCell>],
) -> Result<RecordBatch, BinarrowError> {
    let n = rows.len();
    let mut op_b = UInt8Builder::with_capacity(n);
    let mut before_nulls = NullBufferBuilder::new(n);
    let mut after_nulls = NullBufferBuilder::new(n);

    let mut before_cols: Vec<Vec<DtoCell>> = vec![Vec::with_capacity(n); plan.row_fields.len()];
    let mut after_cols: Vec<Vec<DtoCell>> = vec![Vec::with_capacity(n); plan.row_fields.len()];

    for row in rows {
        op_b.append_value(OP_INSERT);
        before_nulls.append_null();
        after_nulls.append_non_null();
        for (ci, cell) in row.iter().enumerate() {
            before_cols[ci].push(DtoCell::Null);
            after_cols[ci].push(cell.clone());
        }
    }

    let before_arr: ArrayRef = Arc::new(build_struct_from_dto_cols(
        plan,
        n,
        &before_cols,
        before_nulls,
    )?);
    let after_arr: ArrayRef = Arc::new(build_struct_from_dto_cols(
        plan,
        n,
        &after_cols,
        after_nulls,
    )?);
    RecordBatch::try_new(
        plan.batch_schema.clone(),
        vec![Arc::new(op_b.finish()), before_arr, after_arr],
    )
    .map_err(|e| BinarrowError::InvalidEvent(e.to_string()))
}
