use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    hint::black_box,
    path::PathBuf,
    time::Instant,
};

use binarrow_core::{event_type, BinarrowError, ColumnSelection, FilePosition, Subscription};
use binarrow_mysql::live::{ControlSession, LiveBinlogStream, LiveConfig, LiveStart};
use mysql_common::{
    binlog::{
        consts::BinlogVersion,
        events::{FormatDescriptionEvent, TableMapEvent, WriteRowsEvent},
        value::BinlogValue,
        BinlogCtx,
    },
    io::ParseBuf,
    proto::MyDeserialize,
    value::Value,
};
use pyo3::prelude::*;

use super::{mono_now_ns, row_api::DtoCell};

fn run_tokio<F, T>(fut: F) -> Result<T, BinarrowError>
where
    F: Future<Output = Result<T, BinarrowError>>,
{
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| BinarrowError::SourceError(e.to_string()))?;
    rt.block_on(fut)
}

fn validate_table_ident(table: &str) -> Result<(), BinarrowError> {
    let parts: Vec<&str> = table.split('.').collect();
    if parts.is_empty()
        || parts.len() > 2
        || parts
            .iter()
            .any(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
    {
        return Err(BinarrowError::InvalidEvent(format!(
            "invalid benchmark table identifier {table:?}"
        )));
    }
    Ok(())
}

fn validate_hex(payload_hex: &str) -> Result<(), BinarrowError> {
    if !payload_hex.len().is_multiple_of(2) || !payload_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(BinarrowError::InvalidEvent(
            "payload_hex must have even length and ASCII hex characters".into(),
        ));
    }
    Ok(())
}

#[pyfunction]
pub(crate) fn _bench_exec_sql(
    py: Python<'_>,
    dsn: &str,
    tls_ca: Option<String>,
    sqls: Vec<String>,
) -> PyResult<()> {
    let dsn = dsn.to_owned();
    let tls_ca = tls_ca.map(PathBuf::from);
    py.detach(move || {
        run_tokio(async move {
            let mut sess = ControlSession::connect(&dsn, tls_ca).await?;
            for s in sqls {
                sess.exec(&s).await?;
            }
            Ok(())
        })
    })
    .map_err(|e| crate::map_binarrow_err(py, &e))
}

#[pyfunction]
#[pyo3(signature = (dsn, tls_ca, table, start_id, count, payload_hex))]
pub(crate) fn _bench_continuous_insert_txs(
    py: Python<'_>,
    dsn: &str,
    tls_ca: Option<String>,
    table: &str,
    start_id: u32,
    count: u32,
    payload_hex: &str,
) -> PyResult<Vec<(u32, u64, u64)>> {
    validate_table_ident(table).map_err(|e| crate::map_binarrow_err(py, &e))?;
    validate_hex(payload_hex).map_err(|e| crate::map_binarrow_err(py, &e))?;
    let dsn = dsn.to_owned();
    let tls_ca = tls_ca.map(PathBuf::from);
    let table = table.to_owned();
    let payload_hex = payload_hex.to_owned();
    py.detach(move || {
        run_tokio(async move {
            let mut sess = ControlSession::connect(&dsn, tls_ca).await?;
            let mut out = Vec::with_capacity(count as usize);
            for offset in 0..count {
                let id = start_id + offset;
                let sql = format!(
                    "INSERT INTO {table} (id, tag, data) VALUES ({id}, 'tx-{id}', X'{payload_hex}')"
                );
                let t0 = mono_now_ns();
                sess.exec(&sql).await?;
                let t1 = mono_now_ns();
                out.push((id, t0, t1));
            }
            Ok(out)
        })
    })
    .map_err(|e| crate::map_binarrow_err(py, &e))
}

#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (dsn, tls_ca, table, filename, start_position, target_rows, include_connect=false))]
pub(crate) fn _bench_live_row_api_replay(
    py: Python<'_>,
    dsn: &str,
    tls_ca: Option<String>,
    table: &str,
    filename: &str,
    start_position: u64,
    target_rows: usize,
    include_connect: bool,
) -> PyResult<(u64, usize)> {
    let dsn = dsn.to_owned();
    let tls_ca = tls_ca.map(PathBuf::from);
    let table_key = table.to_owned();
    let filename = filename.to_owned();
    py.detach(move || {
        run_tokio(async move {
            let sub = Subscription::new([(table_key.clone(), ColumnSelection::All)])?;
            let cfg = LiveConfig {
                dsn,
                server_id: 955,
                log_epoch: "bench-live".into(),
                tls_ca,
                max_event_bytes: 64 * 1024 * 1024,
            };
            let start = LiveStart::Initial(FilePosition::new(filename, start_position)?);
            let t_cold = Instant::now();
            let mut live = LiveBinlogStream::connect(&cfg, &sub, &start).await?;
            let fde = FormatDescriptionEvent::new(BinlogVersion::Version4);
            let mut tmes: HashMap<u64, TableMapEvent<'static>> = HashMap::new();
            let mut rows_seen = 0usize;
            let mut dto_sink: BTreeMap<u64, Vec<Vec<DtoCell>>> = BTreeMap::new();
            let mut t_warm: Option<Instant> = None;

            while rows_seen < target_rows {
                let Some(ev) = live.next_event().await? else {
                    break;
                };
                if t_warm.is_none() && ev.header.log_pos != 0 {
                    t_warm = Some(Instant::now());
                }
                match ev.header.event_type {
                    event_type::TABLE_MAP_EVENT => {
                        let ctx =
                            BinlogCtx::new(ev.payload.len(), &fde, event_type::TABLE_MAP_EVENT);
                        let mut pb = ParseBuf(&ev.payload);
                        let tme = TableMapEvent::deserialize(ctx, &mut pb)
                            .map_err(|e| BinarrowError::InvalidEvent(e.to_string()))?
                            .into_owned();
                        tmes.insert(tme.table_id(), tme);
                    }
                    event_type::WRITE_ROWS_EVENT_V2 => {
                        let ctx =
                            BinlogCtx::new(ev.payload.len(), &fde, event_type::WRITE_ROWS_EVENT_V2);
                        let mut pb = ParseBuf(&ev.payload);
                        let re = WriteRowsEvent::deserialize(ctx, &mut pb)
                            .map_err(|e| BinarrowError::InvalidEvent(e.to_string()))?;
                        let tid = re.table_id();
                        let tme = tmes.get(&tid).ok_or_else(|| {
                            BinarrowError::InvalidEvent(format!(
                                "missing TABLE_MAP_EVENT for table_id {tid}"
                            ))
                        })?;
                        let mut batch = Vec::new();
                        for row_res in re.rows(tme) {
                            let (_b, a_opt) =
                                row_res.map_err(|e| BinarrowError::InvalidEvent(e.to_string()))?;
                            let Some(a) = a_opt else {
                                continue;
                            };
                            let cells: Vec<DtoCell> = (0..tme.columns_count() as usize)
                                .map(|ci| match a.as_ref(ci) {
                                    None | Some(BinlogValue::Value(Value::NULL)) => DtoCell::Null,
                                    Some(BinlogValue::Value(Value::UInt(u))) => {
                                        DtoCell::U32(*u as u32)
                                    }
                                    Some(BinlogValue::Value(Value::Int(i))) => {
                                        DtoCell::I32(*i as i32)
                                    }
                                    Some(BinlogValue::Value(Value::Bytes(b))) => {
                                        DtoCell::Bytes(b.clone())
                                    }
                                    _ => DtoCell::Null,
                                })
                                .collect();
                            batch.push(cells);
                        }
                        rows_seen += batch.len();
                        dto_sink.insert(rows_seen as u64, batch);
                    }
                    _ => {}
                }
            }
            black_box(&dto_sink);
            let elapsed = if include_connect {
                t_cold.elapsed().as_nanos() as u64
            } else {
                t_warm.unwrap_or(t_cold).elapsed().as_nanos() as u64
            };
            Ok((elapsed, rows_seen))
        })
    })
    .map_err(|e| crate::map_binarrow_err(py, &e))
}
