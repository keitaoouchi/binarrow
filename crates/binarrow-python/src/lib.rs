//! PyO3 Python bindings for binarrow.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

use std::collections::BTreeMap;

#[cfg(feature = "bench")]
mod bench;
mod stream;

use arrow_array::{Array, RecordBatch};
use arrow_pyarrow::ToPyArrow;
use binarrow_core::{
    BatchPolicy, BinarrowError, ColumnSelection, CoreChangeSet, CoreDdl, CoreTableBatch,
    Subscription, TransactionTracker, BINLOG_START_POSITION,
};
use binarrow_mysql::BinlogFileReader;
use pyo3::{
    exceptions::PyRuntimeError,
    prelude::*,
    types::{PyBytes, PyDict, PyList, PyTuple},
};

#[pyfunction]
fn _native_version() -> &'static str {
    binarrow_mysql::core_version()
}

pub(crate) fn map_binarrow_err(py: Python<'_>, err: &BinarrowError) -> PyErr {
    let msg = err.to_string();
    let cls_name = match err {
        BinarrowError::SourceError(_) => "SourceError",
        BinarrowError::CheckpointError(_) => "CheckpointError",
        BinarrowError::SchemaMismatch(_) => "SchemaMismatch",
        BinarrowError::UnsupportedEvent(_) => "UnsupportedEvent",
        BinarrowError::InvalidEvent(_) => "InvalidEvent",
        BinarrowError::TransactionTooLarge(_) => "TransactionTooLarge",
        BinarrowError::BatchBudgetExceeded(_) => "BatchBudgetExceeded",
    };

    match py
        .import("binarrow._types")
        .and_then(|m| m.getattr(cls_name))
    {
        Ok(cls) => match cls.call1((msg.clone(),)) {
            Ok(inst) => PyErr::from_value(inst),
            Err(e) => e,
        },
        Err(_) => PyRuntimeError::new_err(msg),
    }
}

pub(crate) fn parse_subscription_dict(tables: &Bound<'_, PyDict>) -> PyResult<Subscription> {
    let mut entries: BTreeMap<String, ColumnSelection> = BTreeMap::new();
    for (k, v) in tables.iter() {
        let key: String = k.extract()?;
        let selection = if v.is_none() {
            ColumnSelection::All
        } else {
            let cols: Vec<String> = v.extract()?;
            ColumnSelection::Projected(cols)
        };
        entries.insert(key, selection);
    }
    Subscription::new(entries).map_err(|e| map_binarrow_err(tables.py(), &e))
}

fn collect_array_data_addrs(data: &arrow_data::ArrayData, out: &mut Vec<usize>) {
    for buf in data.buffers() {
        out.push(buf.as_ptr() as usize);
    }
    for child in data.child_data() {
        collect_array_data_addrs(child, out);
    }
}

fn collect_batch_buffer_addrs(batch: &RecordBatch) -> Vec<Vec<usize>> {
    batch
        .columns()
        .iter()
        .map(|col| {
            let mut addrs = Vec::new();
            collect_array_data_addrs(&col.to_data(), &mut addrs);
            addrs
        })
        .collect()
}

fn core_table_batch_to_py<'py>(
    py: Python<'py>,
    types_mod: &Bound<'py, PyModule>,
    tb: &CoreTableBatch,
) -> PyResult<Bound<'py, PyAny>> {
    let py_rb = tb.data.to_pyarrow(py)?;
    let schema_id = PyBytes::new(py, &tb.schema_id);
    let pk_elems: Vec<Bound<'py, PyAny>> = tb
        .primary_key
        .iter()
        .map(|s| s.as_str().into_pyobject(py).map(Bound::into_any))
        .collect::<Result<_, _>>()?;
    let pk_tuple = PyTuple::new(py, pk_elems)?;
    let cls = types_mod.getattr("TableBatch")?;
    cls.call1((&tb.database, &tb.table, schema_id, pk_tuple, py_rb))
}

fn core_ddl_to_py<'py>(
    py: Python<'py>,
    types_mod: &Bound<'py, PyModule>,
    ddl: &CoreDdl,
) -> PyResult<Bound<'py, PyAny>> {
    let sql_bytes = PyBytes::new(py, &ddl.sql);
    let cls = types_mod.getattr("DDL")?;
    cls.call1((
        ddl.database.as_deref(),
        sql_bytes,
        ddl.charset_id,
        &ddl.filename,
        ddl.end_position,
    ))
}

pub(crate) fn changeset_to_py<'py>(
    py: Python<'py>,
    cs: &CoreChangeSet,
) -> PyResult<Bound<'py, PyAny>> {
    let types_mod = py.import("binarrow._types")?;

    let mut py_batches = Vec::with_capacity(cs.batches.len());
    for tb in &cs.batches {
        py_batches.push(core_table_batch_to_py(py, &types_mod, tb)?);
    }
    let batches_tuple = PyTuple::new(py, py_batches)?;
    let py_tx = cs.transactions.to_pyarrow(py)?;
    let py_spans = cs.spans.to_pyarrow(py)?;
    let py_ddl = match &cs.ddl {
        Some(ddl) => core_ddl_to_py(py, &types_mod, ddl)?,
        None => py.None().into_bound(py),
    };
    let py_cp = PyBytes::new(py, &cs.next_checkpoint);

    let cls = types_mod.getattr("ChangeSet")?;
    cls.call1((batches_tuple, py_tx, py_spans, py_ddl, py_cp))
}

fn read_file_to_changeset(
    path: &str,
    filename: &str,
    start_position: u64,
    source_uuid: &[u8],
    log_epoch: &str,
    subscription: Subscription,
    max_event_bytes: usize,
) -> Result<Option<CoreChangeSet>, BinarrowError> {
    let policy = BatchPolicy {
        target_rows: usize::MAX,
        target_bytes: usize::MAX,
        target_transactions: usize::MAX,
        linger_ms: 0,
        max_event_bytes,
        max_builder_bytes: usize::MAX,
    };
    let mut reader = BinlogFileReader::open(path, start_position, max_event_bytes)?;
    let mut tracker = TransactionTracker::new(
        source_uuid.to_vec(),
        log_epoch.to_owned(),
        subscription,
        policy,
        filename.to_owned(),
    )?;
    while let Some(ev) = reader.next_event()? {
        tracker.push_event(ev)?;
    }
    tracker.finish_eof()?;
    Ok(tracker.pop_ready())
}

struct FileReadParams<'py> {
    path: String,
    filename: String,
    start_position: u64,
    source_uuid: Vec<u8>,
    log_epoch: String,
    tables: &'py Bound<'py, PyDict>,
    max_event_bytes: usize,
}

fn run_test_file_read(
    py: Python<'_>,
    params: FileReadParams<'_>,
) -> PyResult<Option<CoreChangeSet>> {
    let subscription = parse_subscription_dict(params.tables)?;
    let FileReadParams {
        path,
        filename,
        start_position,
        source_uuid,
        log_epoch,
        max_event_bytes,
        ..
    } = params;

    py.detach(move || {
        read_file_to_changeset(
            &path,
            &filename,
            start_position,
            &source_uuid,
            &log_epoch,
            subscription,
            max_event_bytes,
        )
    })
    .map_err(|e| map_binarrow_err(py, &e))
}

#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (path, filename, start_position, source_uuid, log_epoch, tables, max_event_bytes=67_108_864))]
fn _test_read_file<'py>(
    py: Python<'py>,
    path: String,
    filename: String,
    start_position: u64,
    source_uuid: &[u8],
    log_epoch: String,
    tables: &Bound<'py, PyDict>,
    max_event_bytes: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let cs_opt = run_test_file_read(
        py,
        FileReadParams {
            path,
            filename,
            start_position,
            source_uuid: source_uuid.to_vec(),
            log_epoch,
            tables,
            max_event_bytes,
        },
    )?;
    match cs_opt {
        Some(cs) => changeset_to_py(py, &cs),
        None => Ok(py.None().into_bound(py)),
    }
}

#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (path, filename, start_position, source_uuid, log_epoch, tables, max_event_bytes=67_108_864))]
fn _test_read_file_with_addrs<'py>(
    py: Python<'py>,
    path: String,
    filename: String,
    start_position: u64,
    source_uuid: &[u8],
    log_epoch: String,
    tables: &Bound<'py, PyDict>,
    max_event_bytes: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let cs = run_test_file_read(
        py,
        FileReadParams {
            path,
            filename,
            start_position,
            source_uuid: source_uuid.to_vec(),
            log_epoch,
            tables,
            max_event_bytes,
        },
    )?
    .ok_or_else(|| PyRuntimeError::new_err("no ChangeSet emitted from binlog file"))?;

    let addrs_per_batch: Vec<Vec<Vec<usize>>> = cs
        .batches
        .iter()
        .map(|tb| collect_batch_buffer_addrs(&tb.data))
        .collect();

    let py_cs = changeset_to_py(py, &cs)?;
    let py_addrs = PyList::new(
        py,
        addrs_per_batch
            .into_iter()
            .map(|cols| PyList::new(py, cols).map(Bound::into_any))
            .collect::<PyResult<Vec<_>>>()?,
    )?;

    Ok(PyTuple::new(py, [py_cs, py_addrs.into_any()])?.into_any())
}

pub(crate) fn parse_batch_policy(
    py: Python<'_>,
    policy: Option<&Bound<'_, PyAny>>,
) -> PyResult<BatchPolicy> {
    let Some(obj) = policy else {
        return Ok(BatchPolicy::default());
    };
    let parsed = BatchPolicy {
        target_rows: obj.getattr("target_rows")?.extract()?,
        target_bytes: obj.getattr("target_bytes")?.extract()?,
        target_transactions: obj.getattr("target_transactions")?.extract()?,
        linger_ms: obj.getattr("linger_ms")?.extract()?,
        max_event_bytes: obj.getattr("max_event_bytes")?.extract()?,
        max_builder_bytes: obj.getattr("max_builder_bytes")?.extract()?,
    };
    parsed.validate().map_err(|e| map_binarrow_err(py, &e))?;
    Ok(parsed)
}

#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (
    files,
    start_filename,
    start_position,
    source_uuid,
    log_epoch,
    tables,
    policy=None
))]
fn _test_read_files_tracker<'py>(
    py: Python<'py>,
    files: Vec<(String, String)>,
    start_filename: String,
    start_position: u64,
    source_uuid: &[u8],
    log_epoch: String,
    tables: &Bound<'py, PyDict>,
    policy: Option<&Bound<'py, PyAny>>,
) -> PyResult<Vec<Bound<'py, PyAny>>> {
    let subscription = parse_subscription_dict(tables)?;
    let source_uuid = source_uuid.to_vec();
    let policy = parse_batch_policy(py, policy)?;

    let css = py
        .detach(move || -> Result<Vec<CoreChangeSet>, BinarrowError> {
            let start_idx = files
                .iter()
                .position(|(name, _path)| name == &start_filename)
                .ok_or_else(|| {
                    BinarrowError::CheckpointError(format!(
                        "start filename {start_filename} not found in file list"
                    ))
                })?;
            let mut tracker = TransactionTracker::new(
                source_uuid,
                log_epoch,
                subscription,
                policy,
                start_filename,
            )?;
            let mut out = Vec::new();
            for (idx, (name, path)) in files.iter().enumerate().skip(start_idx) {
                if tracker.current_filename() != name {
                    return Err(BinarrowError::CheckpointError(format!(
                        "binlog sequence mismatch: tracker at {:?}, next file is {name:?}",
                        tracker.current_filename()
                    )));
                }
                let pos = if idx == start_idx {
                    start_position
                } else {
                    BINLOG_START_POSITION
                };
                let mut reader = BinlogFileReader::open(path, pos, policy.max_event_bytes)?;
                while let Some(ev) = reader.next_event()? {
                    tracker.push_event(ev)?;
                    while let Some(cs) = tracker.pop_ready() {
                        out.push(cs);
                    }
                }
            }
            tracker.finish_eof()?;
            while let Some(cs) = tracker.pop_ready() {
                out.push(cs);
            }
            Ok(out)
        })
        .map_err(|e| map_binarrow_err(py, &e))?;

    css.iter().map(|cs| changeset_to_py(py, cs)).collect()
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<stream::NativeStream>()?;
    m.add_function(wrap_pyfunction!(_native_version, m)?)?;
    m.add_function(wrap_pyfunction!(_test_read_file, m)?)?;
    m.add_function(wrap_pyfunction!(_test_read_file_with_addrs, m)?)?;
    m.add_function(wrap_pyfunction!(_test_read_files_tracker, m)?)?;
    m.add_function(wrap_pyfunction!(stream::_open_mysql_stream, m)?)?;
    #[cfg(feature = "bench")]
    {
        m.add_class::<bench::BenchPreparedBatches>()?;
        m.add_function(wrap_pyfunction!(bench::_bench_monotonic_ns, m)?)?;
        m.add_function(wrap_pyfunction!(bench::_bench_decode_layer, m)?)?;
        m.add_function(wrap_pyfunction!(bench::_bench_prepare_ffiboundary, m)?)?;
        m.add_function(wrap_pyfunction!(bench::_bench_exec_sql, m)?)?;
        m.add_function(wrap_pyfunction!(bench::_bench_continuous_insert_txs, m)?)?;
        m.add_function(wrap_pyfunction!(bench::_bench_live_row_api_replay, m)?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_version_matches_core() {
        assert_eq!(_native_version(), binarrow_core::CORE_VERSION);
    }
}
