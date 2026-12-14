//! Benchmark hooks (`_bench_*`) compiled only when the `bench` Cargo feature is enabled.

mod live;
mod row_api;
mod workloads;

use std::{
    hint::black_box,
    sync::{Arc, OnceLock},
    time::Instant,
};

use arrow_array::{
    cast::AsArray,
    types::{Int32Type, UInt32Type, UInt64Type, UInt8Type},
    Array, RecordBatch, StructArray,
};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, Fields, Schema};
use binarrow_core::{
    BatchPolicy, BinarrowError, ColumnSelection, CoreChangeSet, Subscription, TransactionTracker,
    VerifiedEvent,
};
use pyo3::{
    prelude::*,
    types::{PyDict, PyList},
};
use sha2::{Digest, Sha256};

pub(crate) use self::live::{
    _bench_continuous_insert_txs, _bench_exec_sql, _bench_live_row_api_replay,
};
use self::{
    row_api::run_row_api_decode,
    workloads::{get_or_build_workload, BuiltWorkload},
};

static MONO_EPOCH: OnceLock<Instant> = OnceLock::new();

pub(super) fn mono_now_ns() -> u64 {
    MONO_EPOCH.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

#[pyfunction]
pub(crate) fn _bench_monotonic_ns() -> u64 {
    mono_now_ns()
}

fn array_data_bytes(data: &ArrayData) -> usize {
    let mut total: usize = data.buffers().iter().map(arrow_buffer::Buffer::len).sum();
    for child in data.child_data() {
        total += array_data_bytes(child);
    }
    total
}

fn changeset_output_bytes(css: &[CoreChangeSet]) -> usize {
    let mut total = 0usize;
    for cs in css {
        total += cs.transactions.get_array_memory_size();
        total += cs.spans.get_array_memory_size();
        for tb in &cs.batches {
            for col in tb.data.columns() {
                total += array_data_bytes(&col.to_data());
            }
        }
    }
    total
}

fn hash_struct_row(
    hasher: &mut Sha256,
    st: &StructArray,
    row_idx: usize,
) -> Result<(), BinarrowError> {
    for (ci, field) in st.fields().iter().enumerate() {
        let arr = st.column(ci);
        if arr.is_null(row_idx) {
            hasher.update([0u8]);
            continue;
        }
        hasher.update([1u8]);
        match field.data_type() {
            DataType::Int32 => {
                hasher.update(arr.as_primitive::<Int32Type>().value(row_idx).to_le_bytes());
            }
            DataType::UInt32 => hasher.update(
                arr.as_primitive::<UInt32Type>()
                    .value(row_idx)
                    .to_le_bytes(),
            ),
            DataType::Binary => {
                let b = arr.as_binary::<i32>().value(row_idx);
                hasher.update((b.len() as u64).to_le_bytes());
                hasher.update(b);
            }
            DataType::Utf8 => {
                let s = arr.as_string::<i32>().value(row_idx).as_bytes();
                hasher.update((s.len() as u64).to_le_bytes());
                hasher.update(s);
            }
            other => {
                return Err(BinarrowError::UnsupportedEvent(format!(
                    "unexpected bench arrow type {other:?}"
                )));
            }
        }
    }
    Ok(())
}

fn hash_changesets_logical(css: &[CoreChangeSet]) -> Result<String, BinarrowError> {
    let mut hasher = Sha256::new();
    for cs in css {
        let tx_count = cs.transactions.num_rows();
        let fs = cs.transactions.column(1).as_primitive::<UInt64Type>();
        let sc = cs.transactions.column(2).as_primitive::<UInt64Type>();
        let span_bid = cs.spans.column(1).as_primitive::<UInt32Type>();
        let span_off = cs.spans.column(2).as_primitive::<UInt64Type>();
        let span_len = cs.spans.column(3).as_primitive::<UInt64Type>();
        for tx_i in 0..tx_count {
            let f = fs.value(tx_i) as usize;
            let c = sc.value(tx_i) as usize;
            for sp_i in f..f + c {
                let tb = &cs.batches[span_bid.value(sp_i) as usize];
                let off = span_off.value(sp_i) as usize;
                let len = span_len.value(sp_i) as usize;
                let ops = tb.data.column(0).as_primitive::<UInt8Type>();
                let before_s = tb.data.column(1).as_struct();
                let after_s = tb.data.column(2).as_struct();
                for r in off..off + len {
                    hasher.update(tb.table.as_bytes());
                    hasher.update([ops.value(r)]);
                    if !before_s.is_null(r) {
                        hasher.update([1]);
                        hash_struct_row(&mut hasher, before_s, r)?;
                    } else {
                        hasher.update([0]);
                    }
                    if !after_s.is_null(r) {
                        hasher.update([1]);
                        hash_struct_row(&mut hasher, after_s, r)?;
                    } else {
                        hasher.update([0]);
                    }
                }
            }
            hasher.update(b"TX_END");
        }
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn run_direct_tracker(
    events: &[VerifiedEvent],
    sub: &Subscription,
    policy: BatchPolicy,
) -> Result<Vec<CoreChangeSet>, BinarrowError> {
    let mut tr = TransactionTracker::new(
        b"5ea1f352-f78c-11f1-9303-d26318ae1bcb".to_vec(),
        "bench".into(),
        sub.clone(),
        policy,
        "mysql-bin.000001".into(),
    )?;
    let mut out = Vec::new();
    for ev in events {
        tr.push_event(ev.clone())?;
        while let Some(cs) = tr.pop_ready() {
            out.push(cs);
        }
    }
    tr.finish_eof()?;
    while let Some(cs) = tr.pop_ready() {
        out.push(cs);
    }
    Ok(out)
}

fn project_full_batches_to_first_last(
    css: Vec<CoreChangeSet>,
) -> Result<Vec<CoreChangeSet>, BinarrowError> {
    css.into_iter()
        .map(|mut cs| {
            for tb in &mut cs.batches {
                let batch = &tb.data;
                let before = batch.column(1).as_struct();
                let after = batch.column(2).as_struct();
                let project_struct = |s: &StructArray| -> Result<Arc<StructArray>, BinarrowError> {
                    if s.num_columns() < 2 {
                        return Err(BinarrowError::InvalidEvent(
                            "expected at least 2 struct columns for first/last projection".into(),
                        ));
                    }
                    let last = s.num_columns() - 1;
                    let fields =
                        Fields::from(vec![s.fields()[0].clone(), s.fields()[last].clone()]);
                    let cols = vec![s.column(0).clone(), s.column(last).clone()];
                    Ok(Arc::new(StructArray::new(fields, cols, s.nulls().cloned())))
                };
                let bp = project_struct(before)?;
                let ap = project_struct(after)?;
                let schema = Arc::new(Schema::new(vec![
                    batch.schema().field(0).clone(),
                    Field::new("before", bp.data_type().clone(), true),
                    Field::new("after", ap.data_type().clone(), true),
                ]));
                tb.data = RecordBatch::try_new(schema, vec![batch.column(0).clone(), bp, ap])
                    .map_err(|e| BinarrowError::InvalidEvent(e.to_string()))?;
            }
            Ok(cs)
        })
        .collect()
}

fn prepare_workload_and_policy(
    py: Python<'_>,
    workload: &str,
    projected: bool,
    target_rows: usize,
    target_tx: usize,
) -> PyResult<(Arc<BuiltWorkload>, Subscription, BatchPolicy)> {
    let built = get_or_build_workload(workload).map_err(|e| crate::map_binarrow_err(py, &e))?;
    let sub = if projected {
        let (tbl, cols) = built.projected_cols.clone().ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("workload has no projection target")
        })?;
        Subscription::new([(tbl, ColumnSelection::Projected(cols))])
            .map_err(|e| crate::map_binarrow_err(py, &e))?
    } else {
        built.sub_all.clone()
    };
    let policy = BatchPolicy {
        target_rows,
        target_transactions: target_tx,
        ..BatchPolicy::default()
    };
    Ok((built, sub, policy))
}

#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (workload, mode, projected=false, target_rows=8192, target_tx=1024, verify=true))]
pub(crate) fn _bench_decode_layer<'py>(
    py: Python<'py>,
    workload: &str,
    mode: &str,
    projected: bool,
    target_rows: usize,
    target_tx: usize,
    verify: bool,
) -> PyResult<Bound<'py, PyDict>> {
    let (built, sub, policy) =
        prepare_workload_and_policy(py, workload, projected, target_rows, target_tx)?;

    let (elapsed_ns, css) = py
        .detach(|| -> Result<(u64, Vec<CoreChangeSet>), BinarrowError> {
            let t0 = Instant::now();
            let result = match mode {
                "direct" => run_direct_tracker(&built.events, &sub, policy)?,
                "direct_full_then_select" => {
                    let full = run_direct_tracker(&built.events, &built.sub_all, policy)?;
                    project_full_batches_to_first_last(full)?
                }
                "row_api" => run_row_api_decode(&built.events, &sub)?,
                other => {
                    return Err(BinarrowError::SourceError(format!(
                        "unknown bench decode mode {other:?}"
                    )));
                }
            };
            black_box(&result);
            let elapsed_ns = t0.elapsed().as_nanos() as u64;
            Ok((elapsed_ns, result))
        })
        .map_err(|e| crate::map_binarrow_err(py, &e))?;

    let (output_bytes, logical_sha256) = if verify {
        let ob = changeset_output_bytes(&css);
        let sha = hash_changesets_logical(&css).map_err(|e| crate::map_binarrow_err(py, &e))?;
        (ob, sha)
    } else {
        (0usize, String::new())
    };
    let tx_count: usize = css.iter().map(|c| c.transactions.num_rows()).sum();
    let span_count: usize = css.iter().map(|c| c.spans.num_rows()).sum();
    let batch_count: usize = css.iter().map(|c| c.batches.len()).sum();
    let cs_count = css.len();

    let dict = PyDict::new(py);
    dict.set_item("elapsed_ns", elapsed_ns)?;
    dict.set_item("input_bytes", built.input_bytes)?;
    dict.set_item("input_sha256", &built.input_sha256)?;
    dict.set_item("output_bytes", output_bytes)?;
    dict.set_item("logical_sha256", logical_sha256)?;
    dict.set_item("row_count", built.row_count)?;
    dict.set_item("tx_count", tx_count)?;
    dict.set_item("span_count", span_count)?;
    dict.set_item("batch_count", batch_count)?;
    dict.set_item("changeset_count", cs_count)?;
    Ok(dict)
}

/// Prepared Rust `CoreChangeSet` holder for isolating Layer 2 Python C Data Interface FFI cost.
#[pyclass(name = "_BenchPreparedBatches")]
pub struct BenchPreparedBatches {
    css: Vec<CoreChangeSet>,
}

#[pymethods]
impl BenchPreparedBatches {
    fn export_all<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let out = PyList::empty(py);
        for cs in &self.css {
            out.append(crate::changeset_to_py(py, cs)?)?;
        }
        Ok(out)
    }

    fn changeset_count(&self) -> usize {
        self.css.len()
    }
}

#[pyfunction]
#[pyo3(signature = (workload, projected=false, target_rows=8192, target_tx=1024))]
pub(crate) fn _bench_prepare_ffiboundary(
    py: Python<'_>,
    workload: &str,
    projected: bool,
    target_rows: usize,
    target_tx: usize,
) -> PyResult<BenchPreparedBatches> {
    let (built, sub, policy) =
        prepare_workload_and_policy(py, workload, projected, target_rows, target_tx)?;
    let css = run_direct_tracker(&built.events, &sub, policy)
        .map_err(|e| crate::map_binarrow_err(py, &e))?;
    Ok(BenchPreparedBatches { css })
}
