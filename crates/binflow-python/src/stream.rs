//! Background Tokio replication pull worker and capacity-1 GIL-free Python Stream bridge.

use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Condvar, Mutex,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use binflow_core::{
    BatchPolicy, BinflowError, CoreChangeSet, FilePosition, Subscription, TransactionTracker,
};
use binflow_mysql::{LiveBinlogStream, LiveConfig, LiveStart};
use pyo3::{exceptions::PyRuntimeError, prelude::*, types::PyDict};
use tokio::sync::{watch, Notify};

use crate::{changeset_to_py, map_binflow_err, parse_batch_policy, parse_subscription_dict};

struct SharedState {
    mu: Mutex<SlotState>,
    py_cv: Condvar,
    demand_notify: Notify,
}

struct SlotState {
    demand: bool,
    closed: bool,
    delivery: Option<Result<Option<CoreChangeSet>, BinflowError>>,
}

struct InNextGuard<'a>(&'a AtomicBool);

impl Drop for InNextGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Native handle backing `binflow.Stream` with capacity-1 demand delivery and bounded shutdown.
#[pyclass(name = "_NativeStream")]
pub struct NativeStream {
    shared: Arc<SharedState>,
    close_tx: watch::Sender<bool>,
    in_next: AtomicBool,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for NativeStream {
    fn drop(&mut self) {
        self.signal_close();
        if let Ok(mut guard) = self.worker.lock() {
            if let Some(handle) = guard.take() {
                let _ = handle.join();
            }
        }
    }
}

impl NativeStream {
    fn signal_close(&self) {
        {
            let mut slot = self.shared.mu.lock().expect("stream mutex poisoned");
            slot.closed = true;
            slot.demand = false;
            slot.delivery = None;
        }
        let _ = self.close_tx.send(true);
        self.shared.demand_notify.notify_one();
        self.shared.py_cv.notify_all();
    }
}

#[pymethods]
impl NativeStream {
    /// Blocks without holding the Python GIL until the next `ChangeSet`, EOF (`None`),
    /// close (`None`), or typed `BinflowError`. Rejects concurrent calls with `RuntimeError`.
    fn next_changeset<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        if self.in_next.swap(true, Ordering::AcqRel) {
            return Err(PyRuntimeError::new_err(
                "concurrent next() calls on binflow.Stream are not supported",
            ));
        }
        let _reset = InNextGuard(&self.in_next);

        let shared = Arc::clone(&self.shared);
        let result = py.detach(move || -> Result<Option<CoreChangeSet>, BinflowError> {
            let mut slot = shared.mu.lock().expect("stream mutex poisoned");
            loop {
                if slot.closed {
                    return Ok(None);
                }
                if let Some(delivery) = slot.delivery.take() {
                    return delivery;
                }
                if !slot.demand {
                    slot.demand = true;
                    shared.demand_notify.notify_one();
                }
                slot = shared.py_cv.wait(slot).expect("stream mutex poisoned");
            }
        });

        match result {
            Ok(Some(cs)) => changeset_to_py(py, cs),
            Ok(None) => Ok(py.None().into_bound(py)),
            Err(err) => Err(map_binflow_err(py, err)),
        }
    }

    /// Idempotently closes the stream, waking any blocked `next()` call and joining the worker.
    fn close(&self, py: Python<'_>) {
        self.signal_close();
        let handle = self.worker.lock().expect("worker mutex poisoned").take();
        if let Some(h) = handle {
            py.detach(move || {
                let _ = h.join();
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (
    dsn,
    server_id,
    log_epoch,
    tls_ca,
    tables,
    start_filename,
    start_position,
    start_token,
    policy=None
))]
pub(crate) fn _open_mysql_stream(
    py: Python<'_>,
    dsn: String,
    server_id: u32,
    log_epoch: String,
    tls_ca: Option<String>,
    tables: &Bound<'_, PyDict>,
    start_filename: Option<String>,
    start_position: Option<u64>,
    start_token: Option<&[u8]>,
    policy: Option<&Bound<'_, PyAny>>,
) -> PyResult<NativeStream> {
    let subscription = parse_subscription_dict(tables)?;
    let policy = parse_batch_policy(py, policy)?;

    let live_start = match (start_filename, start_position, start_token) {
        (Some(filename), Some(pos), None) => LiveStart::Initial(
            FilePosition::new(filename, pos).map_err(|e| map_binflow_err(py, e))?,
        ),
        (None, None, Some(tok)) => LiveStart::Resume(tok.to_vec()),
        _ => {
            return Err(map_binflow_err(
                py,
                BinflowError::CheckpointError(
                    "invalid start specification: expected FilePosition or token bytes".into(),
                ),
            ));
        }
    };

    let config = LiveConfig {
        dsn,
        server_id,
        log_epoch,
        tls_ca: tls_ca.map(PathBuf::from),
        max_event_bytes: policy.max_event_bytes,
    };

    let shared = Arc::new(SharedState {
        mu: Mutex::new(SlotState {
            demand: false,
            closed: false,
            delivery: None,
        }),
        py_cv: Condvar::new(),
        demand_notify: Notify::new(),
    });
    let (close_tx, close_rx) = watch::channel(false);
    let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), BinflowError>>(1);

    let worker_shared = Arc::clone(&shared);
    let handle = thread::Builder::new()
        .name("binflow-mysql-pull".into())
        .spawn(move || {
            run_worker_thread(
                config,
                subscription,
                live_start,
                policy,
                worker_shared,
                close_rx,
                ready_tx,
            );
        })
        .map_err(|err| {
            PyRuntimeError::new_err(format!("failed to spawn stream worker thread: {err}"))
        })?;

    let ready_res = py.detach(move || {
        ready_rx.recv().unwrap_or_else(|_| {
            Err(BinflowError::SourceError(
                "replication worker terminated unexpectedly during connect".into(),
            ))
        })
    });

    if let Err(err) = ready_res {
        let _ = close_tx.send(true);
        let _ = py.detach(move || handle.join());
        return Err(map_binflow_err(py, err));
    }

    Ok(NativeStream {
        shared,
        close_tx,
        in_next: AtomicBool::new(false),
        worker: Mutex::new(Some(handle)),
    })
}

fn run_worker_thread(
    config: LiveConfig,
    subscription: Subscription,
    live_start: LiveStart,
    policy: BatchPolicy,
    shared: Arc<SharedState>,
    mut close_rx: watch::Receiver<bool>,
    ready_tx: mpsc::SyncSender<Result<(), BinflowError>>,
) {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            let _ = ready_tx.send(Err(BinflowError::SourceError(format!(
                "failed to create Tokio runtime: {err}"
            ))));
            return;
        }
    };

    rt.block_on(async move {
        let connect_fut = async {
            let live = LiveBinlogStream::connect(&config, &subscription, &live_start).await?;
            let tracker = TransactionTracker::new(
                live.source_uuid().to_vec(),
                config.log_epoch.clone(),
                subscription,
                policy,
                live.current_filename().to_owned(),
            )?;
            Ok::<_, BinflowError>((live, tracker))
        };

        let (mut live, mut tracker) = match connect_fut.await {
            Ok(pair) => {
                let _ = ready_tx.send(Ok(()));
                pair
            }
            Err(err) => {
                let _ = ready_tx.send(Err(err));
                return;
            }
        };

        let mut linger_deadline: Option<tokio::time::Instant> = None;
        let linger_dur = Duration::from_millis(policy.linger_ms);
        let mut eof_reached = false;

        loop {
            if !wait_for_demand(&shared, &mut close_rx).await {
                return;
            }

            if let Some(cs) = tracker.pop_ready() {
                if !tracker.has_pending_committed() {
                    linger_deadline = None;
                }
                deliver(&shared, Ok(Some(cs)));
                continue;
            }

            if eof_reached {
                deliver(&shared, Ok(None));
                return;
            }

            if tracker.has_pending_committed() && policy.linger_ms == 0 {
                match tracker.flush() {
                    Ok(Some(cs)) => {
                        linger_deadline = None;
                        deliver(&shared, Ok(Some(cs)));
                        continue;
                    }
                    Ok(None) => linger_deadline = None,
                    Err(err) => {
                        deliver(&shared, Err(err));
                        return;
                    }
                }
            }

            // Pull live events until a ChangeSet seals, linger_ms expires, EOF, error, or close.
            loop {
                if *close_rx.borrow() {
                    return;
                }
                if let Some(cs) = tracker.pop_ready() {
                    if !tracker.has_pending_committed() {
                        linger_deadline = None;
                    }
                    deliver(&shared, Ok(Some(cs)));
                    break;
                }

                let ev_or_linger = match linger_deadline {
                    Some(deadline) => {
                        tokio::select! {
                            biased;
                            _ = close_rx.changed() => return,
                            _ = tokio::time::sleep_until(deadline) => StepOutcome::LingerExpired,
                            res = live.next_event() => StepOutcome::Event(res),
                        }
                    }
                    None => {
                        tokio::select! {
                            biased;
                            _ = close_rx.changed() => return,
                            res = live.next_event() => StepOutcome::Event(res),
                        }
                    }
                };

                match ev_or_linger {
                    StepOutcome::LingerExpired => {
                        linger_deadline = None;
                        match tracker.flush() {
                            Ok(Some(cs)) => {
                                deliver(&shared, Ok(Some(cs)));
                                break;
                            }
                            Ok(None) => {}
                            Err(err) => {
                                deliver(&shared, Err(err));
                                return;
                            }
                        }
                    }
                    StepOutcome::Event(Err(err)) => {
                        deliver(&shared, Err(err));
                        return;
                    }
                    StepOutcome::Event(Ok(None)) => {
                        linger_deadline = None;
                        if let Err(err) = tracker.finish_eof() {
                            deliver(&shared, Err(err));
                            return;
                        }
                        eof_reached = true;
                        if let Some(cs) = tracker.pop_ready() {
                            deliver(&shared, Ok(Some(cs)));
                        } else {
                            deliver(&shared, Ok(None));
                            return;
                        }
                        break;
                    }
                    StepOutcome::Event(Ok(Some(ev))) => {
                        let had_pending = tracker.has_pending_committed();
                        if let Err(err) = tracker.push_event(ev) {
                            deliver(&shared, Err(err));
                            return;
                        }
                        let has_pending = tracker.has_pending_committed();
                        if !has_pending {
                            linger_deadline = None;
                        } else if !had_pending && linger_deadline.is_none() {
                            if policy.linger_ms == 0 {
                                match tracker.flush() {
                                    Ok(Some(cs)) => {
                                        deliver(&shared, Ok(Some(cs)));
                                        break;
                                    }
                                    Ok(None) => {}
                                    Err(err) => {
                                        deliver(&shared, Err(err));
                                        return;
                                    }
                                }
                            } else {
                                linger_deadline = Some(tokio::time::Instant::now() + linger_dur);
                            }
                        }
                    }
                }
            }
        }
    });
}

enum StepOutcome {
    LingerExpired,
    Event(Result<Option<binflow_core::VerifiedEvent>, BinflowError>),
}

async fn wait_for_demand(shared: &Arc<SharedState>, close_rx: &mut watch::Receiver<bool>) -> bool {
    loop {
        if *close_rx.borrow() {
            return false;
        }
        let notified = shared.demand_notify.notified();
        tokio::pin!(notified);
        {
            let slot = shared.mu.lock().expect("stream mutex poisoned");
            if slot.closed {
                return false;
            }
            if slot.demand && slot.delivery.is_none() {
                return true;
            }
        }
        tokio::select! {
            biased;
            _ = close_rx.changed() => return false,
            _ = &mut notified => {}
        }
    }
}

fn deliver(shared: &Arc<SharedState>, item: Result<Option<CoreChangeSet>, BinflowError>) {
    {
        let mut slot = shared.mu.lock().expect("stream mutex poisoned");
        if slot.closed {
            return;
        }
        slot.demand = false;
        slot.delivery = Some(item);
    }
    shared.py_cv.notify_one();
}
