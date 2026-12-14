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

use binarrow_core::{
    BatchPolicy, BinarrowError, CoreChangeSet, FilePosition, Subscription, TransactionTracker,
};
use binarrow_mysql::{LiveBinlogStream, LiveConfig, LiveStart};
use pyo3::{
    exceptions::{PyRuntimeError, PyTypeError},
    prelude::*,
    types::{PyBytes, PyDict},
};
use tokio::sync::{watch, Notify};

use crate::{changeset_to_py, map_binarrow_err, parse_batch_policy, parse_subscription_dict};

struct SharedState {
    mu: Mutex<SlotState>,
    py_cv: Condvar,
    demand_notify: Notify,
}

struct SlotState {
    demand: bool,
    closed: bool,
    terminated: bool,
    delivery: Option<Result<Option<CoreChangeSet>, BinarrowError>>,
}

struct InNextGuard<'a>(&'a AtomicBool);

impl Drop for InNextGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct WorkerExitGuard(Arc<SharedState>);

impl Drop for WorkerExitGuard {
    fn drop(&mut self) {
        {
            let mut slot = self
                .0
                .mu
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            slot.terminated = true;
            slot.demand = false;
        }
        self.0.py_cv.notify_all();
    }
}

/// Native handle backing `binarrow.Stream` with capacity-1 demand delivery and bounded shutdown.
#[pyclass(name = "_NativeStream")]
pub struct NativeStream {
    shared: Arc<SharedState>,
    close_tx: watch::Sender<bool>,
    in_next: AtomicBool,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for NativeStream {
    fn drop(&mut self) {
        self.join_worker(None);
    }
}

impl NativeStream {
    fn signal_close(&self) {
        {
            let mut slot = self
                .shared
                .mu
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            slot.closed = true;
            slot.demand = false;
            slot.delivery = None;
        }
        let _ = self.close_tx.send(true);
        self.shared.demand_notify.notify_one();
        self.shared.py_cv.notify_all();
    }

    fn join_worker(&self, py: Option<Python<'_>>) {
        self.signal_close();
        let mut handle = self
            .worker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let Some(h) = handle.take() else {
            return;
        };
        if let Some(py) = py {
            py.detach(move || {
                let _ = h.join();
            });
            return;
        }
        let mut slot = Some(h);
        Python::try_attach(|attached| {
            if let Some(h) = slot.take() {
                attached.detach(move || {
                    let _ = h.join();
                });
            }
        });
        if let Some(h) = slot.take() {
            let _ = h.join();
        }
    }
}

#[pymethods]
impl NativeStream {
    /// Blocks without holding the Python GIL until the next `ChangeSet`, EOF (`None`),
    /// close (`None`), or typed `BinarrowError`. Rejects concurrent calls with `RuntimeError`.
    fn next_changeset<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        if self.in_next.swap(true, Ordering::AcqRel) {
            return Err(PyRuntimeError::new_err(
                "concurrent next() calls on binarrow.Stream are not supported",
            ));
        }
        let _reset = InNextGuard(&self.in_next);

        let shared = Arc::clone(&self.shared);
        let result = py.detach(move || -> Result<Option<CoreChangeSet>, BinarrowError> {
            let mut slot = shared
                .mu
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                if slot.closed {
                    return Ok(None);
                }
                if let Some(delivery) = slot.delivery.take() {
                    return delivery;
                }
                if slot.terminated {
                    return Ok(None);
                }
                if !slot.demand {
                    slot.demand = true;
                    shared.demand_notify.notify_one();
                }
                slot = shared
                    .py_cv
                    .wait(slot)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        });

        match result {
            Ok(Some(cs)) => changeset_to_py(py, &cs),
            Ok(None) => Ok(py.None().into_bound(py)),
            Err(err) => Err(map_binarrow_err(py, &err)),
        }
    }

    /// Idempotently closes the stream, waking any blocked `next()` call and joining the worker.
    fn close(&self, py: Python<'_>) {
        self.join_worker(Some(py));
    }
}

fn parse_live_start(py: Python<'_>, start: &Bound<'_, PyAny>) -> PyResult<LiveStart> {
    if let Ok(py_bytes) = start.cast::<PyBytes>() {
        let bytes = py_bytes.as_bytes();
        if bytes.is_empty() {
            return Err(map_binarrow_err(
                py,
                &BinarrowError::CheckpointError("checkpoint token must not be empty".into()),
            ));
        }
        return Ok(LiveStart::Resume(bytes.to_vec()));
    }
    let types_mod = PyModule::import(py, "binarrow._types")?;
    let fp_cls = types_mod.getattr("FilePosition")?;
    if start.is_instance(&fp_cls)? {
        let filename: String = start.getattr("filename")?.extract()?;
        let pos: u64 = start.getattr("position")?.extract()?;
        let fp = FilePosition::new(filename, pos).map_err(|e| map_binarrow_err(py, &e))?;
        return Ok(LiveStart::Initial(fp));
    }
    Err(PyTypeError::new_err(
        "start must be a binarrow.FilePosition or non-empty checkpoint bytes",
    ))
}

#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature = (
    dsn,
    server_id,
    log_epoch,
    tls_ca,
    tables,
    start,
    policy=None
))]
pub(crate) fn _open_mysql_stream(
    py: Python<'_>,
    dsn: String,
    server_id: u32,
    log_epoch: String,
    tls_ca: Option<String>,
    tables: &Bound<'_, PyDict>,
    start: &Bound<'_, PyAny>,
    policy: Option<&Bound<'_, PyAny>>,
) -> PyResult<NativeStream> {
    let subscription = parse_subscription_dict(tables)?;
    let policy = parse_batch_policy(py, policy)?;
    let live_start = parse_live_start(py, start)?;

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
            terminated: false,
            delivery: None,
        }),
        py_cv: Condvar::new(),
        demand_notify: Notify::new(),
    });
    let (close_tx, close_rx) = watch::channel(false);
    let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), BinarrowError>>(1);

    let worker_shared = Arc::clone(&shared);
    let handle = thread::Builder::new()
        .name("binarrow-mysql-pull".into())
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
            Err(BinarrowError::SourceError(
                "replication worker terminated unexpectedly during connect".into(),
            ))
        })
    });

    if let Err(err) = ready_res {
        let _ = close_tx.send(true);
        let _ = py.detach(move || handle.join());
        return Err(map_binarrow_err(py, &err));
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
    ready_tx: mpsc::SyncSender<Result<(), BinarrowError>>,
) {
    let _exit_guard = WorkerExitGuard(Arc::clone(&shared));

    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            let _ = ready_tx.send(Err(BinarrowError::SourceError(format!(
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
            Ok::<_, BinarrowError>((live, tracker))
        };

        let (live, tracker) = match connect_fut.await {
            Ok(pair) => {
                let _ = ready_tx.send(Ok(()));
                pair
            }
            Err(err) => {
                let _ = ready_tx.send(Err(err));
                return;
            }
        };

        let mut pump = StreamPump {
            live,
            tracker,
            linger_dur: Duration::from_millis(policy.linger_ms),
            linger_deadline: None,
            eof_reached: false,
        };

        while wait_for_demand(&shared, &mut close_rx).await {
            let Some(item) = pump.next_item(&mut close_rx).await else {
                return;
            };
            let terminal = matches!(item, Ok(None) | Err(_));
            deliver(&shared, item);
            if terminal {
                return;
            }
        }
    });
}

enum StepOutcome {
    LingerExpired,
    Event(Result<Option<binarrow_core::VerifiedEvent>, BinarrowError>),
}

struct StreamPump {
    live: LiveBinlogStream,
    tracker: TransactionTracker,
    linger_dur: Duration,
    linger_deadline: Option<tokio::time::Instant>,
    eof_reached: bool,
}

impl StreamPump {
    fn pop_ready_and_update_linger(&mut self) -> Option<CoreChangeSet> {
        let cs = self.tracker.pop_ready()?;
        if !self.tracker.has_pending_committed() {
            self.linger_deadline = None;
        }
        Some(cs)
    }

    fn flush_pending(&mut self) -> Result<Option<CoreChangeSet>, BinarrowError> {
        self.linger_deadline = None;
        self.tracker.flush()
    }

    async fn next_step(&mut self, close_rx: &mut watch::Receiver<bool>) -> Option<StepOutcome> {
        if let Some(deadline) = self.linger_deadline {
            tokio::select! {
                biased;
                _ = close_rx.changed() => None,
                _ = tokio::time::sleep_until(deadline) => Some(StepOutcome::LingerExpired),
                res = self.live.next_event() => Some(StepOutcome::Event(res)),
            }
        } else {
            tokio::select! {
                biased;
                _ = close_rx.changed() => None,
                res = self.live.next_event() => Some(StepOutcome::Event(res)),
            }
        }
    }

    async fn next_item(
        &mut self,
        close_rx: &mut watch::Receiver<bool>,
    ) -> Option<Result<Option<CoreChangeSet>, BinarrowError>> {
        loop {
            if *close_rx.borrow() {
                return None;
            }
            if let Some(cs) = self.pop_ready_and_update_linger() {
                return Some(Ok(Some(cs)));
            }
            if self.eof_reached {
                return Some(Ok(None));
            }
            if self.tracker.has_pending_committed() && self.linger_dur.is_zero() {
                match self.flush_pending() {
                    Ok(Some(cs)) => return Some(Ok(Some(cs))),
                    Ok(None) => {}
                    Err(err) => return Some(Err(err)),
                }
            }

            let step = self.next_step(close_rx).await?;
            match step {
                StepOutcome::LingerExpired => match self.flush_pending() {
                    Ok(Some(cs)) => return Some(Ok(Some(cs))),
                    Ok(None) => {}
                    Err(err) => return Some(Err(err)),
                },
                StepOutcome::Event(Err(err)) => return Some(Err(err)),
                StepOutcome::Event(Ok(None)) => {
                    self.linger_deadline = None;
                    if let Err(err) = self.tracker.finish_eof() {
                        return Some(Err(err));
                    }
                    self.eof_reached = true;
                    return Some(Ok(self.pop_ready_and_update_linger()));
                }
                StepOutcome::Event(Ok(Some(ev))) => {
                    let had_pending = self.tracker.has_pending_committed();
                    if let Err(err) = self.tracker.push_event(ev) {
                        return Some(Err(err));
                    }
                    let has_pending = self.tracker.has_pending_committed();
                    if !has_pending {
                        self.linger_deadline = None;
                    } else if !had_pending
                        && self.linger_deadline.is_none()
                        && !self.linger_dur.is_zero()
                    {
                        self.linger_deadline = Some(tokio::time::Instant::now() + self.linger_dur);
                    }
                }
            }
        }
    }
}

async fn wait_for_demand(shared: &Arc<SharedState>, close_rx: &mut watch::Receiver<bool>) -> bool {
    loop {
        if *close_rx.borrow() {
            return false;
        }
        let notified = shared.demand_notify.notified();
        tokio::pin!(notified);
        {
            let slot = shared
                .mu
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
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

fn deliver(shared: &Arc<SharedState>, item: Result<Option<CoreChangeSet>, BinarrowError>) {
    {
        let mut slot = shared
            .mu
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.closed {
            return;
        }
        slot.demand = false;
        slot.delivery = Some(item);
    }
    shared.py_cv.notify_one();
}
