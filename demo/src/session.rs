use crate::{Intent, Metric, Reply, Search, Snapshot, catalog};
use rust_state_core::{Effect, Input, Metrics, Mismatch, Recorder, Recording, Store, TaskId};
use serde::Serialize;
use std::{
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    sync::{Arc, Mutex},
};
use tokio::sync::{mpsc, oneshot, watch};

pub type QaTape = Result<Recording<Search>, Mismatch>;
enum Engine {
    Live(Store<Search>),
    Qa(Box<Recorder<Search>>, oneshot::Sender<QaTape>),
}

type SharedMetrics = Arc<Mutex<Metrics<Metric>>>;
type Job = Pin<Box<dyn Future<Output = (TaskId, Reply)>>>;

#[derive(Serialize)]
#[cfg_attr(not(target_arch = "wasm32"), derive(uniffi::Record))]
pub struct Report {
    pub events: Vec<Metric>,
    pub dropped: u64,
}

#[cfg_attr(not(target_arch = "wasm32"), derive(uniffi::Object))]
pub struct Session {
    inbox: mpsc::Sender<Intent>,
    views: watch::Receiver<Snapshot>,
    stop: watch::Sender<bool>,
    metrics: SharedMetrics,
}

#[cfg_attr(not(target_arch = "wasm32"), derive(uniffi::Object))]
pub struct Subscription {
    // Each subscription has an independent read cursor, never shared with the writer.
    cursor: tokio::sync::Mutex<watch::Receiver<Snapshot>>,
}

#[cfg_attr(not(target_arch = "wasm32"), uniffi::export)]
impl Subscription {
    pub async fn next(&self) -> Option<Snapshot> {
        let mut cursor = self.cursor.lock().await;
        cursor.changed().await.ok()?;
        let view = cursor.borrow_and_update().clone();
        Some(view)
    }
}

#[cfg_attr(not(target_arch = "wasm32"), uniffi::export)]
impl Session {
    #[cfg_attr(not(target_arch = "wasm32"), uniffi::constructor)]
    pub fn new() -> Arc<Self> {
        Self::spawn(Engine::Live(Store::new(Search::default())))
    }

    pub fn subscribe(&self) -> Arc<Subscription> {
        let mut cursor = self.views.clone();
        cursor.mark_changed();
        Arc::new(Subscription {
            cursor: tokio::sync::Mutex::new(cursor),
        })
    }

    /// False indicates saturation, excessive input or a closing session.
    pub fn start(&self, query: String) -> bool {
        query.len() <= 256 && self.enqueue(Intent::Start(query))
    }

    pub fn more(&self) -> bool {
        self.enqueue(Intent::More)
    }

    pub fn reset(&self) -> bool {
        self.enqueue(Intent::Reset)
    }

    pub fn enable_metrics(&self, enabled: bool) {
        self.metrics.lock().unwrap().set_enabled(enabled);
    }

    pub fn drain_metrics(&self) -> Report {
        let batch = self.metrics.lock().unwrap().drain();
        Report {
            events: batch.events,
            dropped: batch.dropped,
        }
    }

    /// Idempotent. The writer drops its work before terminating the view stream.
    pub async fn shutdown(&self) {
        self.stop.send_replace(true);
        let mut cursor = self.views.clone();
        while cursor.changed().await.is_ok() {}
    }
}

impl Session {
    /// Rust-only entry for synthetic QA sessions. Never exported to end-user UI.
    /// The receiver returns the processed prefix when the actor stops.
    pub fn record_for_qa(limit: NonZeroUsize) -> (Arc<Self>, oneshot::Receiver<QaTape>) {
        let (tx, rx) = oneshot::channel();
        let capture = Recorder::new(Search::default(), limit);
        (Self::spawn(Engine::Qa(Box::new(capture), tx)), rx)
    }

    fn spawn(engine: Engine) -> Arc<Self> {
        let (inbox, rx) = mpsc::channel(32);
        let (tx, views) = watch::channel(Snapshot::default());
        let (stop, shutdown) = watch::channel(false);
        let metrics = Arc::new(Mutex::new(Metrics::new(NonZeroUsize::new(64).unwrap())));
        let output = metrics.clone();
        #[cfg(not(target_arch = "wasm32"))]
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("demo runtime")
                .block_on(run(engine, rx, tx, shutdown, output));
        });
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_futures::spawn_local(run(engine, rx, tx, shutdown, output));
        Arc::new(Self {
            inbox,
            views,
            stop,
            metrics,
        })
    }

    fn enqueue(&self, intent: Intent) -> bool {
        !*self.stop.borrow() && self.inbox.try_send(intent).is_ok()
    }
}

async fn run(
    mut engine: Engine,
    mut rx: mpsc::Receiver<Intent>,
    views: watch::Sender<Snapshot>,
    mut shutdown: watch::Receiver<bool>,
    metrics: SharedMetrics,
) {
    // Search allows at most one job. Dropping that future cancels the timer.
    let mut job: Option<(TaskId, Job)> = None;
    let mut revision = 0;
    loop {
        let input = tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            message = rx.recv() => match message {
                Some(intent) => Input::Send(intent),
                None => break,
            },
            (id, reply) = async { job.as_mut().unwrap().1.as_mut().await }, if job.is_some() => {
                job = None;
                Input::Receive { id, reply }
            }
        };
        let (step, state) = match &mut engine {
            Engine::Live(store) => (store.dispatch(input), store.state()),
            Engine::Qa(recorder, _) => (recorder.dispatch(input), recorder.state()),
        };
        // The bundled driver only produces well-formed replies. A real driver must
        // translate a protocol failure into a terminal failure or cancellation.
        if !step.facts.is_empty() {
            let mut sink = metrics.lock().unwrap();
            for fact in step.facts {
                sink.record(fact.into());
            }
        }
        for effect in step.effects {
            match effect {
                Effect::Cancel { id } => {
                    if job.as_ref().is_some_and(|j| j.0 == id) {
                        job = None;
                    }
                }
                Effect::Run { id, work } => {
                    assert!(job.is_none(), "search launched overlapping requests");
                    job = Some((
                        id,
                        Box::pin(async move { (id, catalog::execute(work).await) }),
                    ));
                }
            }
        }
        let mut next = state.view(revision);
        if *views.borrow() != next {
            revision += 1;
            next.revision = revision;
            views.send_replace(next);
        }
    }
    drop(job);
    if let Engine::Qa(recorder, tx) = engine {
        let _ = tx.send(recorder.finish());
    }
    views.send_replace(Snapshot {
        closed: true,
        revision: revision + 1,
        ..Snapshot::default()
    });
}
