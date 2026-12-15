//! Share in-flight work or run a long-lived actor on the caller's executor.

mod in_flight;
pub use in_flight::{Calls, Completion};

use crate::{
    Admission, Batch, Effect, Feature, Input, Metrics, Recorder, Recording, Store, TaskId,
    TransitionOf,
};
use futures_util::{StreamExt, stream};
use rust_runtime::{
    BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm,
    actor::{self, Actor, ActorContext, ActorError, ActorOwner, ActorRef, Handler, Message},
};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use web_time::Instant;

/// The state and QA tape can move between native threads. Only views are shared.
pub trait RuntimeFeature:
    Clone
    + SendOutsideWasm
    + 'static
    + Feature<
        Intent: Clone + SendOutsideWasm + 'static,
        Reply: Clone + SendOutsideWasm + 'static,
        Work: Clone + SendOutsideWasm + 'static,
        Fact: Clone + SendOutsideWasm + 'static,
        Metric: Clone + SendOutsideWasm + 'static,
        View: PartialEq + Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
    >
{
}

// A product can put its pure feature and its host interface in different crates.
// Neither needs a wrapper type or an explicit marker implementation.
impl<S> RuntimeFeature for S
where
    S: Feature + Clone + SendOutsideWasm + 'static,
    S::Intent: Clone + SendOutsideWasm + 'static,
    S::Reply: Clone + SendOutsideWasm + 'static,
    S::Work: Clone + SendOutsideWasm + 'static,
    S::Fact: Clone + SendOutsideWasm + 'static,
    S::Metric: Clone + SendOutsideWasm + 'static,
    S::View: PartialEq + Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
{
}

/// Build an owned future without blocking. Capture a repository or client in the closure.
trait Driver<S: RuntimeFeature>: SendOutsideWasm {
    fn run(&mut self, work: S::Work) -> BoxFuture<'static, S::Reply>;
}
impl<S, F, Fut> Driver<S> for F
where
    S: RuntimeFeature,
    F: FnMut(S::Work) -> Fut + SendOutsideWasm,
    Fut: Future<Output = S::Reply> + SendOutsideWasm + 'static,
{
    fn run(&mut self, work: S::Work) -> BoxFuture<'static, S::Reply> {
        Box::pin(self(work))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Published<V> {
    pub revision: u64,
    pub view: V,
}

type Sink<M> = Arc<Mutex<Metrics<M>>>;
type RecordingSlot<S> = Arc<Mutex<Option<Recording<S>>>>;
enum Mode<S: RuntimeFeature, R = RecordingSlot<S>> {
    Live(Store<S>),
    Qa(Box<Recorder<S>>, R),
}

impl<S: RuntimeFeature, R> Mode<S, R> {
    fn dispatch_at(&mut self, now: u64, input: Input<S::Intent, S::Reply>) -> TransitionOf<S> {
        match self {
            Self::Live(store) => store.dispatch_at(now, input),
            Self::Qa(recorder, _) => recorder.dispatch_at(now, input),
        }
    }
}

struct Writer<S: RuntimeFeature> {
    mode: Option<Mode<S>>,
    driver: Box<dyn Driver<S>>,
    jobs: BTreeMap<TaskId, CancellationToken>,
    started: Instant,
    views: watch::Sender<Option<Published<S::View>>>,
    metrics: Sink<S::Metric>,
}

impl<S: RuntimeFeature> Drop for Writer<S> {
    fn drop(&mut self) {
        self.views.send_replace(None);
        if let Some(Mode::Qa(recorder, slot)) = self.mode.take() {
            *slot.lock().unwrap() = Some(recorder.finish());
        }
    }
}

impl<S: RuntimeFeature> Actor for Writer<S> {}

struct Dispatch<S: RuntimeFeature> {
    address: ActorRef<Writer<S>>,
    input: Input<S::Intent, S::Reply>,
}
impl<S: RuntimeFeature> Message for Dispatch<S> {
    type Reply = Result<(), ActorError>;
}

impl<S: RuntimeFeature> Handler<Dispatch<S>> for Writer<S> {
    type Future<'a> = std::future::Ready<Result<(), ActorError>>;
    fn handle(&mut self, msg: Dispatch<S>, ctx: ActorContext) -> Self::Future<'_> {
        let result = self.apply(msg, &ctx);
        if let Err(error) = &result {
            ctx.fail(*error);
        }
        std::future::ready(result)
    }
}

impl<S: RuntimeFeature> Writer<S> {
    fn apply(&mut self, msg: Dispatch<S>, ctx: &ActorContext) -> Result<(), ActorError> {
        let now = self.started.elapsed().as_millis() as u64;
        let tx = self
            .mode
            .as_mut()
            .expect("writer is alive")
            .dispatch_at(now, msg.input);
        if let Input::Receive { id, .. } = tx.input {
            self.jobs.remove(&id);
            // Each driver future is one-shot. An invalid terminal result must not
            // silently strand the UI in pending. Stale cancellation races are normal.
            if !matches!(tx.step.admission, Admission::Applied | Admission::Stale) {
                return Err(ActorError::ExecutorStopped);
            }
        }
        if !tx.metrics.is_empty() {
            self.metrics.lock().unwrap().extend(tx.metrics);
        }
        self.views.send_if_modified(|current| {
            let current = current.as_mut().unwrap();
            if current.view == tx.view {
                return false;
            }
            current.view = tx.view;
            current.revision += 1;
            true
        });
        for effect in tx.step.effects {
            match effect {
                Effect::Cancel { id } => {
                    if let Some(token) = self.jobs.remove(&id) {
                        token.cancel();
                    }
                }
                Effect::Run { id, work } => {
                    let token = CancellationToken::new();
                    let cancel = token.clone();
                    let address = msg.address.clone();
                    let future = self.driver.run(work);
                    match ctx.spawn(move |managed| async move {
                        let reply = tokio::select! {
                            biased;
                            _ = managed.cancelled() => return Ok(()),
                            _ = token.cancelled() => return Ok(()),
                            reply = future => reply,
                        };
                        let input = Input::Receive { id, reply };
                        managed
                            .send(
                                &address,
                                Dispatch {
                                    address: address.clone(),
                                    input,
                                },
                            )
                            .await
                    }) {
                        Ok(()) => {
                            self.jobs.insert(id, cancel);
                        }
                        // A reader can close after publication but before registration.
                        // The actor already cancels this dispatch and drains prior jobs.
                        Err(ActorError::Closed) => break,
                        Err(error) => return Err(error),
                    }
                }
            }
        }
        Ok(())
    }
}

/// No private Tokio runtime or platform-specific event loop.
pub struct Engine<S: RuntimeFeature> {
    owner: ActorOwner,
    address: ActorRef<Writer<S>>,
    views: watch::Receiver<Option<Published<S::View>>>,
    metrics: Sink<S::Metric>,
    recording: Option<RecordingSlot<S>>,
}

impl<S: RuntimeFeature> Engine<S> {
    /// Start a writer on a native thread (with or without a current Tokio
    /// runtime) or in the current JS instance. Poll the returned futures on
    /// your executor and meet any additional requirements of the driver.
    /// The driver constructs its future on the actor. Return promptly and do I/O
    /// inside the future. Cancellation drops that future. Any independent tasks
    /// it starts need their own cancellation and cleanup. [`Self::dispatch`]
    /// acknowledges reduction. Observe the latest view through [`Self::updates`].
    ///
    /// Report expected failures as valid replies. An invalid one-shot reply stops
    /// the writer and the stream reports one error. [`Self::shutdown`] waits for
    /// cleanup and ends the stream on normal close. Dropping the engine requests
    /// cancellation without waiting for cleanup.
    ///
    /// Here `Save` starts one task and publishes its `Result` on completion.
    ///
    /// ```
    /// # use rust_state::{Context, Feature, Input};
    /// use futures_util::StreamExt;
    /// use rust_state::Engine;
    /// # #[derive(Clone, Default)]
    /// # struct Save(Option<Result<(), &'static str>>);
    /// # impl Feature for Save {
    /// #     const SCHEMA: &'static str = "save/v1";
    /// #     type Intent = ();
    /// #     type Reply = Result<(), &'static str>;
    /// #     type Work = ();
    /// #     type Fact = ();
    /// #     type Metric = ();
    /// #     type View = Option<Self::Reply>;
    /// #     fn view(&self) -> Self::View { self.0 }
    /// #     fn reduce(&mut self, input: &Input<(), Self::Reply>, cx: &mut Context<(), ()>) {
    /// #         match input {
    /// #             Input::Send(()) => { cx.run(()); }
    /// #             Input::Receive { reply, .. } => self.0 = Some(*reply),
    /// #         }
    /// #     }
    /// # }
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), rust_state::ActorError> {
    /// let engine = Engine::start(Save::default(), |()| async { Err("offline") })?;
    /// let mut updates = engine.updates();
    /// assert_eq!(updates.next().await.unwrap()?.view, None);
    /// engine.dispatch(()).await?;
    /// assert_eq!(updates.next().await.unwrap()?.view, Some(Err("offline")));
    /// engine.shutdown().await?;
    /// assert!(updates.next().await.is_none());
    /// # Ok(())
    /// # }
    /// ```
    pub fn start<Fut>(
        initial: S,
        driver: impl FnMut(S::Work) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, ActorError>
    where
        Fut: Future<Output = S::Reply> + SendOutsideWasm + 'static,
    {
        let view = initial.view();
        Self::spawn(Mode::Live(Store::new(initial)), view, Box::new(driver))
    }

    /// Record a bounded session for trusted, synthetic QA data. Recordings retain
    /// raw inputs and state. Call [`Self::finish_recording`] to close and collect it.
    pub fn record<Fut>(
        initial: S,
        driver: impl FnMut(S::Work) -> Fut + SendOutsideWasm + 'static,
        limit: NonZeroUsize,
    ) -> Result<Self, ActorError>
    where
        Fut: Future<Output = S::Reply> + SendOutsideWasm + 'static,
    {
        let view = initial.view();
        let mode = Mode::Qa(Box::new(Recorder::new(initial, limit)), Arc::default());
        Self::spawn(mode, view, Box::new(driver))
    }

    fn spawn(mode: Mode<S>, view: S::View, driver: Box<dyn Driver<S>>) -> Result<Self, ActorError> {
        let (tx, views) = watch::channel(Some(Published { revision: 0, view }));
        let metrics = Arc::new(Mutex::new(Metrics::new(NonZeroUsize::new(64).unwrap())));
        let recording = match &mode {
            Mode::Live(_) => None,
            Mode::Qa(_, slot) => Some(slot.clone()),
        };
        let writer = Writer {
            mode: Some(mode),
            driver,
            jobs: BTreeMap::new(),
            started: Instant::now(),
            views: tx,
            metrics: metrics.clone(),
        };
        let (owner, address) = actor::start(writer, 32)?;
        Ok(Self {
            owner,
            address,
            views,
            metrics,
            recording,
        })
    }

    /// Acknowledged after reduction, never after the whole I/O chain.
    pub async fn dispatch(&self, intent: S::Intent) -> Result<(), ActorError> {
        self.address
            .ask(Dispatch {
                address: self.address.clone(),
                input: Input::Send(intent),
            })
            .await?
    }

    pub fn snapshot(&self) -> Option<Published<S::View>> {
        self.views.borrow().clone()
    }

    /// Each stream owns its cursor. Its first poll observes the latest value.
    /// Slow readers may skip intermediate views. Dropping one subscription
    /// does not cancel the session or other readers.
    /// Normal close ends the stream. Writer failures surface once, after cleanup.
    pub fn updates(&self) -> BoxStream<'static, Result<Published<S::View>, ActorError>> {
        let mut rx = self.views.clone();
        rx.mark_changed();
        let cursor = Some((rx, self.owner.clone()));
        Box::pin(
            stream::unfold(cursor, |cursor| async move {
                let (mut rx, owner) = cursor?;
                if rx.changed().await.is_ok() {
                    let next = rx.borrow_and_update().clone();
                    if let Some(value) = next {
                        return Some((Ok(value), Some((rx, owner))));
                    }
                }
                owner.wait().await.err().map(|error| (Err(error), None))
            })
            .fuse(),
        )
    }

    pub fn enable_metrics(&self, enabled: bool) {
        self.metrics.lock().unwrap().set_enabled(enabled);
    }
    pub fn drain_metrics(&self) -> Batch<S::Metric> {
        self.metrics.lock().unwrap().drain()
    }

    /// Close a recorded session and take its recording once. Returns `None` if
    /// another caller took it or this is a live session (which stays open).
    /// Cancelling the wait does not consume the recording. A writer failure is
    /// returned as an error and its partial state is not available for replay.
    ///
    /// Wait for the desired view before closing. Stopping with work in flight
    /// yields an unfinished recording, verifiable only with [`crate::Tape::replay_prefix`].
    pub async fn finish_recording(&self) -> Result<Option<Recording<S>>, ActorError> {
        let Some(slot) = &self.recording else {
            return Ok(None);
        };
        self.shutdown().await?;
        Ok(slot.lock().unwrap().take())
    }

    /// Cancel outstanding work and wait for managed cleanup. This does not
    /// wait for business replies. Dropping the engine only requests cancellation.
    pub async fn shutdown(&self) -> Result<(), ActorError> {
        self.owner.close().await
    }
}

impl<S: RuntimeFeature> Drop for Engine<S> {
    fn drop(&mut self) {
        // Streams retain an owner only to await the final result. They must never
        // prolong a session when the last application handle disappears.
        self.owner.cancel();
    }
}
