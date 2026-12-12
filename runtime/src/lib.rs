//! Share in-flight work or run a long-lived UniFFI actor on the caller's executor.
#![forbid(unsafe_code)]

mod in_flight;
pub use in_flight::{Calls, Completion};

use futures_util::{StreamExt, stream};
use rust_state_core::{
    Admission, Batch, Effect, Feature, Input, Metrics, Recorder, Recording, Store, TaskId,
    TransitionOf,
};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};
use tokio::sync::{oneshot, watch};
use uniffi::async_runtime::{
    BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm,
    actor::{self, Actor, ActorContext, ActorError, ActorOwner, ActorRef, Handler, Message},
};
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

// A product can put its pure feature and its UniFFI facade in different crates.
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
enum Mode<S: RuntimeFeature, R = oneshot::Sender<Recording<S>>> {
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
        if let Some(Mode::Qa(recorder, sender)) = self.mode.take() {
            let _ = sender.send(recorder.finish());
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
                    self.jobs.insert(id, token.clone());
                    let address = msg.address.clone();
                    let future = self.driver.run(work);
                    ctx.spawn(move |managed| async move {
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
                    })?;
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
}

impl<S: RuntimeFeature> Engine<S> {
    /// Start a writer inside an active Tokio runtime or the current JS instance.
    /// Return the driver future promptly and do I/O inside it. [`Self::dispatch`]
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
    /// # use rust_state_core::{Context, Feature, Input};
    /// use futures_util::StreamExt;
    /// use rust_state_uniffi::Engine;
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
    /// # async fn main() -> Result<(), uniffi::async_runtime::actor::ActorError> {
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

    /// Rust-only QA. Ownership of the tape transfers after the writer stops.
    pub fn record<Fut>(
        initial: S,
        driver: impl FnMut(S::Work) -> Fut + SendOutsideWasm + 'static,
        limit: NonZeroUsize,
    ) -> Result<(Self, oneshot::Receiver<Recording<S>>), ActorError>
    where
        Fut: Future<Output = S::Reply> + SendOutsideWasm + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let view = initial.view();
        let mode = Mode::Qa(Box::new(Recorder::new(initial, limit)), tx);
        Ok((Self::spawn(mode, view, Box::new(driver))?, rx))
    }

    fn spawn(mode: Mode<S>, view: S::View, driver: Box<dyn Driver<S>>) -> Result<Self, ActorError> {
        let (tx, views) = watch::channel(Some(Published { revision: 0, view }));
        let metrics = Arc::new(Mutex::new(Metrics::new(NonZeroUsize::new(64).unwrap())));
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
