//! Single writer execution on rust-runtime. Delivery cursors, ordinary calls,
//! durable host requests and cleanup are deliberately independent.
use super::capture::Capture;
use super::host::{Book, Policy};
use super::*;
use futures_util::{StreamExt, stream};
use rust_runtime::actor::{
    self, Actor, ActorContext, ActorOwner, ActorRef, Handler, Message, TrySendError,
};
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::sync::{oneshot, watch};

/// Acknowledgement of a particular input, not its eventual I/O result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision<F> {
    pub sequence: u64,
    pub admission: Admission,
    pub facts: Vec<F>,
    pub revision: u64,
    pub pending_revision: u64,
    pub disposition: Option<Disposition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Published<V> {
    pub revision: u64,
    pub view: V,
}

/// One ordered observation of a commit. No engine lock is held during this
/// callback. Encoding belongs to the adapter, never to the feature.
pub struct Publication<'a, S: RuntimeFeature> {
    pub batch: &'a DispatchBatch<S>,
    pub outstanding: &'a Pending<S::Work>,
    pub pending_changed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseReport {
    pub outcome: Result<(), ActorError>,
    pub cancelled: usize,
    pub draining: usize,
    pub outstanding: usize,
    pub unacknowledged: usize,
}
impl CloseReport {
    pub fn is_clean(&self) -> bool {
        self.outcome.is_ok()
            && self.draining == 0
            && self.outstanding == 0
            && self.unacknowledged == 0
    }
}

type ResultOf<S> = Result<Decision<<S as Feature>::Fact>, ActorError>;
type RecordingSlot<S> = Arc<Mutex<Option<Recording<S>>>>;
type HostBook<S> = Arc<Mutex<Book<<S as Feature>::Work, <S as Feature>::Reply>>>;
type SessionPolicy<S> = Policy<<S as Feature>::Work, <S as Feature>::Reply>;
type ClockRef = Arc<dyn Clock>;

trait Observer<S: RuntimeFeature>: SendOutsideWasm {
    fn publish(&mut self, frame: Publication<'_, S>) -> Result<(), ActorError>;
}
impl<S: RuntimeFeature, F> Observer<S> for F
where
    F: FnMut(Publication<'_, S>) -> Result<(), ActorError> + SendOutsideWasm,
{
    fn publish(&mut self, frame: Publication<'_, S>) -> Result<(), ActorError> {
        self(frame)
    }
}

trait Driver<S: RuntimeFeature>: SendOutsideWasm {
    fn run(
        &mut self,
        id: TaskId,
        work: S::Work,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<S::Reply, ActorError>>;
}
impl<S, F, Fut> Driver<S> for F
where
    S: RuntimeFeature,
    F: FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm,
    Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
{
    fn run(
        &mut self,
        id: TaskId,
        work: S::Work,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<S::Reply, ActorError>> {
        Box::pin(self(id, work, cancel))
    }
}

struct Writer<S: RuntimeFeature> {
    hub: Hub<S>,
    jobs: BTreeMap<TaskId, CancellationToken>,
    driver: Box<dyn Driver<S>>,
    clock: ClockRef,
    epoch: u64,
    metrics: SharedMetrics<S::Metric>,
    views: watch::Sender<Option<Published<S::View>>>,
    capture: Option<(Capture<S>, RecordingSlot<S>)>,
    observe: Option<Box<dyn Observer<S>>>,
    events: Option<EventLog<S::Fact>>,
    retain_terminal_view: bool,
    policy: Option<SessionPolicy<S>>,
    host: HostBook<S>,
    report: Arc<Mutex<CloseReport>>,
}

impl<S: RuntimeFeature> Drop for Writer<S> {
    fn drop(&mut self) {
        for token in self.jobs.values() {
            token.cancel();
        }
        let mut report = self.report.lock().unwrap_or_else(|e| e.into_inner());
        report.cancelled = self.jobs.len();
        report.draining = self.hub.draining().len();
        let book = self.host.lock().unwrap_or_else(|e| e.into_inner());
        report.outstanding = book.pending.tasks.len();
        report.unacknowledged = book.accepted.len();
        drop(book);
        drop(report);
        if !self.retain_terminal_view {
            self.views.send_replace(None);
        }
        if let Some(events) = &self.events {
            events.close();
        }
        if let Some((capture, slot)) = self.capture.take() {
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(capture.tape);
        }
    }
}
impl<S: RuntimeFeature> Actor for Writer<S> {}

/// A request to commit an input and synchronously read its already-published
/// projection before any later commit. Inspect only reads the current projection.
pub enum Command<I, R> {
    Send(I),
    Cleanup(I),
    Complete(TaskRef, R),
    Inspect,
}

struct ReadCommit<S: RuntimeFeature, F> {
    input: Option<Dispatch<S>>,
    read: F,
}

impl<S, F, T> Message for ReadCommit<S, F>
where
    S: RuntimeFeature,
    T: SendOutsideWasm + 'static,
    F: FnOnce(Option<Decision<S::Fact>>, Vec<TaskRef>) -> T + SendOutsideWasm + 'static,
{
    type Reply = Result<T, ActorError>;
}

impl<S, F, T> Handler<ReadCommit<S, F>> for Writer<S>
where
    S: RuntimeFeature,
    T: SendOutsideWasm + 'static,
    F: FnOnce(Option<Decision<S::Fact>>, Vec<TaskRef>) -> T + SendOutsideWasm + 'static,
{
    type Future<'a> = std::future::Ready<Result<T, ActorError>>;
    fn handle(&mut self, msg: ReadCommit<S, F>, ctx: ActorContext) -> Self::Future<'_> {
        let decision = msg.input.map(|input| self.commit(input, &ctx)).transpose();
        std::future::ready(decision.map(|decision| {
            let accepted = self.host.lock().unwrap().accepted.keys().copied().collect();
            (msg.read)(decision, accepted)
        }))
    }
}

enum Origin {
    Intent,
    Cleanup,
    Host(TaskRef),
    Driver,
}
struct Dispatch<S: RuntimeFeature> {
    address: ActorRef<Writer<S>>,
    origin: Origin,
    input: Input<S::Intent, S::Reply>,
}
impl<S: RuntimeFeature> Message for Dispatch<S> {
    type Reply = ResultOf<S>;
}

struct Submit<S: RuntimeFeature> {
    address: ActorRef<Writer<S>>,
    intent: S::Intent,
    result: oneshot::Sender<ResultOf<S>>,
}
impl<S: RuntimeFeature> Message for Submit<S> {
    type Reply = ();
}

impl<S: RuntimeFeature> Handler<Dispatch<S>> for Writer<S> {
    type Future<'a> = std::future::Ready<ResultOf<S>>;
    fn handle(&mut self, msg: Dispatch<S>, ctx: ActorContext) -> Self::Future<'_> {
        std::future::ready(self.commit(msg, &ctx))
    }
}

impl<S: RuntimeFeature> Handler<Submit<S>> for Writer<S> {
    type Future<'a> = std::future::Ready<()>;
    fn handle(&mut self, msg: Submit<S>, ctx: ActorContext) -> Self::Future<'_> {
        let result = self.commit(
            Dispatch {
                address: msg.address,
                origin: Origin::Intent,
                input: Input::Send(msg.intent),
            },
            &ctx,
        );
        let _ = msg.result.send(result);
        std::future::ready(())
    }
}

impl<S: RuntimeFeature> Writer<S> {
    fn commit(&mut self, msg: Dispatch<S>, ctx: &ActorContext) -> ResultOf<S> {
        let result = self.apply(msg, ctx);
        if let Err(error) = result {
            ctx.fail(error);
        }
        result
    }

    fn apply(&mut self, msg: Dispatch<S>, ctx: &ActorContext) -> ResultOf<S> {
        let host_ref = match (&msg.input, msg.origin) {
            (Input::Send(_), Origin::Intent) if self.policy.is_some() => {
                let book = self.host.lock().unwrap();
                if self.policy.as_ref().is_some_and(|policy| {
                    book.pending.work.len() + book.accepted.len() >= policy.capacity
                }) {
                    return Ok(Decision {
                        sequence: self.hub.store().sequence(),
                        admission: Admission::Busy,
                        facts: Vec::new(),
                        revision: self.hub.revision(),
                        pending_revision: book.pending.revision,
                        disposition: Some(Disposition::Busy),
                    });
                }
                None
            }
            (Input::Receive { reply, .. }, Origin::Host(task)) => {
                let book = self.host.lock().unwrap();
                let disposition = self
                    .policy
                    .as_ref()
                    .map_or(Disposition::WrongSource, |policy| {
                        book.inspect(task, reply, policy)
                    });
                if disposition != Disposition::Outstanding {
                    let admission = match disposition {
                        Disposition::Duplicate | Disposition::Retired => Admission::Stale,
                        _ => Admission::InvalidReply,
                    };
                    return Ok(Decision {
                        sequence: self.hub.store().sequence(),
                        admission,
                        facts: Vec::new(),
                        revision: self.hub.revision(),
                        pending_revision: book.pending.revision,
                        disposition: Some(disposition),
                    });
                }
                Some(task)
            }
            _ => None,
        };
        let permit = self.metrics.permit();
        self.hub
            .enable_metrics(permit.is_some() || self.capture.is_some());
        let now = self.epoch.saturating_add(self.clock.now_ms());
        let mut batch = self.hub.apply(msg.input, now);
        let admission = batch.step.admission;
        if let Some((capture, _)) = &mut self.capture {
            capture.append(self.hub.store(), &batch);
        }
        if let Some(permit) = permit {
            self.metrics
                .commit(permit, std::mem::take(&mut batch.metrics));
        }

        if let Input::Receive { id, .. } = &batch.input {
            if host_ref.is_none() {
                self.jobs.remove(id);
                // There is no future left to correct a broken one-shot reply.
                if !matches!(admission, Admission::Applied | Admission::Stale) {
                    return Err(ActorError::ExecutorStopped);
                }
            }
        }
        let mut pending = Pending::default();
        let mut pending_changed = false;
        if let Some(policy) = &self.policy {
            let mut book = self.host.lock().unwrap();
            if admission == Admission::Applied {
                pending_changed = book.publish(&batch, policy, &self.hub);
                if let (Some(task), Input::Receive { reply, .. }) = (host_ref, &batch.input) {
                    book.accepted.insert(task, (policy.copy_reply)(reply));
                }
            }
            pending.revision = book.pending.revision;
            if self.observe.is_some() {
                pending.tasks.clone_from(&book.pending.tasks);
                pending.work = book
                    .pending
                    .work
                    .iter()
                    .map(|(k, w)| (*k, (policy.copy)(w)))
                    .collect();
            }
        }
        if batch.changed {
            self.views.send_replace(Some(Published {
                revision: batch.revision,
                view: batch.view.clone(),
            }));
        }
        if let Some(callback) = &mut self.observe {
            callback.publish(Publication {
                batch: &batch,
                outstanding: &pending,
                pending_changed,
            })?;
        }
        if let Some(log) = &self.events {
            for fact in &batch.step.facts {
                log.push(fact.clone());
            }
        }
        let disposition = if host_ref.is_some() {
            if admission == Admission::Applied {
                Some(Disposition::Accepted)
            } else {
                Some(Disposition::Rejected(admission))
            }
        } else {
            None
        };
        for effect in batch.step.effects {
            match effect {
                Effect::Cancel { id } => {
                    if let Some(token) = self.jobs.remove(&id) {
                        token.cancel();
                    }
                }
                Effect::Notify { .. } => {} // delivered to the observer in batch order
                Effect::Run { id, work } => {
                    if !self.hub.pending().contains(&id)
                        || self
                            .policy
                            .as_ref()
                            .is_some_and(|policy| (policy.generation)(&work).is_some())
                    {
                        continue;
                    }
                    let token = CancellationToken::new();
                    let cancel = token.clone();
                    let address = msg.address.clone();
                    let future = self.driver.run(id, work, token.clone());
                    match ctx.spawn(move |managed| async move {
                        let reply = tokio::select! {biased;
                            _=managed.cancelled()=>{token.cancel();return Ok(());},
                            _=token.cancelled()=>return Ok(()),
                            reply=future=>reply?,
                        };
                        managed
                            .send(
                                &address,
                                Dispatch {
                                    address: address.clone(),
                                    origin: Origin::Driver,
                                    input: Input::Receive { id, reply },
                                },
                            )
                            .await
                    }) {
                        Ok(()) => {
                            self.jobs.insert(id, cancel);
                        }
                        Err(ActorError::Closed) => break,
                        Err(error) => return Err(error),
                    }
                }
            }
        }
        Ok(Decision {
            sequence: batch.step.seq,
            admission,
            facts: batch.step.facts,
            revision: batch.revision,
            pending_revision: pending.revision,
            disposition,
        })
    }
}

pub struct EngineBuilder<S: RuntimeFeature> {
    hub: Hub<S>,
    capacity: usize,
    clock: ClockRef,
    policy: Option<SessionPolicy<S>>,
    observer: Option<Box<dyn Observer<S>>>,
    capture: Option<Capture<S>>,
    events: Option<EventLog<S::Fact>>,
    retain_terminal_view: bool,
}
impl<S: RuntimeFeature> EngineBuilder<S> {
    fn new(hub: Hub<S>) -> Self {
        Self {
            hub,
            capacity: 32,
            clock: Arc::new(MonotonicClock::default()),
            policy: None,
            observer: None,
            capture: None,
            events: None,
            retain_terminal_view: false,
        }
    }
    /// Reuse the initial cached view when building a boundary projection.
    pub fn view(&self) -> &S::View {
        self.hub.view()
    }
    /// Keep the final committed view readable after shutdown. Slow subscribers
    /// receive the last unseen frame before EOF. Opt in only for public views
    /// whose lifetime can exceed that of their writer.
    pub fn retain_terminal_view(mut self) -> Self {
        self.retain_terminal_view = true;
        self
    }
    pub fn mailbox(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }
    pub fn events(mut self, capacity: NonZeroUsize) -> Self {
        self.events = Some(EventLog::new(capacity));
        self
    }
    pub fn observe(
        mut self,
        observer: impl FnMut(Publication<'_, S>) -> Result<(), ActorError> + SendOutsideWasm + 'static,
    ) -> Self {
        self.observer = Some(Box::new(observer));
        self
    }
    /// Select only work assigned to the host. Return its owning generation.
    /// Receipt capacity is a hard bound. At capacity, ack existing receipts
    /// before retrying completion; no existing receipt is evicted.
    pub fn external(
        mut self,
        session: u64,
        select: fn(&S::Work) -> Option<u64>,
        capacity: NonZeroUsize,
    ) -> Self
    where
        S::Work: Clone,
        S::Reply: Clone + PartialEq,
    {
        self.policy = Some(Policy {
            session,
            generation: select,
            copy: Clone::clone,
            copy_reply: Clone::clone,
            same: PartialEq::eq,
            capacity: capacity.get(),
        });
        self
    }
    pub fn record(mut self, limit: NonZeroUsize) -> Self
    where
        S: Clone,
        S::Intent: Clone,
        S::Reply: Clone,
        S::Work: Clone,
        S::Metric: Clone,
    {
        self.capture = Some(Capture::new(self.hub.store(), limit));
        self
    }
    pub fn start<Fut>(
        self,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Engine<S>, ActorError>
    where
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        let (tx, views) = watch::channel(Some(Published {
            revision: self.hub.revision(),
            view: self.hub.view().clone(),
        }));
        let metrics = SharedMetrics::default();
        let capture = self.capture.map(|capture| (capture, Arc::default()));
        let recording = capture
            .as_ref()
            .map(|(_, slot): &(_, RecordingSlot<S>)| slot.clone());
        let host: HostBook<S> = Arc::default();
        let report = Arc::new(Mutex::new(CloseReport {
            outcome: Ok(()),
            cancelled: 0,
            draining: 0,
            outstanding: 0,
            unacknowledged: 0,
        }));
        let writer = Writer {
            epoch: self.hub.store().time_ms(),
            hub: self.hub,
            jobs: BTreeMap::new(),
            driver: Box::new(driver),
            clock: self.clock,
            metrics: metrics.clone(),
            views: tx,
            capture,
            observe: self.observer,
            events: self.events.clone(),
            retain_terminal_view: self.retain_terminal_view,
            policy: self.policy,
            host: host.clone(),
            report: report.clone(),
        };
        let (owner, address) = actor::start(writer, self.capacity)?;
        let inbox = Inbox {
            address,
            closing: Arc::default(),
        };
        Ok(Engine {
            owner,
            inbox,
            views,
            metrics,
            recording,
            host,
            events: self.events,
            report,
        })
    }
}

/// A sender with no ownership of the session lifetime. Capture this handle
/// rather than an Arc<Engine<_>> from a worker that feeds its own session.
pub struct Inbox<S: RuntimeFeature> {
    address: ActorRef<Writer<S>>,
    closing: Arc<AtomicBool>,
}
impl<S: RuntimeFeature> Clone for Inbox<S> {
    fn clone(&self) -> Self {
        Self {
            address: self.address.clone(),
            closing: self.closing.clone(),
        }
    }
}

pub struct Ticket<F>(oneshot::Receiver<Result<Decision<F>, ActorError>>);
impl<F> Ticket<F> {
    pub async fn wait(self) -> Result<Decision<F>, ActorError> {
        self.0.await.map_err(|_| ActorError::Closed)?
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum TryDispatchError<I> {
    Full(I),
    Closed(I),
}
impl<S: RuntimeFeature> Inbox<S> {
    pub async fn dispatch(&self, intent: S::Intent) -> ResultOf<S> {
        if self.closing.load(Ordering::Acquire) {
            return Err(ActorError::Closed);
        }
        self.submit(Input::Send(intent), Origin::Intent).await
    }
    async fn submit(&self, input: Input<S::Intent, S::Reply>, origin: Origin) -> ResultOf<S> {
        self.address
            .ask(Dispatch {
                address: self.address.clone(),
                origin,
                input,
            })
            .await?
    }
    pub fn try_dispatch(
        &self,
        intent: S::Intent,
    ) -> Result<Ticket<S::Fact>, TryDispatchError<S::Intent>> {
        if self.closing.load(Ordering::Acquire) {
            return Err(TryDispatchError::Closed(intent));
        }
        let (result, receiver) = oneshot::channel();
        match self.address.try_send(Submit {
            address: self.address.clone(),
            intent,
            result,
        }) {
            Ok(()) => Ok(Ticket(receiver)),
            Err(TrySendError::Closed(m)) => Err(TryDispatchError::Closed(m.intent)),
            Err(TrySendError::Full(m)) => Err(TryDispatchError::Full(m.intent)),
        }
    }
}

/// Serializes one Hub. Execution and waiting use the host's executor.
pub struct Engine<S: RuntimeFeature> {
    owner: ActorOwner,
    inbox: Inbox<S>,
    views: watch::Receiver<Option<Published<S::View>>>,
    metrics: SharedMetrics<S::Metric>,
    recording: Option<RecordingSlot<S>>,
    events: Option<EventLog<S::Fact>>,
    host: HostBook<S>,
    report: Arc<Mutex<CloseReport>>,
}

impl<S: RuntimeFeature> Engine<S> {
    pub fn builder(initial: S) -> EngineBuilder<S> {
        EngineBuilder::new(Hub::new(initial))
    }
    /// A snapshot alone cannot transfer running futures, subscriptions or leases.
    pub fn from_store(store: Store<S>) -> Result<EngineBuilder<S>, ActorError> {
        if !store.pending().is_empty() || !store.draining().is_empty() || store.check().is_err() {
            return Err(ActorError::StartFailed);
        }
        Ok(EngineBuilder::new(Hub::from_store(store)))
    }
    /// Internal one-shot work. Host requests and notifications use the builder.
    pub fn start<Fut>(
        initial: S,
        mut driver: impl FnMut(S::Work) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, ActorError>
    where
        Fut: Future<Output = S::Reply> + SendOutsideWasm + 'static,
    {
        Self::builder(initial).start(move |_, work, _| {
            let reply = driver(work);
            async move { Ok(reply.await) }
        })
    }
    pub fn record<Fut>(
        initial: S,
        mut driver: impl FnMut(S::Work) -> Fut + SendOutsideWasm + 'static,
        limit: NonZeroUsize,
    ) -> Result<Self, ActorError>
    where
        S: Clone,
        S::Intent: Clone,
        S::Reply: Clone,
        S::Work: Clone,
        S::Metric: Clone,
        Fut: Future<Output = S::Reply> + SendOutsideWasm + 'static,
    {
        Self::builder(initial)
            .record(limit)
            .start(move |_, work, _| {
                let reply = driver(work);
                async move { Ok(reply.await) }
            })
    }
    pub fn inbox(&self) -> Inbox<S> {
        self.inbox.clone()
    }
    pub async fn dispatch(&self, intent: S::Intent) -> ResultOf<S> {
        self.inbox.dispatch(intent).await
    }
    pub fn try_dispatch(
        &self,
        intent: S::Intent,
    ) -> Result<Ticket<S::Fact>, TryDispatchError<S::Intent>> {
        self.inbox.try_dispatch(intent)
    }
    pub async fn complete(&self, task: TaskRef, reply: S::Reply) -> ResultOf<S> {
        self.inbox
            .submit(Input::Receive { id: task.id, reply }, Origin::Host(task))
            .await
    }
    /// Run a small, synchronous adapter projection after publication. The closure
    /// gets the decision (None on Inspect) and the same commit's receipt set.
    /// Never use it for I/O or to call back into this engine.
    pub async fn request<T, F>(
        &self,
        command: Command<S::Intent, S::Reply>,
        read: F,
    ) -> Result<T, ActorError>
    where
        T: SendOutsideWasm + 'static,
        F: FnOnce(Option<Decision<S::Fact>>, Vec<TaskRef>) -> T + SendOutsideWasm + 'static,
    {
        let input = match command {
            Command::Send(_) if self.inbox.closing.load(Ordering::Acquire) => {
                return Err(ActorError::Closed);
            }
            Command::Send(intent) => Some((Input::Send(intent), Origin::Intent)),
            Command::Cleanup(intent) => Some((Input::Send(intent), Origin::Cleanup)),
            Command::Complete(task, reply) => {
                Some((Input::Receive { id: task.id, reply }, Origin::Host(task)))
            }
            Command::Inspect => None,
        }
        .map(|(input, origin)| Dispatch {
            address: self.inbox.address.clone(),
            origin,
            input,
        });
        self.inbox.address.ask(ReadCommit { input, read }).await?
    }
    pub fn pending(&self) -> Pending<S::Work>
    where
        S::Work: Clone,
    {
        self.host.lock().unwrap().pending.clone()
    }
    pub fn disposition(&self, task: TaskRef) -> Disposition {
        self.host.lock().unwrap().disposition(task)
    }
    pub fn unacknowledged(&self) -> Vec<TaskRef> {
        self.host.lock().unwrap().accepted.keys().copied().collect()
    }
    /// Only the host that acquired the decision may acknowledge its handoff.
    pub fn acknowledge(&self, task: TaskRef) -> bool {
        let removed = self.host.lock().unwrap().accepted.remove(&task);
        removed.is_some()
    }
    pub fn snapshot(&self) -> Option<Published<S::View>> {
        self.views.borrow().clone()
    }
    /// Each subscription sees an initial snapshot at its own cursor. A reader
    /// cannot keep the writer alive after the last Engine is dropped.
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
    pub fn facts(&self, after: u64) -> Option<BoxStream<'static, Event<S::Fact>>> {
        self.events.as_ref().map(|log| log.after(after))
    }
    pub fn enable_metrics(&self, enabled: bool) {
        self.metrics.set_enabled(enabled);
    }
    pub fn drain_metrics(&self) -> Batch<S::Metric> {
        self.metrics.drain()
    }
    pub async fn finish_recording(&self) -> Result<Option<Recording<S>>, ActorError> {
        let Some(slot) = &self.recording else {
            return Ok(None);
        };
        self.shutdown().await?;
        Ok(slot.lock().unwrap().take())
    }
    /// Freeze new normal admissions. Host completions and the final sequence
    /// of product-defined cleanup inputs remain available until wait().
    pub fn begin_close(&self) -> CloseHandle {
        self.inbox.closing.store(true, Ordering::Release);
        CloseHandle {
            owner: self.owner.clone(),
            report: self.report.clone(),
        }
    }
    pub async fn cleanup(&self, intent: S::Intent) -> ResultOf<S> {
        self.inbox
            .submit(Input::Send(intent), Origin::Cleanup)
            .await
    }
    pub fn cancel(&self) {
        self.inbox.closing.store(true, Ordering::Release);
        self.owner.cancel();
    }
    pub async fn shutdown(&self) -> Result<(), ActorError> {
        self.cancel();
        self.owner.wait().await
    }
}

#[derive(Clone)]
pub struct CloseHandle {
    owner: ActorOwner,
    report: Arc<Mutex<CloseReport>>,
}
impl CloseHandle {
    /// Once initiated, actor shutdown and cleanup survive cancellation of this
    /// waiter. Each subsequent waiter observes the same terminal report.
    pub async fn wait(&self) -> CloseReport {
        let outcome = self.owner.close().await;
        let mut result = self
            .report
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        result.outcome = outcome;
        result
    }
}
impl<S: RuntimeFeature> Drop for Engine<S> {
    fn drop(&mut self) {
        self.cancel();
    }
}
