//! Single writer execution on rust-runtime. Delivery cursors, ordinary calls,
//! durable host requests and cleanup are deliberately independent.
#[cfg(feature = "host-bridge")]
use super::host::{Book, DEFAULT_PENDING_LOG_CAPACITY, DrainGate, Policy, PublishDisposal};
use super::*;
#[cfg(feature = "runtime-core-recording")]
use crate::recording::{
    DispatchMeta, EndReason, FlightCapture, FlightConfig, FlightError, FlightRecordable,
    FrozenExport, MetadataEvent, RecordingPolicy, RecordingProfile, RecordingStats,
    StrictRecordable, TapeMeta, WireTape,
};
#[cfg(feature = "qa")]
use crate::{Divergence, QaLimits, QaMode, QaTape, runtime::capture::Capture};
use futures_util::{StreamExt, stream};
use rust_runtime::{
    SharedTask,
    actor::{self, Actor, ActorContext, ActorOwner, ActorRef, Handler, Message, TrySendError},
};
use std::{
    collections::BTreeMap,
    sync::{
        OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{oneshot, watch};

/// Acknowledgement of a particular input, not its eventual I/O result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision<F> {
    pub sequence: u64,
    pub admission: Admission,
    pub facts: Vec<F>,
    pub revision: u64,
    #[cfg(feature = "host-bridge")]
    pub pending_revision: u64,
    #[cfg(feature = "host-bridge")]
    pub disposition: Option<Disposition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Published<V> {
    pub revision: u64,
    pub view: V,
}

/// A consistent starting point or reset after a gap. Both streams begin
/// strictly after the snapshot. No polling is needed to register a reader.
pub struct Observation<V, F> {
    pub snapshot: Published<V>,
    #[cfg(feature = "runtime-events")]
    pub event_cursor: u64,
    pub changes: BoxStream<'static, Result<Published<V>, ActorError>>,
    #[cfg(feature = "runtime-events")]
    pub facts: Option<BoxStream<'static, Event<F>>>,
    #[cfg(not(feature = "runtime-events"))]
    _fact: std::marker::PhantomData<fn() -> F>,
}

/// One ordered observation of a commit. No engine lock is held during this
/// callback. Encoding belongs to the adapter, never to the feature.
#[cfg(feature = "host-bridge")]
pub struct Publication<'a, S: RuntimeFeature> {
    pub batch: &'a DispatchBatch<S>,
    pub outstanding: &'a Pending<S::Work>,
    pub pending_changed: bool,
}

/// Redacted observation of a commit safe for sessions with isolated sensitive host work.
/// Never exposes raw inputs, effects, or unredacted host work payloads.
#[cfg(feature = "host-bridge")]
pub struct RedactedPublication<'a, S: RuntimeFeature> {
    pub sequence: u64,
    pub time_ms: u64,
    pub admission: Admission,
    pub facts: &'a [S::Fact],
    pub view: &'a S::View,
    pub revision: u64,
    pub changed: bool,
    pub pending_revision: u64,
    pub pending_changed: bool,
    pub pending: &'a [PendingMeta],
}

/// A one-shot executor cannot correct a malformed reply. These values never
/// include the request, its result or a free-form driver error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriverFailure {
    Invalid(Admission),
    Interrupted(ActorError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DriverFault {
    pub id: TaskId,
    pub failure: DriverFailure,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseReport {
    pub first_failure: Option<DriverFault>,
    pub outcome: Result<(), ActorError>,
    pub cancelled: usize,
    pub draining: usize,
    pub outstanding: usize,
    pub unacknowledged: usize,
}
impl CloseReport {
    pub fn is_clean(&self) -> bool {
        self.outcome.is_ok()
            && self.first_failure.is_none()
            && self.draining == 0
            && self.outstanding == 0
            && self.unacknowledged == 0
    }
}

type ResultOf<S> = Result<Decision<<S as Feature>::Fact>, ActorError>;
#[cfg(feature = "qa")]
type RecordingSlot<S> = Arc<Mutex<Option<Result<QaTape<S>, Divergence>>>>;
#[cfg(feature = "host-bridge")]
type HostBook<S> = Arc<Mutex<Book<<S as Feature>::Work, <S as Feature>::Reply>>>;
#[cfg(feature = "host-bridge")]
type SessionPolicy<S> = Policy<<S as Feature>::Work, <S as Feature>::Reply>;
type ClockRef = Arc<dyn Clock>;
type FailureReply<S> = fn(DriverFault, &<S as Feature>::ExpectedReply) -> <S as Feature>::Reply;

#[cfg(feature = "runtime-core-recording")]
pub(crate) enum ReplayCommitEvent<'a, I, R> {
    Input {
        input: &'a Input<I, R>,
        input_time_ms: u64,
        store_seq: u64,
        admission: Admission,
    },
    #[cfg(feature = "host-bridge")]
    TaskRetired { id: TaskId, store_seq: u64 },
}

#[cfg(feature = "runtime-core-recording")]
trait ReplayCommitListener<S: RuntimeFeature>: SendOutsideWasm {
    fn on_commit(&mut self, event: ReplayCommitEvent<'_, S::Intent, S::Reply>);
}
#[cfg(feature = "runtime-core-recording")]
impl<S: RuntimeFeature, F> ReplayCommitListener<S> for F
where
    F: FnMut(ReplayCommitEvent<'_, S::Intent, S::Reply>) + SendOutsideWasm,
{
    fn on_commit(&mut self, event: ReplayCommitEvent<'_, S::Intent, S::Reply>) {
        self(event);
    }
}
#[cfg(feature = "runtime-core-recording")]
type ReplayCommitHook<S> = Box<dyn ReplayCommitListener<S>>;

#[cfg(feature = "host-bridge")]
trait Observer<S: RuntimeFeature>: SendOutsideWasm {
    fn publish(&mut self, frame: Publication<'_, S>) -> Result<(), ActorError>;
}
#[cfg(feature = "host-bridge")]
impl<S: RuntimeFeature, F> Observer<S> for F
where
    F: FnMut(Publication<'_, S>) -> Result<(), ActorError> + SendOutsideWasm,
{
    fn publish(&mut self, frame: Publication<'_, S>) -> Result<(), ActorError> {
        self(frame)
    }
}

#[cfg(feature = "host-bridge")]
trait RedactedObserver<S: RuntimeFeature>: SendOutsideWasm {
    fn publish(&mut self, frame: RedactedPublication<'_, S>) -> Result<(), ActorError>;
}
#[cfg(feature = "host-bridge")]
impl<S: RuntimeFeature, F> RedactedObserver<S> for F
where
    F: FnMut(RedactedPublication<'_, S>) -> Result<(), ActorError> + SendOutsideWasm,
{
    fn publish(&mut self, frame: RedactedPublication<'_, S>) -> Result<(), ActorError> {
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
    closing: Arc<AtomicBool>,
    hub: Hub<S>,
    jobs: BTreeMap<TaskId, CancellationToken>,
    // An internal future cannot retry a result. Reserve the space needed by
    // its successor handoffs before starting the executor.
    #[cfg(feature = "host-bridge")]
    reservations: BTreeMap<TaskId, usize>,
    driver: Box<dyn Driver<S>>,
    clock: ClockRef,
    epoch: u64,
    metrics: SharedMetrics<S::Metric>,
    views: watch::Sender<Option<Published<S::View>>>,
    #[cfg(feature = "qa")]
    capture: Option<(Capture<S>, RecordingSlot<S>)>,
    #[cfg(feature = "runtime-core-recording")]
    flight: Option<FlightCapture<S>>,
    #[cfg(feature = "runtime-core-recording")]
    replay_commit_hook: Option<ReplayCommitHook<S>>,
    #[cfg(all(feature = "runtime-core-recording", feature = "host-bridge"))]
    r3_restricted: bool,
    #[cfg(feature = "host-bridge")]
    observe: Option<Box<dyn Observer<S>>>,
    #[cfg(feature = "host-bridge")]
    observe_redacted: Option<Box<dyn RedactedObserver<S>>>,
    #[cfg(feature = "runtime-events")]
    events: Option<EventLog<S::Fact>>,
    retain_terminal_view: bool,
    #[cfg(feature = "host-bridge")]
    policy: Option<SessionPolicy<S>>,
    failure_reply: Option<FailureReply<S>>,
    #[cfg(feature = "host-bridge")]
    reserve: fn(&S, &S::Intent) -> usize,
    #[cfg(feature = "host-bridge")]
    followups: fn(&S, &S::Reply) -> usize,
    #[cfg(feature = "host-bridge")]
    private: fn(&S::Work) -> usize,
    #[cfg(feature = "host-bridge")]
    host: HostBook<S>,
    #[cfg(feature = "host-bridge")]
    host_transition_lock: Arc<Mutex<()>>,
    report: Arc<Mutex<CloseReport>>,
}

impl<S: RuntimeFeature> Drop for Writer<S> {
    fn drop(&mut self) {
        for token in self.jobs.values() {
            token.cancel();
        }
        #[cfg(feature = "host-bridge")]
        {
            let (retired_ids, remaining_vault, pending_log) = {
                let mut report = self.report.lock().unwrap_or_else(|e| e.into_inner());
                report.cancelled = self.jobs.len();
                let mut book = self.host.lock().unwrap_or_else(|e| e.into_inner());
                let retired_ids = std::mem::take(&mut book.retire_in_store);
                report.draining = self.hub.draining().len() + book.inflight_claimed_count();
                report.outstanding = book.pending.tasks.len();
                report.unacknowledged = book.accepted.len();
                let remaining_vault = std::mem::take(&mut book.vault);
                let pending_log = book.pending_log.clone();
                (retired_ids, remaining_vault, pending_log)
            };
            // Retire Store tasks and invoke Clock/recording strictly outside report and host locks.
            for id in retired_ids {
                self.hub.retire_task(id);
                #[cfg(feature = "runtime-core-recording")]
                if let Some(flight) = &mut self.flight {
                    let obs = self.epoch.saturating_add(self.clock.now_ms());
                    flight.record_task_retired(self.hub.store(), id, obs);
                }
            }
            pending_log.close();
            drop(remaining_vault);
        }
        #[cfg(not(feature = "host-bridge"))]
        {
            let mut report = self.report.lock().unwrap_or_else(|e| e.into_inner());
            report.cancelled = self.jobs.len();
            report.draining = self.hub.draining().len();
            report.outstanding = 0;
            report.unacknowledged = 0;
        }
        #[cfg(feature = "runtime-core-recording")]
        if let Some(flight) = &mut self.flight {
            let obs = self.epoch.saturating_add(self.clock.now_ms());
            let reason = if self.closing.load(Ordering::Acquire) {
                EndReason::GracefulClose
            } else {
                EndReason::Dropped
            };
            flight.record_session_ended(self.hub.store(), reason, obs);
        }
        if !self.retain_terminal_view {
            self.views.send_replace(None);
        }
        #[cfg(feature = "runtime-events")]
        if let Some(events) = &self.events {
            events.close();
        }
        #[cfg(feature = "qa")]
        if let Some((capture, slot)) = self.capture.take() {
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(capture.finish());
        }
    }
}
impl<S: RuntimeFeature> Actor for Writer<S> {}

/// A request to commit an input and synchronously read its already-published
/// projection before any later commit. Inspect only reads the current projection.
pub enum Command<I, R> {
    Send(I),
    Cleanup(I),
    #[cfg(feature = "host-bridge")]
    Complete(TaskRef, R),
    Inspect,
    #[cfg(not(feature = "host-bridge"))]
    #[doc(hidden)]
    _Reply(std::marker::PhantomData<R>),
}

#[cfg(feature = "host-bridge")]
struct ReadCommit<S: RuntimeFeature, F> {
    input: Option<Dispatch<S>>,
    read: F,
}

#[cfg(feature = "host-bridge")]
impl<S, F, T> Message for ReadCommit<S, F>
where
    S: RuntimeFeature,
    T: SendOutsideWasm + 'static,
    F: FnOnce(Option<Decision<S::Fact>>, Vec<TaskRef>) -> T + SendOutsideWasm + 'static,
{
    type Reply = Result<T, ActorError>;
}

#[cfg(feature = "host-bridge")]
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

#[cfg(not(feature = "host-bridge"))]
struct InspectTurn<F>(F);

#[cfg(not(feature = "host-bridge"))]
impl<F, T> Message for InspectTurn<F>
where
    T: SendOutsideWasm + 'static,
    F: FnOnce() -> T + SendOutsideWasm + 'static,
{
    type Reply = T;
}

#[cfg(not(feature = "host-bridge"))]
impl<S, F, T> Handler<InspectTurn<F>> for Writer<S>
where
    S: RuntimeFeature,
    T: SendOutsideWasm + 'static,
    F: FnOnce() -> T + SendOutsideWasm + 'static,
{
    type Future<'a> = std::future::Ready<T>;
    fn handle(&mut self, msg: InspectTurn<F>, _: ActorContext) -> Self::Future<'_> {
        std::future::ready((msg.0)())
    }
}

enum Origin {
    Intent,
    Cleanup,
    #[cfg(feature = "host-bridge")]
    Host {
        task: TaskRef,
        auto_ack: bool,
    },
    Driver,
}
struct Dispatch<S: RuntimeFeature> {
    address: ActorRef<Writer<S>>,
    origin: Origin,
    input: Input<S::Intent, S::Reply>,
    #[cfg(feature = "runtime-core-recording")]
    meta: Option<DispatchMeta>,
}
impl<S: RuntimeFeature> Message for Dispatch<S> {
    type Reply = ResultOf<S>;
}

struct Finished<S: RuntimeFeature> {
    address: ActorRef<Writer<S>>,
    id: TaskId,
    result: Result<S::Reply, ActorError>,
}
impl<S: RuntimeFeature> Message for Finished<S> {
    type Reply = ();
}

impl<S: RuntimeFeature> Handler<Finished<S>> for Writer<S> {
    type Future<'a> = std::future::Ready<()>;
    fn handle(&mut self, msg: Finished<S>, ctx: ActorContext) -> Self::Future<'_> {
        if let Err(error) = self.finish_driver(msg, &ctx) {
            ctx.fail(error);
        }
        std::future::ready(())
    }
}

struct Submit<S: RuntimeFeature> {
    address: ActorRef<Writer<S>>,
    intent: S::Intent,
    result: oneshot::Sender<ResultOf<S>>,
    #[cfg(feature = "runtime-core-recording")]
    meta: Option<DispatchMeta>,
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
                #[cfg(feature = "runtime-core-recording")]
                meta: msg.meta,
            },
            &ctx,
        );
        let _ = msg.result.send(result);
        std::future::ready(())
    }
}

#[cfg(feature = "runtime-core-recording")]
struct FlightStatsMsg;
#[cfg(feature = "runtime-core-recording")]
impl Message for FlightStatsMsg {
    type Reply = Option<RecordingStats>;
}
#[cfg(feature = "runtime-core-recording")]
impl<S: RuntimeFeature> Handler<FlightStatsMsg> for Writer<S> {
    type Future<'a> = std::future::Ready<Option<RecordingStats>>;
    fn handle(&mut self, _: FlightStatsMsg, _: ActorContext) -> Self::Future<'_> {
        std::future::ready(self.flight.as_ref().map(FlightCapture::stats))
    }
}

#[cfg(feature = "runtime-core-recording")]
struct FlightMarkCheckpointMsg;
#[cfg(feature = "runtime-core-recording")]
impl Message for FlightMarkCheckpointMsg {
    type Reply = Result<u64, FlightError>;
}
#[cfg(feature = "runtime-core-recording")]
impl<S: RuntimeFeature> Handler<FlightMarkCheckpointMsg> for Writer<S> {
    type Future<'a> = std::future::Ready<Result<u64, FlightError>>;
    fn handle(&mut self, _: FlightMarkCheckpointMsg, _: ActorContext) -> Self::Future<'_> {
        let res = match &mut self.flight {
            Some(flight) => flight.mark_checkpoint(self.hub.store()),
            None => Err(FlightError::Disabled),
        };
        std::future::ready(res)
    }
}

#[cfg(feature = "runtime-core-recording")]
struct FlightFreezeMsg {
    anchor_id: Option<u64>,
    meta: TapeMeta,
}
#[cfg(feature = "runtime-core-recording")]
impl Message for FlightFreezeMsg {
    type Reply = Result<FrozenExport, FlightError>;
}
#[cfg(feature = "runtime-core-recording")]
impl<S: RuntimeFeature> Handler<FlightFreezeMsg> for Writer<S> {
    type Future<'a> = std::future::Ready<Result<FrozenExport, FlightError>>;
    fn handle(&mut self, msg: FlightFreezeMsg, _: ActorContext) -> Self::Future<'_> {
        let res = match &self.flight {
            Some(flight) => flight.freeze(self.hub.store(), msg.anchor_id, msg.meta),
            None => Err(FlightError::Disabled),
        };
        std::future::ready(res)
    }
}

#[cfg(feature = "runtime-core-recording")]
struct FlightClearMsg;
#[cfg(feature = "runtime-core-recording")]
impl Message for FlightClearMsg {
    type Reply = Result<(), FlightError>;
}
#[cfg(feature = "runtime-core-recording")]
impl<S: RuntimeFeature> Handler<FlightClearMsg> for Writer<S> {
    type Future<'a> = std::future::Ready<Result<(), FlightError>>;
    fn handle(&mut self, _: FlightClearMsg, _: ActorContext) -> Self::Future<'_> {
        let res = match &mut self.flight {
            Some(flight) => flight.clear(self.hub.store()),
            None => Ok(()),
        };
        std::future::ready(res)
    }
}

#[cfg(feature = "runtime-core-recording")]
struct FlightRevokeMsg;
#[cfg(feature = "runtime-core-recording")]
impl Message for FlightRevokeMsg {
    type Reply = ();
}
#[cfg(feature = "runtime-core-recording")]
impl<S: RuntimeFeature> Handler<FlightRevokeMsg> for Writer<S> {
    type Future<'a> = std::future::Ready<()>;
    fn handle(&mut self, _: FlightRevokeMsg, _: ActorContext) -> Self::Future<'_> {
        if let Some(mut flight) = self.flight.take() {
            flight.revoke();
        }
        std::future::ready(())
    }
}

#[cfg(feature = "runtime-core-recording")]
struct FlightEnableMsg {
    policy: RecordingPolicy,
    profile: RecordingProfile,
    config: FlightConfig,
    session_instance_id: u64,
}
#[cfg(feature = "runtime-core-recording")]
impl Message for FlightEnableMsg {
    type Reply = Result<(), FlightError>;
}
#[cfg(feature = "runtime-core-recording")]
impl<S: RuntimeFeature + FlightRecordable> Handler<FlightEnableMsg> for Writer<S> {
    type Future<'a> = std::future::Ready<Result<(), FlightError>>;
    fn handle(&mut self, msg: FlightEnableMsg, _: ActorContext) -> Self::Future<'_> {
        #[cfg(feature = "host-bridge")]
        if msg.policy == RecordingPolicy::Replayable && self.r3_restricted {
            return std::future::ready(Err(FlightError::PolicyRejected(
                "replayable recording is forbidden on R3 sensitive or classified sessions",
            )));
        }
        if let Some(mut previous) = self.flight.take() {
            previous.revoke();
        }
        let res = match msg.policy {
            RecordingPolicy::Disabled => Ok(()),
            RecordingPolicy::MetadataOnly => {
                self.flight = Some(FlightCapture::new_metadata(
                    &msg.config,
                    msg.session_instance_id,
                ));
                Ok(())
            }
            RecordingPolicy::Replayable => FlightCapture::new_replayable(
                self.hub.store(),
                msg.profile,
                msg.config,
                msg.session_instance_id,
            )
            .map(|capture| {
                self.flight = Some(capture);
            }),
        };
        std::future::ready(res)
    }
}

#[cfg(feature = "runtime-core-recording")]
struct FlightExportMetadataMsg;
#[cfg(feature = "runtime-core-recording")]
impl Message for FlightExportMetadataMsg {
    type Reply = Vec<MetadataEvent>;
}
#[cfg(feature = "runtime-core-recording")]
impl<S: RuntimeFeature> Handler<FlightExportMetadataMsg> for Writer<S> {
    type Future<'a> = std::future::Ready<Vec<MetadataEvent>>;
    fn handle(&mut self, _: FlightExportMetadataMsg, _: ActorContext) -> Self::Future<'_> {
        std::future::ready(
            self.flight
                .as_ref()
                .map(FlightCapture::export_metadata)
                .unwrap_or_default(),
        )
    }
}

impl<S: RuntimeFeature> Writer<S> {
    fn finish_driver(&mut self, msg: Finished<S>, ctx: &ActorContext) -> Result<(), ActorError> {
        let id = msg.id;
        self.jobs.remove(&id);
        let dispatch = |reply| Dispatch {
            address: msg.address.clone(),
            origin: Origin::Driver,
            input: Input::Receive { id, reply },
            #[cfg(feature = "runtime-core-recording")]
            meta: Some(DispatchMeta::driver_reply()),
        };
        let failure = match msg.result {
            Ok(reply) => match self.apply(dispatch(reply), ctx)?.admission {
                Admission::Applied | Admission::Stale => return Ok(()),
                // Clock rejection precedes stale detection in Store. This is a
                // late observation, never an orphaned one-shot invocation.
                _ if !self.hub.pending().contains(&id) => return Ok(()),
                other => DriverFailure::Invalid(other),
            },
            Err(_) if !self.hub.pending().contains(&id) => return Ok(()),
            Err(error) => DriverFailure::Interrupted(error),
        };
        let fault = DriverFault { id, failure };
        self.report
            .lock()
            .unwrap()
            .first_failure
            .get_or_insert(fault);
        if let (Some(recover), Some(expected)) = (self.failure_reply, self.hub.store().expected(id))
        {
            let reply = recover(fault, expected);
            if self.apply(dispatch(reply), ctx)?.admission == Admission::Applied {
                return Ok(());
            }
        }
        // No execution source remains. Never leave this writer accepting
        // more business while a task has no possible terminal input.
        Err(match failure {
            DriverFailure::Invalid(_) => ActorError::ExecutorStopped,
            DriverFailure::Interrupted(error) => error,
        })
    }

    fn commit(&mut self, msg: Dispatch<S>, ctx: &ActorContext) -> ResultOf<S> {
        // A sender can have waited for capacity since its first open check.
        // Linearize admission at the single writer. Rejection here is local:
        // the session must remain alive for cleanup and handoff acknowledgements.
        if matches!(msg.origin, Origin::Intent) && self.closing.load(Ordering::Acquire) {
            return Err(ActorError::Closed);
        }
        let result = self.apply(msg, ctx);
        if let Err(error) = result {
            ctx.fail(error);
        }
        result
    }

    fn apply(&mut self, msg: Dispatch<S>, ctx: &ActorContext) -> ResultOf<S> {
        let permit = self.metrics.permit();
        #[cfg(feature = "host-bridge")]
        let reject = |busy: bool| {
            if let Some(permit) = &permit {
                self.metrics.count(permit, |stats| {
                    stats.rejected = stats.rejected.saturating_add(1);
                    if busy {
                        stats.queue_full = stats.queue_full.saturating_add(1);
                    }
                });
            }
        };
        #[cfg(feature = "host-bridge")]
        let transition_guard = self.policy.as_ref().map(|_| {
            self.host_transition_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner())
        });
        #[cfg(feature = "host-bridge")]
        if self.policy.is_some() {
            let retired_ids = {
                let mut book = self.host.lock().unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut book.retire_in_store)
            };
            for id in retired_ids {
                self.hub.retire_task(id);
                self.reservations.remove(&id);
                #[cfg(feature = "runtime-core-recording")]
                {
                    if let Some(flight) = &mut self.flight {
                        let obs = self.epoch.saturating_add(self.clock.now_ms());
                        flight.record_task_retired(self.hub.store(), id, obs);
                    }
                    if let Some(hook) = &mut self.replay_commit_hook {
                        hook.on_commit(ReplayCommitEvent::TaskRetired {
                            id,
                            store_seq: self.hub.store().sequence(),
                        });
                    }
                }
            }
        }
        #[cfg(feature = "runtime-core-recording")]
        let flight_meta = msg.meta.unwrap_or_else(|| match &msg.origin {
            Origin::Intent => DispatchMeta::default(),
            Origin::Cleanup => DispatchMeta::lifecycle(),
            #[cfg(feature = "host-bridge")]
            Origin::Host { .. } => DispatchMeta::driver_reply(),
            Origin::Driver => DispatchMeta::driver_reply(),
        });
        #[cfg(feature = "host-bridge")]
        let host_ref = match (&msg.input, msg.origin) {
            (Input::Receive { reply, .. }, Origin::Host { task, auto_ack }) => {
                let (disposition, revision) = self
                    .policy
                    .as_ref()
                    .map_or((Disposition::WrongSource, 0), |policy| {
                        Book::inspect(&self.host, task, reply, policy, auto_ack)
                    });
                if disposition != Disposition::Outstanding {
                    drop(transition_guard);
                    reject(disposition == Disposition::Busy);
                    let admission = match disposition {
                        Disposition::Duplicate | Disposition::Retired => Admission::Stale,
                        _ => Admission::InvalidReply,
                    };
                    return Ok(Decision {
                        sequence: self.hub.store().sequence(),
                        admission,
                        facts: Vec::new(),
                        revision: self.hub.revision(),
                        pending_revision: revision,
                        disposition: Some(disposition),
                    });
                }
                Some((task, auto_ack))
            }
            _ => None,
        };
        #[cfg(feature = "host-bridge")]
        if let Some(policy) = &self.policy {
            let slots = match &msg.input {
                Input::Send(intent) => (self.reserve)(self.hub.state(), intent),
                Input::Receive { id, reply } if host_ref.is_some() => {
                    // An invalid correction must report its credential error
                    // even when no space remains for a valid continuation.
                    if self
                        .hub
                        .store()
                        .expected(*id)
                        .is_some_and(|key| self.hub.state().accepts(*id, key, reply))
                    {
                        (self.followups)(self.hub.state(), reply)
                    } else {
                        0
                    }
                }
                Input::Receive { .. } => 0,
            };
            let reserved = self.reservations.values().copied().sum::<usize>();
            let book = self.host.lock().unwrap();
            let used = book.used_slots() + reserved;
            if slots > policy.capacity.saturating_sub(used) {
                let pending_revision = book.pending.revision;
                drop(book);
                drop(transition_guard);
                reject(true);
                return Ok(Decision {
                    sequence: self.hub.store().sequence(),
                    admission: Admission::Busy,
                    facts: Vec::new(),
                    revision: self.hub.revision(),
                    pending_revision,
                    disposition: Some(Disposition::Busy),
                });
            }
        }
        let now = self.epoch.saturating_add(self.clock.now_ms());
        #[cfg(feature = "runtime-core-recording")]
        let pre_step_store_time = self.hub.store().time_ms();
        let collect = permit.is_some();
        #[cfg(feature = "qa")]
        let collect = self
            .capture
            .as_mut()
            .is_some_and(|(capture, _)| capture.prepare(self.hub.store(), now, &msg.input))
            || collect;
        self.hub.enable_metrics(collect);
        let mut batch = self.hub.apply(msg.input, now);
        let admission = batch.step.admission;
        #[cfg(feature = "host-bridge")]
        let (pending, pending_changed, pending_meta, had_sensitive) = {
            let mut pending = Pending::default();
            let mut pending_changed = false;
            let mut pending_meta: Vec<PendingMeta> = Vec::new();
            let mut disposal: Option<PublishDisposal<S::Work, S::Reply>> = None;
            let mut had_sensitive = false;
            if let Some(policy) = &self.policy {
                if admission == Admission::Applied {
                    if let Input::Receive { id, .. } = &batch.input {
                        self.reservations.remove(id);
                    }
                    for effect in &batch.step.effects {
                        match effect {
                            Effect::Cancel { id } => {
                                self.reservations.remove(id);
                            }
                            Effect::Run { id, work }
                                if self.hub.pending().contains(id)
                                    && (policy.generation)(work).is_none() =>
                            {
                                let slots = (self.private)(work);
                                if slots != 0 {
                                    self.reservations.insert(*id, slots);
                                }
                            }
                            _ => {}
                        }
                    }
                }
                let reserved = self
                    .reservations
                    .values()
                    .copied()
                    .fold(0usize, usize::saturating_add);
                let input_reply = match &batch.input {
                    Input::Receive { reply, .. } => Some(reply),
                    Input::Send(_) => None,
                };
                let allow_sensitive = self.observe.is_none();
                let capture_meta = self.observe_redacted.is_some();
                let published = Book::publish(
                    &self.host,
                    admission,
                    input_reply,
                    &mut batch.step.effects,
                    policy,
                    &self.hub,
                    host_ref,
                    reserved,
                    allow_sensitive,
                    capture_meta,
                );
                let outcome = match published {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        drop(transition_guard);
                        return Err(error);
                    }
                };
                pending_changed = outcome.pending_changed;
                had_sensitive = outcome.had_sensitive;
                pending_meta = outcome.pending_meta;
                pending.revision = outcome.pending.revision;
                disposal = Some(outcome.disposal);
                if self.observe.is_some() {
                    pending = outcome.pending.materialize(policy.copy);
                }
            }
            // Release host transition serialization BEFORE running disposal drops,
            // notifications, publication callbacks, or event-log fan-out.
            drop(transition_guard);
            if let Some(disposal) = disposal {
                disposal.finish();
            }
            (pending, pending_changed, pending_meta, had_sensitive)
        };
        #[cfg(feature = "qa")]
        if let Some((capture, _)) = &mut self.capture {
            capture.append(self.hub.store(), &batch);
        }
        #[cfg(feature = "runtime-core-recording")]
        if let Some(flight) = &mut self.flight {
            flight.record_input(
                self.hub.store(),
                pre_step_store_time,
                now,
                now,
                &batch.input,
                &batch.step,
                &batch.view,
                batch.metrics.len(),
                &flight_meta,
            );
        }
        #[cfg(feature = "runtime-core-recording")]
        if let Some(hook) = &mut self.replay_commit_hook {
            hook.on_commit(ReplayCommitEvent::Input {
                input: &batch.input,
                input_time_ms: now,
                store_seq: batch.step.seq,
                admission,
            });
        }
        #[cfg(feature = "tracing")]
        if tracing::enabled!(target: "rust_state::breadcrumb", tracing::Level::DEBUG) {
            let mut runs = 0usize;
            let mut cancels = 0usize;
            for eff in &batch.step.effects {
                match eff {
                    Effect::Run { .. } => runs += 1,
                    Effect::Cancel { .. } => cancels += 1,
                    Effect::Notify { .. } => {}
                }
            }
            tracing::debug!(
                target: "rust_state::breadcrumb",
                schema = S::SCHEMA,
                seq = batch.step.seq,
                admission = ?admission,
                runs,
                cancels,
                facts = batch.step.facts.len(),
                pending = self.hub.pending().len(),
                draining = self.hub.draining().len(),
                "transition"
            );
        }
        if let Some(permit) = permit {
            let withdrawn = batch
                .step
                .effects
                .iter()
                .filter(|e| matches!(e, Effect::Cancel { .. }))
                .count() as u64;
            let draining = self.hub.draining().len();
            if admission != Admission::Applied || withdrawn != 0 || draining != 0 {
                self.metrics.count(&permit, |stats| {
                    stats.rejected = stats
                        .rejected
                        .saturating_add(u64::from(admission != Admission::Applied));
                    stats.withdrawn = stats.withdrawn.saturating_add(withdrawn);
                    stats.peak_draining = stats.peak_draining.max(draining);
                });
            }
            self.metrics
                .commit(permit, std::mem::take(&mut batch.metrics));
        }

        if batch.changed {
            self.views.send_replace(Some(Published {
                revision: batch.revision,
                view: batch.view.clone(),
            }));
        }
        #[cfg(feature = "host-bridge")]
        if let Some(callback) = &mut self.observe {
            if had_sensitive {
                return Err(ActorError::ExecutorStopped);
            }
            callback.publish(Publication {
                batch: &batch,
                outstanding: &pending,
                pending_changed,
            })?;
        }
        // Destructure `batch` and drop `input` immediately so sensitive input payloads
        // cannot linger across redacted observation or effect spawning.
        #[cfg(feature = "host-bridge")]
        let DispatchBatch {
            input,
            step,
            view,
            revision,
            changed,
            ..
        } = batch;
        #[cfg(not(feature = "host-bridge"))]
        let DispatchBatch {
            input,
            step,
            revision,
            ..
        } = batch;
        drop(input);
        #[cfg(feature = "host-bridge")]
        if let Some(callback) = &mut self.observe_redacted {
            callback.publish(RedactedPublication {
                sequence: step.seq,
                time_ms: step.time_ms,
                admission,
                facts: &step.facts,
                view: &view,
                revision,
                changed,
                pending_revision: pending.revision,
                pending_changed,
                pending: &pending_meta,
            })?;
        }
        #[cfg(feature = "runtime-events")]
        if let Some(log) = &self.events {
            for fact in &step.facts {
                log.push(fact.clone());
            }
        }
        #[cfg(feature = "host-bridge")]
        let disposition = if host_ref.is_some() {
            if admission == Admission::Applied {
                Some(Disposition::Accepted)
            } else {
                Some(Disposition::Rejected(admission))
            }
        } else {
            None
        };
        let mut registration_closed = false;
        for effect in step.effects {
            match effect {
                Effect::Cancel { id } => {
                    if let Some(token) = self.jobs.remove(&id) {
                        token.cancel();
                    }
                }
                Effect::Notify { .. } => {} // delivered to the observer in batch order
                Effect::Run { id, work } => {
                    #[cfg(feature = "host-bridge")]
                    let handled_by_host = self
                        .policy
                        .as_ref()
                        .is_some_and(|policy| (policy.generation)(&work).is_some());
                    #[cfg(not(feature = "host-bridge"))]
                    let handled_by_host = false;
                    if !self.hub.pending().contains(&id) || handled_by_host {
                        continue;
                    }
                    let token = CancellationToken::new();
                    if registration_closed {
                        // Registration is terminal. Account for the rest of
                        // this batch without constructing more driver futures.
                        token.cancel();
                        self.jobs.insert(id, token);
                        continue;
                    }
                    let cancel = token.clone();
                    let address = msg.address.clone();
                    let mut future = self.driver.run(id, work, token.clone());
                    match ctx.spawn(move |managed| async move {
                        let reply = tokio::select! {biased;
                            _=managed.cancelled()=>{token.cancel();return Ok(());},
                            _=token.cancelled()=>return Ok(()),
                            reply=&mut future=>reply,
                        };
                        managed
                            .send(
                                &address,
                                Finished {
                                    address: address.clone(),
                                    id,
                                    result: reply,
                                },
                            )
                            .await
                    }) {
                        Ok(()) => {
                            self.jobs.insert(id, cancel);
                        }
                        Err(ActorError::Closed) if self.closing.load(Ordering::Acquire) => {
                            // Shutdown reached the actor after publication but before
                            // registration. The actor cancels the caller at delivery.
                            // Retain this token for the same accounting as a running job.
                            registration_closed = true;
                            cancel.cancel();
                            self.jobs.insert(id, cancel);
                        }
                        Err(error) => {
                            let fault = DriverFault {
                                id,
                                failure: DriverFailure::Interrupted(error),
                            };
                            self.report
                                .lock()
                                .unwrap()
                                .first_failure
                                .get_or_insert(fault);
                            return Err(error);
                        }
                    }
                }
            }
        }
        Ok(Decision {
            sequence: step.seq,
            admission,
            facts: step.facts,
            revision,
            #[cfg(feature = "host-bridge")]
            pending_revision: pending.revision,
            #[cfg(feature = "host-bridge")]
            disposition,
        })
    }
}

pub struct EngineBuilder<S: RuntimeFeature> {
    hub: Hub<S>,
    capacity: usize,
    clock: ClockRef,
    #[cfg(feature = "host-bridge")]
    policy: Option<SessionPolicy<S>>,
    #[cfg(feature = "host-bridge")]
    classify: fn(&S::Work) -> WorkClassification,
    #[cfg(feature = "host-bridge")]
    has_custom_classifier: bool,
    #[cfg(feature = "host-bridge")]
    sensitive: Option<fn(&S::Work) -> bool>,
    #[cfg(feature = "host-bridge")]
    claim_authority: Option<ClaimAuthority>,
    #[cfg(feature = "host-bridge")]
    pending_log_capacity: NonZeroUsize,
    failure_reply: Option<FailureReply<S>>,
    #[cfg(feature = "host-bridge")]
    reserve: fn(&S, &S::Intent) -> usize,
    #[cfg(feature = "host-bridge")]
    followups: fn(&S, &S::Reply) -> usize,
    #[cfg(feature = "host-bridge")]
    private: fn(&S::Work) -> usize,
    #[cfg(feature = "host-bridge")]
    observer: Option<Box<dyn Observer<S>>>,
    #[cfg(feature = "host-bridge")]
    redacted_observer: Option<Box<dyn RedactedObserver<S>>>,
    #[cfg(feature = "qa")]
    capture: Option<Capture<S>>,
    #[cfg(feature = "runtime-core-recording")]
    flight: Option<FlightCapture<S>>,
    #[cfg(feature = "runtime-core-recording")]
    replay_commit_hook: Option<ReplayCommitHook<S>>,
    #[cfg(feature = "runtime-events")]
    events: Option<EventLog<S::Fact>>,
    retain_terminal_view: bool,
}
impl<S: RuntimeFeature> EngineBuilder<S> {
    fn new(hub: Hub<S>) -> Self {
        Self {
            hub,
            capacity: 32,
            clock: Arc::new(MonotonicClock::default()),
            #[cfg(feature = "host-bridge")]
            policy: None,
            #[cfg(feature = "host-bridge")]
            classify: |_| WorkClassification::default(),
            #[cfg(feature = "host-bridge")]
            has_custom_classifier: false,
            #[cfg(feature = "host-bridge")]
            sensitive: None,
            #[cfg(feature = "host-bridge")]
            claim_authority: None,
            #[cfg(feature = "host-bridge")]
            pending_log_capacity: NonZeroUsize::new(DEFAULT_PENDING_LOG_CAPACITY).unwrap(),
            failure_reply: None,
            #[cfg(feature = "host-bridge")]
            reserve: |_, _| 1,
            #[cfg(feature = "host-bridge")]
            followups: |_, _| 0,
            #[cfg(feature = "host-bridge")]
            private: |_| 0,
            #[cfg(feature = "host-bridge")]
            observer: None,
            #[cfg(feature = "host-bridge")]
            redacted_observer: None,
            #[cfg(feature = "qa")]
            capture: None,
            #[cfg(feature = "runtime-core-recording")]
            flight: None,
            #[cfg(feature = "runtime-core-recording")]
            replay_commit_hook: None,
            #[cfg(feature = "runtime-events")]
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
    #[cfg(feature = "runtime-events")]
    pub fn events(mut self, capacity: NonZeroUsize) -> Self {
        self.events = Some(EventLog::new(capacity));
        self
    }
    #[cfg(feature = "host-bridge")]
    pub fn observe(
        mut self,
        observer: impl FnMut(Publication<'_, S>) -> Result<(), ActorError> + SendOutsideWasm + 'static,
    ) -> Self {
        self.observer = Some(Box::new(observer));
        self
    }

    /// Observe commits through a redacted projection that never exposes raw inputs,
    /// effects, or sensitive host work payloads. Use this instead of [`Self::observe`]
    /// on sessions with isolated sensitive work or a [`ClaimAuthority`].
    #[cfg(feature = "host-bridge")]
    pub fn observe_redacted(
        mut self,
        observer: impl FnMut(RedactedPublication<'_, S>) -> Result<(), ActorError>
        + SendOutsideWasm
        + 'static,
    ) -> Self {
        self.redacted_observer = Some(Box::new(observer));
        self
    }
    /// Map an executor failure to one independent, typed terminal reply.
    /// Without a mapper, or if that reply also violates the credential, the
    /// writer stops and exposes the first protocol fault in its close report.
    /// Corrections submitted by an external owner never take this path.
    pub fn on_driver_failure(mut self, reply: FailureReply<S>) -> Self {
        self.failure_reply = Some(reply);
        self
    }

    /// Reserve host handoffs before reducing any intent. A single-slot
    /// producer needs no custom rule. Fan-out producers supply a conservative
    /// upper bound for new host work and any new private reservations.
    /// Return zero for pure retirement, even when the registry is full.
    #[cfg(feature = "host-bridge")]
    pub fn reserve_host(mut self, reserve: fn(&S, &S::Intent) -> usize) -> Self {
        self.reserve = reserve;
        self
    }
    /// Reserve additional handoffs produced by a host reply and by a
    /// one-shot private job, respectively. The former can return Busy without
    /// consuming the task. The latter holds its budget until completion or
    /// withdrawal. Counts include nested private reservations. Do not count
    /// the reply's own receipt: it takes over its pending slot.
    ///
    /// Charge the initial intent for enough headroom to make the first
    /// handoff possible. Budget violations by an adapter stop the writer
    /// before publishing any part of an over-capacity batch.
    #[cfg(feature = "host-bridge")]
    pub fn reserve_followups(
        mut self,
        reply: fn(&S, &S::Reply) -> usize,
        private: fn(&S::Work) -> usize,
    ) -> Self {
        self.followups = reply;
        self.private = private;
        self
    }

    /// Select only work assigned to the host. Return its owning generation.
    /// Receipt capacity is a hard bound. At capacity, ack existing receipts
    /// before retrying completion; no existing receipt is evicted.
    #[cfg(feature = "host-bridge")]
    pub fn external(
        mut self,
        session: u64,
        select: fn(&S::Work) -> Option<u64>,
        capacity: NonZeroUsize,
    ) -> Self
    where
        S::Work: Clone + SyncOutsideWasm,
        S::Reply: Clone + PartialEq + SyncOutsideWasm,
    {
        self.policy = Some(Policy {
            session,
            generation: select,
            classify: self.classify,
            sensitive: self.sensitive,
            keep_work: |work| Arc::new(work.clone()),
            copy: Clone::clone,
            keep_reply: |reply| Arc::new(reply.clone()),
            same: PartialEq::eq,
            capacity: capacity.get(),
        });
        self
    }

    /// Classify host work items into redacted metadata, sensitivity isolation,
    /// privilege requirements, and two-phase lease acknowledgement rules.
    #[cfg(feature = "host-bridge")]
    pub fn classify_host_work(mut self, classify: fn(&S::Work) -> WorkClassification) -> Self {
        self.classify = classify;
        self.has_custom_classifier = true;
        if let Some(policy) = &mut self.policy {
            policy.classify = classify;
        }
        self
    }

    /// Mark matching host work items as sensitive so their payloads are isolated in
    /// the private vault and only retrievable strictly once via authorized [`Engine::claim`].
    #[cfg(feature = "host-bridge")]
    pub fn sensitive_host_work(mut self, is_sensitive: fn(&S::Work) -> bool) -> Self {
        self.sensitive = Some(is_sensitive);
        if let Some(policy) = &mut self.policy {
            policy.sensitive = Some(is_sensitive);
        }
        self
    }

    /// Bind an unforgeable [`ClaimAuthority`] governing authorized one-time payload claims.
    #[cfg(feature = "host-bridge")]
    pub fn claim_authority(mut self, authority: ClaimAuthority) -> Self {
        self.claim_authority = Some(authority);
        self
    }

    /// Configure the bounded capacity of the redacted [`Engine::pending_updates`] log.
    #[cfg(feature = "host-bridge")]
    pub fn pending_log(mut self, capacity: NonZeroUsize) -> Self {
        self.pending_log_capacity = capacity;
        self
    }
    /// Capture synthetic dispatches, including host completions, under both
    /// budgets. Reject an oversize initial checkpoint before starting a writer.
    #[cfg(feature = "qa")]
    pub fn record(mut self, mode: QaMode, limits: QaLimits) -> Result<Self, Divergence>
    where
        S: Recordable,
    {
        self.capture = Some(Capture::new(self.hub.store(), mode, limits)?);
        Ok(self)
    }

    /// Configure unified `RST4` flight recording with explicit [`RecordingPolicy`]
    /// and [`RecordingProfile`] (`Flight` or `Diagnostic`).
    ///
    /// Starting an [`Engine`] with `RecordingPolicy::Replayable` alongside any R3
    /// sensitive host-work vault, [`ClaimAuthority`], or custom classifier is
    /// unconditionally rejected by [`Self::start`]. Use `MetadataOnly` for R3 sessions.
    #[cfg(feature = "runtime-core-recording")]
    pub fn flight_recording(
        mut self,
        policy: RecordingPolicy,
        profile: RecordingProfile,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<Self, FlightError>
    where
        S: FlightRecordable,
    {
        match policy {
            RecordingPolicy::Disabled => {
                self.flight = None;
            }
            RecordingPolicy::MetadataOnly => {
                self.flight = Some(FlightCapture::new_metadata(&config, session_instance_id));
            }
            RecordingPolicy::Replayable => {
                self.flight = Some(FlightCapture::new_replayable(
                    self.hub.store(),
                    profile,
                    config,
                    session_instance_id,
                )?);
            }
        }
        Ok(self)
    }

    /// Configure unified `RST4` recording under [`RecordingProfile::QaStrict`] with
    /// layered per-step component witnesses.
    #[cfg(feature = "runtime-core-recording")]
    pub fn flight_recording_strict(
        mut self,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<Self, FlightError>
    where
        S: StrictRecordable,
    {
        self.flight = Some(FlightCapture::new_strict(
            self.hub.store(),
            config,
            session_instance_id,
        )?);
        Ok(self)
    }

    /// Configure [`RecordingPolicy::MetadataOnly`] recording without requiring
    /// `Serialize` on `S` or its inputs/replies. Safe for R3 sensitive sessions.
    #[cfg(feature = "runtime-core-recording")]
    pub fn metadata_recording(mut self, config: FlightConfig, session_instance_id: u64) -> Self {
        self.flight = Some(FlightCapture::new_metadata(&config, session_instance_id));
        self
    }

    #[cfg(feature = "runtime-core-recording")]
    pub(crate) fn on_replay_commit(
        mut self,
        hook: impl FnMut(ReplayCommitEvent<'_, S::Intent, S::Reply>) + SendOutsideWasm + 'static,
    ) -> Self {
        self.replay_commit_hook = Some(Box::new(hook));
        self
    }

    pub fn start<Fut>(
        self,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Engine<S>, ActorError>
    where
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        #[cfg(feature = "host-bridge")]
        #[allow(unused_variables)]
        let vault_configured = {
            // Reject configurations where raw inputs/effects could bypass sensitive vault isolation.
            let vault_configured = self.sensitive.is_some() || self.claim_authority.is_some();
            if self.observer.is_some() && vault_configured {
                return Err(ActorError::StartFailed);
            }
            #[cfg(feature = "qa")]
            if self.capture.is_some() && (vault_configured || self.has_custom_classifier) {
                return Err(ActorError::StartFailed);
            }
            #[cfg(feature = "runtime-core-recording")]
            if self
                .flight
                .as_ref()
                .is_some_and(FlightCapture::is_replayable)
                && (vault_configured || self.has_custom_classifier)
            {
                return Err(ActorError::StartFailed);
            }
            vault_configured
        };

        let (tx, views) = watch::channel(Some(Published {
            revision: self.hub.revision(),
            view: self.hub.view().clone(),
        }));
        let metrics = SharedMetrics::default();
        #[cfg(feature = "qa")]
        let capture = self.capture.map(|capture| (capture, Arc::default()));
        #[cfg(feature = "qa")]
        let recording = capture
            .as_ref()
            .map(|(_, slot): &(_, RecordingSlot<S>)| slot.clone());
        #[cfg(feature = "host-bridge")]
        let (host, host_transition_lock, drain_gate) = {
            let book = Book::new(
                self.policy.as_ref().map(|policy| policy.session),
                self.claim_authority,
                self.policy.as_ref().map(|policy| policy.copy),
                self.pending_log_capacity,
            );
            let drain_gate = Arc::clone(&book.drain_gate);
            let host: HostBook<S> = Arc::new(Mutex::new(book));
            let host_transition_lock = Arc::new(Mutex::new(()));
            (host, host_transition_lock, drain_gate)
        };
        let report = Arc::new(Mutex::new(CloseReport {
            outcome: Ok(()),
            first_failure: None,
            cancelled: 0,
            draining: 0,
            outstanding: 0,
            unacknowledged: 0,
        }));
        let closing = Arc::<AtomicBool>::default();
        let writer = Writer {
            closing: closing.clone(),
            epoch: self.hub.store().time_ms(),
            hub: self.hub,
            jobs: BTreeMap::new(),
            driver: Box::new(driver),
            clock: self.clock,
            metrics: metrics.clone(),
            views: tx,
            #[cfg(feature = "qa")]
            capture,
            #[cfg(feature = "runtime-core-recording")]
            flight: self.flight,
            #[cfg(feature = "runtime-core-recording")]
            replay_commit_hook: self.replay_commit_hook,
            #[cfg(all(feature = "runtime-core-recording", feature = "host-bridge"))]
            r3_restricted: vault_configured || self.has_custom_classifier,
            #[cfg(feature = "host-bridge")]
            observe: self.observer,
            #[cfg(feature = "host-bridge")]
            observe_redacted: self.redacted_observer,
            #[cfg(feature = "runtime-events")]
            events: self.events.clone(),
            retain_terminal_view: self.retain_terminal_view,
            #[cfg(feature = "host-bridge")]
            policy: self.policy,
            failure_reply: self.failure_reply,
            #[cfg(feature = "host-bridge")]
            reserve: self.reserve,
            #[cfg(feature = "host-bridge")]
            followups: self.followups,
            #[cfg(feature = "host-bridge")]
            private: self.private,
            #[cfg(feature = "host-bridge")]
            reservations: BTreeMap::new(),
            #[cfg(feature = "host-bridge")]
            host: host.clone(),
            #[cfg(feature = "host-bridge")]
            host_transition_lock: Arc::clone(&host_transition_lock),
            report: report.clone(),
        };
        let (owner, address) = actor::start(writer, self.capacity)?;
        let inbox = Inbox {
            address,
            closing,
            metrics: metrics.clone(),
        };
        Ok(Engine {
            owner,
            inbox,
            views,
            metrics,
            #[cfg(feature = "qa")]
            recording,
            #[cfg(feature = "host-bridge")]
            host,
            #[cfg(feature = "host-bridge")]
            host_transition_lock,
            #[cfg(feature = "host-bridge")]
            drain_gate,
            close_started: Arc::default(),
            #[cfg(feature = "runtime-events")]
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
    metrics: SharedMetrics<S::Metric>,
}
impl<S: RuntimeFeature> Clone for Inbox<S> {
    fn clone(&self) -> Self {
        Self {
            address: self.address.clone(),
            closing: self.closing.clone(),
            metrics: self.metrics.clone(),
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
    #[cfg(feature = "runtime-core-recording")]
    pub async fn dispatch_with_meta(&self, intent: S::Intent, meta: DispatchMeta) -> ResultOf<S> {
        if self.closing.load(Ordering::Acquire) {
            return Err(ActorError::Closed);
        }
        self.address
            .ask(Dispatch {
                address: self.address.clone(),
                origin: Origin::Intent,
                input: Input::Send(intent),
                meta: Some(meta),
            })
            .await?
    }
    async fn submit(&self, input: Input<S::Intent, S::Reply>, origin: Origin) -> ResultOf<S> {
        self.address
            .ask(Dispatch {
                address: self.address.clone(),
                origin,
                input,
                #[cfg(feature = "runtime-core-recording")]
                meta: None,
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
        let permit = self.metrics.permit();
        match self.address.try_send(Submit {
            address: self.address.clone(),
            intent,
            result,
            #[cfg(feature = "runtime-core-recording")]
            meta: None,
        }) {
            Ok(()) => Ok(Ticket(receiver)),
            Err(TrySendError::Closed(m)) => Err(TryDispatchError::Closed(m.intent)),
            Err(TrySendError::Full(m)) => {
                if let Some(permit) = permit {
                    self.metrics.count(&permit, |stats| {
                        stats.queue_full = stats.queue_full.saturating_add(1);
                        stats.rejected = stats.rejected.saturating_add(1);
                    });
                }
                Err(TryDispatchError::Full(m.intent))
            }
        }
    }
}

/// Serializes one Hub. Execution and waiting use the host's executor.
pub struct Engine<S: RuntimeFeature> {
    owner: ActorOwner,
    inbox: Inbox<S>,
    views: watch::Receiver<Option<Published<S::View>>>,
    metrics: SharedMetrics<S::Metric>,
    #[cfg(feature = "qa")]
    recording: Option<RecordingSlot<S>>,
    #[cfg(feature = "runtime-events")]
    events: Option<EventLog<S::Fact>>,
    #[cfg(feature = "host-bridge")]
    host: HostBook<S>,
    #[cfg(feature = "host-bridge")]
    host_transition_lock: Arc<Mutex<()>>,
    #[cfg(feature = "host-bridge")]
    drain_gate: Arc<DrainGate>,
    close_started: Arc<OnceLock<SharedTask<CloseReport>>>,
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
    /// Start an actor with an explicit synthetic QA window.
    #[cfg(feature = "qa")]
    pub fn record<Fut>(
        initial: S,
        mut driver: impl FnMut(S::Work) -> Fut + SendOutsideWasm + 'static,
        mode: QaMode,
        limits: QaLimits,
    ) -> Result<Self, RecordingError>
    where
        S: Recordable,
        Fut: Future<Output = S::Reply> + SendOutsideWasm + 'static,
    {
        Ok(Self::builder(initial)
            .record(mode, limits)?
            .start(move |_, work, _| {
                let reply = driver(work);
                async move { Ok(reply.await) }
            })?)
    }
    pub fn inbox(&self) -> Inbox<S> {
        self.inbox.clone()
    }
    pub async fn dispatch(&self, intent: S::Intent) -> ResultOf<S> {
        self.inbox.dispatch(intent).await
    }
    #[cfg(feature = "runtime-core-recording")]
    pub async fn dispatch_with_meta(&self, intent: S::Intent, meta: DispatchMeta) -> ResultOf<S> {
        self.inbox.dispatch_with_meta(intent, meta).await
    }
    #[cfg(feature = "runtime-core-recording")]
    pub async fn flight_recording_stats(&self) -> Result<Option<RecordingStats>, ActorError> {
        self.inbox.address.ask(FlightStatsMsg).await
    }
    #[cfg(feature = "runtime-core-recording")]
    pub async fn mark_flight_checkpoint(&self) -> Result<u64, FlightError> {
        self.inbox
            .address
            .ask(FlightMarkCheckpointMsg)
            .await
            .map_err(|_| FlightError::Closed)?
    }
    #[cfg(feature = "runtime-core-recording")]
    pub async fn freeze_flight_recording(
        &self,
        anchor_id: Option<u64>,
        meta: TapeMeta,
    ) -> Result<FrozenExport, FlightError> {
        self.inbox
            .address
            .ask(FlightFreezeMsg { anchor_id, meta })
            .await
            .map_err(|_| FlightError::Closed)?
    }
    #[cfg(feature = "runtime-core-recording")]
    pub async fn export_flight_tape(
        &self,
        anchor_id: Option<u64>,
        meta: TapeMeta,
    ) -> Result<WireTape, FlightError> {
        let frozen = self.freeze_flight_recording(anchor_id, meta).await?;
        frozen.into_wire_tape()
    }
    #[cfg(feature = "runtime-core-recording")]
    pub async fn clear_flight_recording(&self) -> Result<(), FlightError> {
        self.inbox
            .address
            .ask(FlightClearMsg)
            .await
            .map_err(|_| FlightError::Closed)?
    }
    #[cfg(feature = "runtime-core-recording")]
    pub async fn revoke_flight_recording(&self) -> Result<(), FlightError> {
        self.inbox
            .address
            .ask(FlightRevokeMsg)
            .await
            .map_err(|_| FlightError::Closed)
    }
    /// Atomically enable (or re-enable after revocation) flight recording on a running
    /// [`Engine`] at an explicitly authorized boundary. Still enforces R3 isolation.
    #[cfg(feature = "runtime-core-recording")]
    pub async fn enable_flight_recording(
        &self,
        policy: RecordingPolicy,
        profile: RecordingProfile,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<(), FlightError>
    where
        S: FlightRecordable,
    {
        self.inbox
            .address
            .ask(FlightEnableMsg {
                policy,
                profile,
                config,
                session_instance_id,
            })
            .await
            .map_err(|_| FlightError::Closed)?
    }
    #[cfg(feature = "runtime-core-recording")]
    pub async fn export_metadata_events(&self) -> Result<Vec<MetadataEvent>, ActorError> {
        self.inbox.address.ask(FlightExportMetadataMsg).await
    }
    pub fn try_dispatch(
        &self,
        intent: S::Intent,
    ) -> Result<Ticket<S::Fact>, TryDispatchError<S::Intent>> {
        self.inbox.try_dispatch(intent)
    }
    #[cfg(feature = "host-bridge")]
    pub async fn complete(&self, task: TaskRef, reply: S::Reply) -> ResultOf<S> {
        self.inbox
            .submit(
                Input::Receive { id: task.id, reply },
                Origin::Host {
                    task,
                    auto_ack: false,
                },
            )
            .await
    }
    /// Complete and acknowledge a non-lease deterministic host task in one round-trip.
    /// Tasks classified with `requires_two_phase_ack: true` preserve strict two-phase
    /// acknowledgement and remain in [`Self::unacknowledged`] until acknowledged explicitly.
    #[cfg(feature = "host-bridge")]
    pub async fn complete_and_acknowledge(&self, task: TaskRef, reply: S::Reply) -> ResultOf<S> {
        self.inbox
            .submit(
                Input::Receive { id: task.id, reply },
                Origin::Host {
                    task,
                    auto_ack: true,
                },
            )
            .await
    }
    /// Run a small, synchronous adapter projection after publication. The closure
    /// gets the decision (None on Inspect) and the same commit's receipt set.
    /// Never use it for I/O or to call back into this engine.
    #[cfg(feature = "host-bridge")]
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
            Command::Complete(task, reply) => Some((
                Input::Receive { id: task.id, reply },
                Origin::Host {
                    task,
                    auto_ack: false,
                },
            )),
            Command::Inspect => None,
        }
        .map(|(input, origin)| Dispatch {
            address: self.inbox.address.clone(),
            origin,
            input,
            #[cfg(feature = "runtime-core-recording")]
            meta: None,
        });
        self.inbox.address.ask(ReadCommit { input, read }).await?
    }
    #[cfg(feature = "host-bridge")]
    pub fn pending(&self) -> Pending<S::Work>
    where
        S::Work: Clone,
    {
        let pending = self.host.lock().unwrap().pending.clone();
        pending.materialize(Clone::clone)
    }
    /// Read-only redacted snapshot of all tracked host tasks paired with the
    /// current incremental stream cursor. Never contains sensitive payloads.
    #[cfg(feature = "host-bridge")]
    pub fn pending_meta(&self) -> PendingSnapshot {
        self.host.lock().unwrap().snapshot_meta()
    }
    /// Decoupled incremental stream of redacted host task lifecycle updates,
    /// starting strictly after the current cursor.
    #[cfg(feature = "host-bridge")]
    pub fn pending_updates(&self) -> BoxStream<'static, Event<PendingUpdate>> {
        let log = self.host.lock().unwrap().pending_log.clone();
        let cursor = log.cursor();
        log.after(cursor)
    }
    /// Incremental stream of redacted host task lifecycle updates starting strictly
    /// after `cursor` (emitting [`Event::Gap`] for slow readers).
    #[cfg(feature = "host-bridge")]
    pub fn pending_updates_after(&self, cursor: u64) -> BoxStream<'static, Event<PendingUpdate>> {
        let log = self.host.lock().unwrap().pending_log.clone();
        log.after(cursor)
    }
    /// Atomically capture a redacted [`PendingSnapshot`] and subscribe to all
    /// subsequent [`PendingUpdate`] events strictly after its cursor.
    #[cfg(feature = "host-bridge")]
    pub fn observe_pending(&self) -> (PendingSnapshot, BoxStream<'static, Event<PendingUpdate>>) {
        let (snapshot, log) = {
            let book = self.host.lock().unwrap();
            (book.snapshot_meta(), book.pending_log.clone())
        };
        let stream = log.after(snapshot.cursor);
        (snapshot, stream)
    }
    /// Query the redacted lifecycle phase of one host task.
    #[cfg(feature = "host-bridge")]
    pub fn host_work_status(&self, task: TaskRef) -> Option<HostWorkStatus> {
        self.host.lock().unwrap().host_work_status(task)
    }
    /// List claimed or cancel-requested host tasks still waiting for host completion
    /// or explicit [`Self::acknowledge_cancelled`].
    #[cfg(feature = "host-bridge")]
    pub fn unacknowledged_cancellations(&self) -> Vec<TaskRef> {
        self.host
            .lock()
            .unwrap()
            .tracked
            .values()
            .filter(|entry| entry.meta.status != HostWorkStatus::Queued)
            .map(|entry| entry.meta.task)
            .collect()
    }
    /// Claim one queued host task strictly once while open and authorized, moving
    /// any isolated sensitive payload out of engine memory. Linearized with [`Self::begin_close`].
    #[cfg(feature = "host-bridge")]
    pub fn claim(
        &self,
        task: TaskRef,
        auth: &ClaimToken,
    ) -> Result<ClaimedTask<S::Work>, ClaimError> {
        Book::claim_one(&self.host, task, auth)
    }
    /// Claim all currently queued host tasks permitted by `auth` strictly once while open.
    /// Linearized with [`Self::begin_close`].
    #[cfg(feature = "host-bridge")]
    pub fn claim_ready(&self, auth: &ClaimToken) -> Result<Vec<ClaimedTask<S::Work>>, ClaimError> {
        Book::claim_ready(&self.host, auth)
    }
    #[cfg(feature = "host-bridge")]
    pub fn disposition(&self, task: TaskRef) -> Disposition {
        self.host.lock().unwrap().disposition(task)
    }
    #[cfg(feature = "host-bridge")]
    pub fn unacknowledged(&self) -> Vec<TaskRef> {
        self.host.lock().unwrap().accepted.keys().copied().collect()
    }
    /// Only the host that acquired the decision may acknowledge its handoff.
    #[cfg(feature = "host-bridge")]
    pub fn acknowledge(&self, task: TaskRef) -> bool {
        let removed = { self.host.lock().unwrap().accepted.remove(&task) };
        removed.is_some()
    }
    /// Acknowledge a batch of accepted completion receipts in one lock acquisition,
    /// dropping released receipts strictly outside the lock.
    #[cfg(feature = "host-bridge")]
    pub fn acknowledge_batch(&self, tasks: &[TaskRef]) -> usize {
        Book::acknowledge_batch(&self.host, tasks)
    }
    /// Confirm host-side abort of a `CancelRequested` task, serialized with host
    /// completion so Store and host book cannot disagree on retirement.
    #[cfg(feature = "host-bridge")]
    pub fn acknowledge_cancelled(&self, task: TaskRef) -> bool {
        Book::acknowledge_cancelled_batch(&self.host_transition_lock, &self.host, &[task]) == 1
    }
    /// Confirm host-side abort for a batch of `CancelRequested` tasks.
    #[cfg(feature = "host-bridge")]
    pub fn acknowledge_cancelled_batch(&self, tasks: &[TaskRef]) -> usize {
        Book::acknowledge_cancelled_batch(&self.host_transition_lock, &self.host, tasks)
    }
    pub fn snapshot(&self) -> Option<Published<S::View>> {
        self.views.borrow().clone()
    }
    /// Each subscription sees an initial snapshot at its own cursor. A reader
    /// cannot keep the writer alive after the last Engine is dropped.
    pub fn updates(&self) -> BoxStream<'static, Result<Published<S::View>, ActorError>> {
        let mut rx = self.views.clone();
        rx.mark_changed();
        Self::changes(rx, self.owner.clone(), self.metrics.clone(), None)
    }

    /// Subscribe or reset in one turn of the writer. A fact-only commit can
    /// advance the event cursor by several positions without changing a view.
    pub async fn observe(&self) -> Result<Observation<S::View, S::Fact>, ActorError> {
        let mut rx = self.views.clone();
        let owner = self.owner.clone();
        #[cfg(feature = "runtime-events")]
        let events = self.events.clone();
        let metrics = self.metrics.clone();
        let build = move || {
            let snapshot = rx.borrow_and_update().clone().ok_or(ActorError::Closed)?;
            #[cfg(feature = "runtime-events")]
            let event_cursor = events.as_ref().map_or(0, EventLog::cursor);
            #[cfg(feature = "runtime-events")]
            let facts = events.map(|log| Self::fact_stream(&log, event_cursor, metrics.clone()));
            let changes = Self::changes(rx, owner, metrics, Some(snapshot.revision));
            Ok(Observation {
                snapshot,
                #[cfg(feature = "runtime-events")]
                event_cursor,
                changes,
                #[cfg(feature = "runtime-events")]
                facts,
                #[cfg(not(feature = "runtime-events"))]
                _fact: std::marker::PhantomData,
            })
        };
        #[cfg(feature = "host-bridge")]
        {
            self.request(Command::Inspect, move |_, _| build()).await?
        }
        #[cfg(not(feature = "host-bridge"))]
        {
            self.inbox.address.ask(InspectTurn(build)).await?
        }
    }

    fn changes(
        rx: watch::Receiver<Option<Published<S::View>>>,
        owner: ActorOwner,
        metrics: SharedMetrics<S::Metric>,
        prior: Option<u64>,
    ) -> BoxStream<'static, Result<Published<S::View>, ActorError>> {
        let cursor = Some((rx, owner, metrics, prior));
        Box::pin(
            stream::unfold(cursor, |cursor| async move {
                let (mut rx, owner, metrics, prior) = cursor?;
                if rx.changed().await.is_ok() {
                    let next = rx.borrow_and_update().clone();
                    if let Some(value) = next {
                        let revision = value.revision;
                        if prior.is_some_and(|last| revision.saturating_sub(last) > 1) {
                            if let Some(permit) = metrics.permit() {
                                metrics.count(&permit, |stats| {
                                    stats.gaps = stats.gaps.saturating_add(1);
                                    stats.resets = stats.resets.saturating_add(1);
                                });
                            }
                        }
                        return Some((Ok(value), Some((rx, owner, metrics, Some(revision)))));
                    }
                }
                owner.wait().await.err().map(|error| (Err(error), None))
            })
            .fuse(),
        )
    }
    #[cfg(feature = "runtime-events")]
    pub fn facts(&self, after: u64) -> Option<BoxStream<'static, Event<S::Fact>>> {
        Some(Self::fact_stream(
            self.events.as_ref()?,
            after,
            self.metrics.clone(),
        ))
    }
    #[cfg(feature = "runtime-events")]
    fn fact_stream(
        events: &EventLog<S::Fact>,
        after: u64,
        metrics: SharedMetrics<S::Metric>,
    ) -> BoxStream<'static, Event<S::Fact>> {
        Box::pin(events.after(after).inspect(move |event| {
            if matches!(event, Event::Gap { .. }) {
                if let Some(permit) = metrics.permit() {
                    metrics.count(&permit, |stats| stats.gaps = stats.gaps.saturating_add(1));
                }
            }
        }))
    }
    pub fn enable_metrics(&self, enabled: bool) {
        self.metrics.set_enabled(enabled);
    }
    pub fn first_driver_failure(&self) -> Option<DriverFault> {
        self.report.lock().unwrap().first_failure
    }
    pub fn drain_metrics(&self) -> Batch<S::Metric> {
        self.metrics.drain()
    }
    /// Destructive read by the designated metrics exporter. Never drains product events.
    pub fn drain_counters(&self) -> crate::RuntimeCounters {
        self.metrics.take_counters()
    }
    /// Atomic destructive read for adapters that export both channels.
    pub fn drain_diagnostics(&self) -> (Batch<S::Metric>, crate::RuntimeCounters) {
        self.metrics.take_all()
    }

    /// A product adapter may coalesce a separate row or event stream. Report
    /// only whether a gap forced a reset, never the cursor or list identifier.
    pub fn delivery_gap(&self, reset: bool) {
        if let Some(permit) = self.metrics.permit() {
            self.metrics.count(&permit, |counters| {
                counters.gaps = counters.gaps.saturating_add(1);
                counters.resets = counters.resets.saturating_add(u64::from(reset));
            });
        }
    }

    /// Stop the writer and take the designated reader's result exactly once.
    /// An interrupted capture returns its first failure, never a partial tape.
    #[cfg(feature = "qa")]
    pub async fn finish_recording(&self) -> Result<Option<QaTape<S>>, RecordingError> {
        let Some(slot) = &self.recording else {
            return Ok(None);
        };
        self.shutdown().await?;
        Ok(slot.lock().unwrap().take().transpose()?)
    }
    /// Freeze new normal admissions. Host completions and the final sequence
    /// of product-defined cleanup inputs remain available until wait().
    /// Any already-claimed host tasks transition to `CancelRequested` and block
    /// `CloseHandle::wait()` until completed or confirmed via `acknowledge_cancelled`.
    pub fn begin_close(&self) -> CloseHandle {
        self.inbox.closing.store(true, Ordering::Release);
        #[cfg(feature = "host-bridge")]
        Book::begin_close(&self.host);
        CloseHandle {
            owner: self.owner.clone(),
            report: self.report.clone(),
            #[cfg(feature = "host-bridge")]
            drain_gate: Arc::clone(&self.drain_gate),
            started: Arc::clone(&self.close_started),
        }
    }
    pub async fn cleanup(&self, intent: S::Intent) -> ResultOf<S> {
        self.inbox
            .submit(Input::Send(intent), Origin::Cleanup)
            .await
    }
    pub fn cancel(&self) {
        self.inbox.closing.store(true, Ordering::Release);
        #[cfg(feature = "host-bridge")]
        Book::force_cancel(&self.host);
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
    #[cfg(feature = "host-bridge")]
    drain_gate: Arc<DrainGate>,
    started: Arc<OnceLock<SharedTask<CloseReport>>>,
}
impl CloseHandle {
    /// Once initiated, actor shutdown and cleanup run independently and survive
    /// cancellation or dropping of any individual waiter. Waits for claimed/cancelling
    /// host tasks to settle before closing the actor. Each subsequent waiter observes
    /// the same terminal report.
    pub async fn wait(&self) -> CloseReport {
        let task = self.started.get_or_init(|| {
            let owner = self.owner.clone();
            let report = Arc::clone(&self.report);
            #[cfg(feature = "host-bridge")]
            let drain_gate = Arc::clone(&self.drain_gate);
            rust_runtime::spawn(async move {
                #[cfg(feature = "host-bridge")]
                drain_gate.wait_drained().await;
                let outcome = owner.close().await;
                let mut result = report.lock().unwrap_or_else(|e| e.into_inner()).clone();
                result.outcome = outcome;
                result
            })
            .shared()
        });
        match task.wait().await.business {
            Ok(report) => report,
            Err(_) => {
                let mut result = self
                    .report
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                result.outcome = Err(ActorError::ExecutorStopped);
                result
            }
        }
    }
}
impl<S: RuntimeFeature> Drop for Engine<S> {
    fn drop(&mut self) {
        self.cancel();
    }
}
