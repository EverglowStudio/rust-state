//! Phase 4 L2 research prototype: controlled `ReplayEnvironment<S>` driving a real async
//! [`Engine<S>`] strictly from a verified `.rst4` tape (`R17` fail-closed schedule checking).
//!
//! Honest capability boundary (per `02 §4` & `03 §5 R17`):
//! - Never reads OS/wall clocks, network, filesystem, or databases.
//! - Reuses [`ReplayPlayer<S>`] / [`ReplaySession<S>`] as the single canonical oracle.
//! - Rejects any non-`Verified` or `Truncated` tape before starting the [`Engine`] (P1-1).
//! - Observes EVERY real `Writer` commit (including paired recovery and host retirements) and
//!   verifies exact `(input_time_ms, store_seq, admission, input)` parity, latching immediate
//!   `ScheduleDivergence` on any missing, extra, or mismatched commit (P1-2 / `R17`).
//! - Supports both one-shot driver replay (`from_tape_bytes` / `from_tape_bytes_with_failure_reply`
//!   / `from_strict_tape_bytes`) and full `TaskRef` host-task lifecycle replay including
//!   multi-attempt `InvalidReply -> corrected Receive` and `TaskRetired` (`from_host_tape_bytes`
//!   under `feature = "host-bridge"`, P1-3).
//! - Derives expected spawns strictly from post-step active tasks and uses RAII drop guards +
//!   synchronous cancel bookkeeping so cancellation never drifts from actual `Engine` scheduling (P1-4).
//! - Pre-validates `SessionEnded` (at most once, strictly terminal, supported `EndReason`) and
//!   verifies clean shutdown + full cursor consumption before reporting success (P1-5).

use crate::recording::{
    Continuity, EndReason, FlightConfig, FlightError, FlightReplayable, Integrity, RecordEnvelope,
    RecordEventPayload, RecordingPolicy, RecordingProfile, ReplayLimits, ReplayPlayer,
    ReplaySummary, StrictReplayable, TapeMeta, WireTape, hash_store_canonical,
};
#[cfg(feature = "host-bridge")]
use crate::runtime::TaskRef;
use crate::runtime::engine::ReplayCommitEvent;
use crate::runtime::{Clock, DriverFault, Engine, RuntimeFeature};
use crate::{Admission, Effect, Input, TaskId};
#[cfg(feature = "host-bridge")]
use rust_runtime::SyncOutsideWasm;
use rust_runtime::{BoxFuture, actor::ActorError};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
#[cfg(feature = "host-bridge")]
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, oneshot, watch};

/// Deterministic clock driven strictly by recorded `.rst4` event timestamps.
/// Never reads OS monotonic or wall clocks; supports backward jumps for `TimeWentBack`.
#[derive(Clone, Debug)]
pub struct ReplayClock {
    now_ms: watch::Sender<u64>,
}

impl Default for ReplayClock {
    fn default() -> Self {
        Self::new(0)
    }
}

impl ReplayClock {
    pub fn new(initial_offset_ms: u64) -> Self {
        Self {
            now_ms: watch::channel(initial_offset_ms).0,
        }
    }

    pub fn set_offset_ms(&self, offset_ms: u64) {
        self.now_ms.send_replace(offset_ms);
    }
}

impl Clock for ReplayClock {
    fn now_ms(&self) -> u64 {
        *self.now_ms.borrow()
    }

    fn sleep_until(&self, deadline_ms: u64) -> BoxFuture<'static, ()> {
        let mut rx = self.now_ms.subscribe();
        Box::pin(async move {
            let _ = rx.wait_for(|&now| now >= deadline_ms).await;
        })
    }
}

/// Deterministic ID generator scoped to one L2 replay session (never uses OS entropy).
#[derive(Clone, Debug)]
pub struct ReplayIdGenerator {
    prefix: u64,
    next: Arc<AtomicU64>,
}

impl ReplayIdGenerator {
    pub fn new(session_instance_id: u64) -> Self {
        Self {
            prefix: session_instance_id,
            next: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn next_id(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    pub fn next_opaque(&self, kind: &str) -> String {
        let seq = self.next_id();
        format!("replay-{kind}-{}-{seq}", self.prefix)
    }
}

/// Exact first point where live L2 execution diverged from the recorded `.rst4` schedule (`R17`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduleDivergence {
    pub cursor: usize,
    pub event_index: u64,
    pub expected: String,
    pub actual: String,
}

impl fmt::Display for ScheduleDivergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "L2 schedule divergence at cursor {} (event_index {}): expected {}, got {}",
            self.cursor, self.event_index, self.expected, self.actual
        )
    }
}

/// Errors returned by the fail-closed L2 [`ReplayEnvironment`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayEnvError {
    Flight(FlightError),
    UnverifiedTape(Integrity),
    StrictWitnessRequired,
    IncompleteTape(&'static str),
    UnsupportedNonEmptyCheckpoint {
        active: usize,
        draining: usize,
    },
    UnsupportedPreEpochTimestamp {
        cursor: usize,
        epoch: u64,
        input_time_ms: u64,
    },
    UnsupportedTapeSchedule(&'static str),
    Actor(ActorError),
    ScheduleDivergence(ScheduleDivergence),
    TerminalStateMismatch {
        expected_hash: [u8; 32],
        actual_hash: [u8; 32],
    },
}

impl fmt::Display for ReplayEnvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Flight(err) => write!(f, "flight tape error: {err}"),
            Self::UnverifiedTape(integrity) => {
                write!(
                    f,
                    "L2 ReplayEnvironment rejected non-Verified tape: {integrity:?}"
                )
            }
            Self::StrictWitnessRequired => write!(
                f,
                "QaStrict tape requires ReplayEnvironment::from_strict_tape_bytes for full witness verification"
            ),
            Self::IncompleteTape(reason) => {
                write!(f, "incomplete tape cannot run L2 replay: {reason}")
            }
            Self::UnsupportedNonEmptyCheckpoint { active, draining } => write!(
                f,
                "L2 ReplayEnvironment cannot start from checkpoint with active={active}, draining={draining} tasks"
            ),
            Self::UnsupportedPreEpochTimestamp {
                cursor,
                epoch,
                input_time_ms,
            } => write!(
                f,
                "L2 ReplayEnvironment cannot encode input_time_ms={input_time_ms} < epoch={epoch} at cursor {cursor}"
            ),
            Self::UnsupportedTapeSchedule(reason) => {
                write!(
                    f,
                    "L2 ReplayEnvironment rejected unsupported tape schedule: {reason}"
                )
            }
            Self::Actor(err) => write!(f, "actor error: {err:?}"),
            Self::ScheduleDivergence(div) => write!(f, "{div}"),
            Self::TerminalStateMismatch { .. } => {
                write!(
                    f,
                    "L2 Engine terminal state hash diverged from recorded tape"
                )
            }
        }
    }
}

impl std::error::Error for ReplayEnvError {}

impl From<FlightError> for ReplayEnvError {
    fn from(err: FlightError) -> Self {
        Self::Flight(err)
    }
}

impl From<ActorError> for ReplayEnvError {
    fn from(err: ActorError) -> Self {
        Self::Actor(err)
    }
}

/// Summary of one L2 step executed on the real async [`Engine<S>`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayEnvStep<V> {
    pub cursor: usize,
    pub event_index: u64,
    pub store_seq: u64,
    pub admission: Option<Admission>,
    pub view: Option<V>,
}

/// Final report returned by [`ReplayEnvironment::verify_terminal_state`] / [`ReplayEnvironment::run_to_end`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayEnvReport {
    pub executed_events: usize,
    pub expected_end_state_hash: [u8; 32],
    pub actual_end_state_hash: [u8; 32],
}

type FailureReplyFn<S> =
    fn(DriverFault, &<S as crate::Feature>::ExpectedReply) -> <S as crate::Feature>::Reply;

#[cfg(feature = "host-bridge")]
/// Host-bridge configuration enabling full `TaskRef` multi-attempt `Receive` and
/// `TaskRetired` lifecycle replay in [`ReplayEnvironment::from_host_tape_bytes`].
#[derive(Clone, Copy)]
pub struct ReplayHostConfig<S: RuntimeFeature> {
    pub session: u64,
    pub select: fn(&S::Work) -> Option<u64>,
    pub capacity: NonZeroUsize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ObservedCommit<I, R> {
    Input {
        input: Input<I, R>,
        input_time_ms: u64,
        store_seq: u64,
        admission: Admission,
    },
    #[cfg(feature = "host-bridge")]
    TaskRetired { id: TaskId, store_seq: u64 },
}

struct OracleStep<S: RuntimeFeature> {
    input_time_ms: Option<u64>,
    store_time_ms: u64,
    store_seq: u64,
    admission: Option<Admission>,
    view: S::View,
    expected_spawns: Vec<(TaskId, S::Work)>,
    cancelled_ids: Vec<TaskId>,
}

struct SpawnedTask<S: RuntimeFeature> {
    work: S::Work,
    reply_tx: Option<oneshot::Sender<Result<S::Reply, ActorError>>>,
    cancelled: bool,
}

struct SchedulerState<S: RuntimeFeature> {
    tasks: BTreeMap<TaskId, SpawnedTask<S>>,
    completed_or_cancelled: BTreeSet<TaskId>,
}

impl<S: RuntimeFeature> Default for SchedulerState<S> {
    fn default() -> Self {
        Self {
            tasks: BTreeMap::new(),
            completed_or_cancelled: BTreeSet::new(),
        }
    }
}

/// RAII drop guard ensuring scheduler bookkeeping clears even when `Engine`'s outer
/// `biased; _ = token.cancelled()` drops the driver future before its inner branch runs (P1-4).
struct TaskDropGuard<S: RuntimeFeature> {
    id: TaskId,
    scheduler: Arc<Mutex<SchedulerState<S>>>,
    notify: Arc<Notify>,
}

impl<S: RuntimeFeature> Drop for TaskDropGuard<S> {
    fn drop(&mut self) {
        {
            let mut guard = self.scheduler.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.tasks.get_mut(&self.id) {
                entry.cancelled = true;
                entry.reply_tx = None;
            }
            guard.completed_or_cancelled.insert(self.id);
        }
        self.notify.notify_waiters();
    }
}

#[cfg(feature = "host-bridge")]
struct HostTracker<S: RuntimeFeature> {
    select: fn(&S::Work) -> Option<u64>,
    /// Live host `TaskRef`s indexed by `TaskId` (retained across rejected `InvalidReply` attempts!).
    live_refs: BTreeMap<TaskId, TaskRef>,
}

type CommitQueue<S> = Arc<
    Mutex<VecDeque<ObservedCommit<<S as crate::Feature>::Intent, <S as crate::Feature>::Reply>>>,
>;

/// Controlled L2 replay harness executing a verified `.rst4` tape through a real async [`Engine<S>`].
///
/// Guarantees `R17`: any deviation in intent, task ID, reply payload, timestamp, effect spawning,
/// admission, sequence, view, shutdown report, or terminal state hash immediately aborts fail-closed.
pub struct ReplayEnvironment<S>
where
    S: RuntimeFeature + FlightReplayable + Clone,
{
    oracle: ReplayPlayer<S>,
    recorded_end_state_hash: [u8; 32],
    engine: Engine<S>,
    clock: ReplayClock,
    ids: ReplayIdGenerator,
    epoch: u64,
    scheduler: Arc<Mutex<SchedulerState<S>>>,
    task_notify: Arc<Notify>,
    commits: CommitQueue<S>,
    #[cfg(feature = "host-bridge")]
    host_tracker: Option<HostTracker<S>>,
    cursor: usize,
    failure_reply_configured: bool,
    first_divergence: Option<ScheduleDivergence>,
    aborted: AtomicBool,
}

async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

fn validate_tape_schedule<S>(
    oracle: &mut ReplayPlayer<S>,
    failure_reply_configured: bool,
    host_mode: bool,
) -> Result<(), ReplayEnvError>
where
    S: RuntimeFeature + FlightReplayable + Clone,
    S::Intent: Clone,
    S::Reply: Clone,
{
    let total = oracle.len();
    let events: Vec<RecordEnvelope<S::Intent, S::Reply>> = oracle.events().to_vec();
    let mut idx = 0usize;
    while idx < total {
        let env = &events[idx];
        match &env.payload {
            RecordEventPayload::SessionEnded { reason } => {
                // P1-5: SessionEnded must appear at most once and strictly as the final envelope.
                if idx + 1 != total {
                    return Err(ReplayEnvError::UnsupportedTapeSchedule(
                        "non-terminal or repeated SessionEnded envelope",
                    ));
                }
                match reason {
                    EndReason::GracefulClose | EndReason::Cancelled | EndReason::Dropped => {}
                    EndReason::DriverFault | EndReason::Revoked => {
                        return Err(ReplayEnvError::UnsupportedTapeSchedule(
                            "SessionEnded reason (DriverFault/Revoked) cannot be synthesized by L2 shutdown",
                        ));
                    }
                }
            }
            RecordEventPayload::TaskRetired { .. } => {
                if !host_mode {
                    return Err(ReplayEnvError::UnsupportedTapeSchedule(
                        "TaskRetired requires host-bridge mode (from_host_tape_bytes)",
                    ));
                }
            }
            RecordEventPayload::TasksRetired => {
                return Err(ReplayEnvError::UnsupportedTapeSchedule(
                    "bulk TasksRetired (Calls/Hub) is not driven by Engine L2 harness",
                ));
            }
            RecordEventPayload::Input {
                input: Input::Receive { id, .. },
                ..
            } if !host_mode => {
                // P1-3: In one-shot driver mode, an InvalidReply without an immediate paired
                // failure_reply recovery stops the writer; reject upfront rather than partially executing!
                let frame = oracle.seek(idx + 1)?;
                if frame.admission == Some(Admission::InvalidReply) {
                    if !failure_reply_configured {
                        return Err(ReplayEnvError::UnsupportedTapeSchedule(
                            "InvalidReply without failure_reply requires host-bridge mode (from_host_tape_bytes)",
                        ));
                    }
                    let paired_recovery = events.get(idx + 1).is_some_and(|next_env| {
                        matches!(
                            next_env.payload,
                            RecordEventPayload::Input {
                                input: Input::Receive { id: next_id, .. },
                                ..
                            } if next_id == *id
                        )
                    });
                    if !paired_recovery {
                        return Err(ReplayEnvError::UnsupportedTapeSchedule(
                            "InvalidReply is not paired with immediate failure_reply recovery",
                        ));
                    }
                    // Consume the paired recovery event in the pre-check loop as well.
                    idx += 1;
                }
            }
            RecordEventPayload::Input { .. } => {}
        }
        idx += 1;
    }
    let _ = oracle.seek(0)?;
    Ok(())
}

impl<S> ReplayEnvironment<S>
where
    S: RuntimeFeature + FlightReplayable + Clone,
    S::Intent: PartialEq + Clone,
    S::Reply: PartialEq + Clone,
    S::Work: PartialEq + Clone,
{
    /// Construct a controlled L2 [`ReplayEnvironment`] from raw `.rst4` bytes (`Flight` / `Diagnostic`).
    /// Rejects unverified, truncated, or `QaStrict` (use [`Self::from_strict_tape_bytes`]) tapes upfront.
    pub fn from_tape_bytes(bytes: &[u8], limits: ReplayLimits) -> Result<Self, ReplayEnvError> {
        let tape = WireTape::from_bytes(bytes, &limits)?;
        if tape.header.profile == RecordingProfile::QaStrict.wire_code() {
            return Err(ReplayEnvError::StrictWitnessRequired);
        }
        let oracle = ReplayPlayer::<S>::from_cloneable(bytes, limits)?;
        Self::build(tape, oracle, None)
    }

    /// Construct a controlled L2 [`ReplayEnvironment`] with an explicit driver-failure recovery mapper
    /// (for verifying `R14`: `InvalidReply` followed by deterministic `failure_reply` recovery).
    pub fn from_tape_bytes_with_failure_reply(
        bytes: &[u8],
        limits: ReplayLimits,
        failure_reply: FailureReplyFn<S>,
    ) -> Result<Self, ReplayEnvError> {
        let tape = WireTape::from_bytes(bytes, &limits)?;
        if tape.header.profile == RecordingProfile::QaStrict.wire_code() {
            return Err(ReplayEnvError::StrictWitnessRequired);
        }
        let oracle = ReplayPlayer::<S>::from_cloneable(bytes, limits)?;
        Self::build(tape, oracle, Some(failure_reply))
    }

    /// Construct a controlled L2 [`ReplayEnvironment`] verifying full `QaStrict` layered witnesses
    /// before starting the [`Engine`] (P1-1).
    pub fn from_strict_tape_bytes(
        bytes: &[u8],
        limits: ReplayLimits,
        failure_reply: Option<FailureReplyFn<S>>,
    ) -> Result<Self, ReplayEnvError>
    where
        S: StrictReplayable,
    {
        let tape = WireTape::from_bytes(bytes, &limits)?;
        let oracle = ReplayPlayer::<S>::from_strict_cloneable(bytes, limits, None)?;
        Self::build(tape, oracle, failure_reply)
    }

    fn build(
        tape: WireTape,
        oracle: ReplayPlayer<S>,
        failure_reply: Option<FailureReplyFn<S>>,
    ) -> Result<Self, ReplayEnvError> {
        #[cfg(feature = "host-bridge")]
        {
            Self::build_inner(tape, oracle, failure_reply, |b| b, None)
        }
        #[cfg(not(feature = "host-bridge"))]
        {
            Self::build_inner(tape, oracle, failure_reply, |b| b, false)
        }
    }

    fn build_inner(
        tape: WireTape,
        mut oracle: ReplayPlayer<S>,
        failure_reply: Option<FailureReplyFn<S>>,
        configure_host: impl FnOnce(
            crate::runtime::EngineBuilder<S>,
        ) -> crate::runtime::EngineBuilder<S>,
        #[cfg(feature = "host-bridge")] host_tracker: Option<HostTracker<S>>,
        #[cfg(not(feature = "host-bridge"))] host_mode: bool,
    ) -> Result<Self, ReplayEnvError> {
        // P1-1: Reject every non-Verified or Truncated tape BEFORE starting Engine.
        if oracle.summary().integrity != Integrity::Verified {
            return Err(ReplayEnvError::UnverifiedTape(
                oracle.summary().integrity.clone(),
            ));
        }
        if oracle.summary().continuity == Continuity::Truncated {
            return Err(ReplayEnvError::IncompleteTape(
                "truncated tapes have no verified terminal state digest",
            ));
        }
        let recorded_end_state_hash =
            tape.header
                .end_state_hash
                .ok_or(ReplayEnvError::IncompleteTape(
                    "missing recorded terminal end_state_hash",
                ))?;

        let initial_store = oracle.current_store().clone();
        if !initial_store.pending().is_empty() || !initial_store.draining().is_empty() {
            return Err(ReplayEnvError::UnsupportedNonEmptyCheckpoint {
                active: initial_store.pending().len(),
                draining: initial_store.draining().len(),
            });
        }

        #[cfg(feature = "host-bridge")]
        let host_mode = host_tracker.is_some();

        // P1-3 & P1-5: Pre-validate entire schedule upfront before starting Engine.
        validate_tape_schedule(&mut oracle, failure_reply.is_some(), host_mode)?;

        let epoch = initial_store.time_ms();
        let clock = ReplayClock::new(0);
        let session_id = oracle.summary().session_instance_id;
        let ids = ReplayIdGenerator::new(session_id);
        let scheduler = Arc::new(Mutex::new(SchedulerState::<S>::default()));
        let task_notify = Arc::new(Notify::new());
        let commits: CommitQueue<S> = Arc::new(Mutex::new(VecDeque::new()));

        let commits_hook = Arc::clone(&commits);
        let mut builder = Engine::from_store(initial_store)?
            .clock(clock.clone())
            .retain_terminal_view()
            .flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::native_default(),
                session_id,
            )?
            .on_replay_commit(move |ev| {
                let item = match ev {
                    ReplayCommitEvent::Input {
                        input,
                        input_time_ms,
                        store_seq,
                        admission,
                    } => ObservedCommit::Input {
                        input: input.clone(),
                        input_time_ms,
                        store_seq,
                        admission,
                    },
                    #[cfg(feature = "host-bridge")]
                    ReplayCommitEvent::TaskRetired { id, store_seq } => {
                        ObservedCommit::TaskRetired { id, store_seq }
                    }
                };
                commits_hook
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_back(item);
            });
        if let Some(recover) = failure_reply {
            builder = builder.on_driver_failure(recover);
        }
        builder = configure_host(builder);

        let sched_for_driver = Arc::clone(&scheduler);
        let notify_for_driver = Arc::clone(&task_notify);
        let engine = builder.start(move |id, work, cancel| {
            let (tx, rx) = oneshot::channel();
            {
                let mut guard = sched_for_driver.lock().unwrap_or_else(|e| e.into_inner());
                guard.tasks.insert(
                    id,
                    SpawnedTask {
                        work,
                        reply_tx: Some(tx),
                        cancelled: false,
                    },
                );
            }
            notify_for_driver.notify_waiters();

            let sched_guard = Arc::clone(&sched_for_driver);
            let notify_guard = Arc::clone(&notify_for_driver);
            async move {
                // P1-4: RAII guard ensures cancellation clears scheduler state even if Engine's
                // biased cancel branch drops this future before its inner select runs.
                let _drop_guard = TaskDropGuard {
                    id,
                    scheduler: sched_guard,
                    notify: notify_guard,
                };
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(ActorError::Closed),
                    res = rx => res.unwrap_or(Err(ActorError::Closed)),
                }
            }
        })?;

        Ok(Self {
            oracle,
            recorded_end_state_hash,
            engine,
            clock,
            ids,
            epoch,
            scheduler,
            task_notify,
            commits,
            #[cfg(feature = "host-bridge")]
            host_tracker,
            cursor: 0,
            failure_reply_configured: failure_reply.is_some(),
            first_divergence: None,
            aborted: AtomicBool::new(false),
        })
    }
}

#[cfg(feature = "host-bridge")]
impl<S> ReplayEnvironment<S>
where
    S: RuntimeFeature + FlightReplayable + Clone,
    S::Intent: PartialEq + Clone,
    S::Reply: PartialEq + Clone + SyncOutsideWasm,
    S::Work: PartialEq + Clone + SyncOutsideWasm,
{
    /// Construct a controlled L2 [`ReplayEnvironment`] backed by `EngineBuilder::external` and
    /// full `TaskRef` tracking, supporting multi-attempt `InvalidReply -> corrected Receive`
    /// and `TaskRetired` host-task lifecycle replay (P1-3).
    pub fn from_host_tape_bytes(
        bytes: &[u8],
        limits: ReplayLimits,
        host: ReplayHostConfig<S>,
        failure_reply: Option<FailureReplyFn<S>>,
    ) -> Result<Self, ReplayEnvError> {
        let tape = WireTape::from_bytes(bytes, &limits)?;
        if tape.header.profile == RecordingProfile::QaStrict.wire_code() {
            return Err(ReplayEnvError::StrictWitnessRequired);
        }
        let oracle = ReplayPlayer::<S>::from_cloneable(bytes, limits)?;
        let tracker = HostTracker {
            select: host.select,
            live_refs: BTreeMap::new(),
        };
        Self::build_inner(
            tape,
            oracle,
            failure_reply,
            move |b| b.external(host.session, host.select, host.capacity),
            Some(tracker),
        )
    }
}

impl<S> ReplayEnvironment<S>
where
    S: RuntimeFeature + FlightReplayable + Clone,
    S::Intent: PartialEq + Clone,
    S::Reply: PartialEq + Clone,
    S::Work: PartialEq + Clone,
{
    pub fn summary(&self) -> &ReplaySummary {
        self.oracle.summary()
    }

    pub fn cursor(&self) -> usize {
        self.cursor
    }

    pub fn total_events(&self) -> usize {
        self.oracle.len()
    }

    pub fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    pub fn first_divergence(&self) -> Option<&ScheduleDivergence> {
        self.first_divergence.as_ref()
    }

    pub fn ids(&self) -> &ReplayIdGenerator {
        &self.ids
    }

    pub fn snapshot(&self) -> Option<crate::runtime::Published<S::View>> {
        self.engine.snapshot()
    }

    pub fn pending_spawned_tasks(&self) -> Vec<TaskId> {
        let guard = self.scheduler.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .tasks
            .iter()
            .filter_map(|(&id, t)| (!t.cancelled && t.reply_tx.is_some()).then_some(id))
            .collect()
    }

    #[cfg(feature = "host-bridge")]
    pub fn pending_host_tasks(&self) -> Vec<TaskRef> {
        self.host_tracker
            .as_ref()
            .map(|h| h.live_refs.values().copied().collect())
            .unwrap_or_default()
    }

    fn ensure_not_aborted(&self) -> Result<(), ReplayEnvError> {
        if let Some(div) = &self.first_divergence {
            return Err(ReplayEnvError::ScheduleDivergence(div.clone()));
        }
        Ok(())
    }

    fn fail_diverged(
        &mut self,
        cursor: usize,
        event_index: u64,
        expected: impl Into<String>,
        actual: impl Into<String>,
    ) -> ReplayEnvError {
        let div = ScheduleDivergence {
            cursor,
            event_index,
            expected: expected.into(),
            actual: actual.into(),
        };
        self.aborted.store(true, Ordering::Release);
        self.engine.cancel();
        self.first_divergence = Some(div.clone());
        ReplayEnvError::ScheduleDivergence(div)
    }

    fn peek_next(&self) -> Result<&RecordEnvelope<S::Intent, S::Reply>, ReplayEnvError> {
        self.ensure_not_aborted()?;
        self.oracle.events().get(self.cursor).ok_or_else(|| {
            ReplayEnvError::ScheduleDivergence(ScheduleDivergence {
                cursor: self.cursor + 1,
                event_index: 0,
                expected: "end-of-tape".to_owned(),
                actual: "extra live action after tape ended".to_owned(),
            })
        })
    }

    fn set_clock_for_input(
        &mut self,
        cursor: usize,
        input_time_ms: u64,
    ) -> Result<(), ReplayEnvError> {
        let Some(offset) = input_time_ms.checked_sub(self.epoch) else {
            self.aborted.store(true, Ordering::Release);
            self.engine.cancel();
            return Err(ReplayEnvError::UnsupportedPreEpochTimestamp {
                cursor,
                epoch: self.epoch,
                input_time_ms,
            });
        };
        self.clock.set_offset_ms(offset);
        Ok(())
    }

    fn oracle_snapshot_at(&mut self, cursor: usize) -> Result<OracleStep<S>, ReplayEnvError> {
        let frame = self.oracle.seek(cursor)?;
        let input_time_ms = frame.input_time_ms;
        let store_time_ms = frame.store_time_ms;
        let store_seq = frame.store_seq;
        let admission = frame.admission;
        let view = frame.view.clone();
        let raw_runs: Vec<(TaskId, S::Work)> = frame
            .effects
            .iter()
            .filter_map(|e| match e {
                Effect::Run { id, work } => Some((*id, work.clone())),
                _ => None,
            })
            .collect();
        let cancelled_ids: Vec<TaskId> = frame
            .effects
            .iter()
            .filter_map(|e| match e {
                Effect::Cancel { id } => Some(*id),
                _ => None,
            })
            .collect();
        // P1-4: Derive expected spawns strictly from post-step active task set!
        // Runs cancelled within the same batch are skipped by Engine and MUST NOT be awaited.
        let active_after = self.oracle.current_store().pending();
        let expected_spawns = raw_runs
            .into_iter()
            .filter(|(id, _)| active_after.contains(id))
            .collect();
        Ok(OracleStep {
            input_time_ms,
            store_time_ms,
            store_seq,
            admission,
            view,
            expected_spawns,
            cancelled_ids,
        })
    }

    fn retire_cancelled_in_scheduler(&self, ids: &[TaskId]) {
        if ids.is_empty() {
            return;
        }
        {
            let mut guard = self.scheduler.lock().unwrap_or_else(|e| e.into_inner());
            for &id in ids {
                if let Some(entry) = guard.tasks.get_mut(&id) {
                    entry.cancelled = true;
                    entry.reply_tx = None;
                }
                guard.completed_or_cancelled.insert(id);
            }
        }
        self.task_notify.notify_waiters();
    }

    #[cfg(feature = "host-bridge")]
    fn sync_host_refs(&mut self) {
        if let Some(tracker) = &mut self.host_tracker {
            let meta = self.engine.pending_meta();
            tracker.live_refs.clear();
            for item in meta.entries {
                tracker.live_refs.insert(item.task.id, item.task);
            }
        }
    }

    async fn wait_for_spawned_task(
        &self,
        id: TaskId,
        expected_work: &S::Work,
    ) -> Result<(), String> {
        #[cfg(feature = "host-bridge")]
        if let Some(tracker) = &self.host_tracker {
            if (tracker.select)(expected_work).is_some() {
                let pending = self.engine.pending();
                if pending.tasks.contains_key(&id) && pending.work.get(&id) == Some(expected_work) {
                    return Ok(());
                }
                return Err(format!(
                    "expected host-bridge Pending to contain task {id} with recorded work"
                ));
            }
        }

        for _ in 0..64 {
            {
                let guard = self.scheduler.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(entry) = guard.tasks.get(&id) {
                    if &entry.work != expected_work {
                        return Err(format!("task {id} spawned with mismatched work payload"));
                    }
                    return Ok(());
                }
            }
            yield_once().await;
        }
        Err(format!(
            "expected Engine to spawn task {id}, but it never arrived"
        ))
    }

    async fn drain_expected_commits(
        &mut self,
        expected_count: usize,
        cursor: usize,
        event_index: u64,
    ) -> Result<Vec<ObservedCommit<S::Intent, S::Reply>>, ReplayEnvError> {
        for _ in 0..256 {
            let len = self.commits.lock().unwrap_or_else(|e| e.into_inner()).len();
            if len >= expected_count {
                // Fence through the writer mailbox once so any synchronous follow-up commit
                // (e.g. unexpected recovery) is guaranteed visible before draining!
                let _ = self.engine.flight_recording_stats().await;
                break;
            }
            // Fence via writer mailbox or yield so finished driver messages are processed.
            if self.engine.flight_recording_stats().await.is_err() {
                break;
            }
            yield_once().await;
        }
        let drained: Vec<ObservedCommit<S::Intent, S::Reply>> = {
            let mut guard = self.commits.lock().unwrap_or_else(|e| e.into_inner());
            guard.drain(..).collect()
        };
        if drained.len() != expected_count {
            return Err(self.fail_diverged(
                cursor,
                event_index,
                format!("exactly {expected_count} writer commit(s)"),
                format!("{} writer commit(s)", drained.len()),
            ));
        }
        Ok(drained)
    }

    fn verify_observed_input_commit(
        &mut self,
        commit: &ObservedCommit<S::Intent, S::Reply>,
        cursor: usize,
        env: &RecordEnvelope<S::Intent, S::Reply>,
        oracle_frame: &OracleStep<S>,
    ) -> Result<(), ReplayEnvError> {
        let RecordEventPayload::Input {
            input: expected_input,
            ..
        } = &env.payload
        else {
            return Err(self.fail_diverged(
                cursor,
                env.event_index,
                "non-input envelope",
                "observed input commit",
            ));
        };
        let expected_time = oracle_frame
            .input_time_ms
            .unwrap_or(oracle_frame.store_time_ms);
        match commit {
            ObservedCommit::Input {
                input,
                input_time_ms,
                store_seq,
                admission,
            } => {
                if *input_time_ms != expected_time {
                    return Err(self.fail_diverged(
                        cursor,
                        env.event_index,
                        format!("input_time_ms={expected_time}"),
                        format!("input_time_ms={input_time_ms}"),
                    ));
                }
                if *store_seq != oracle_frame.store_seq {
                    return Err(self.fail_diverged(
                        cursor,
                        env.event_index,
                        format!("store_seq={}", oracle_frame.store_seq),
                        format!("store_seq={store_seq}"),
                    ));
                }
                if Some(*admission) != oracle_frame.admission {
                    return Err(self.fail_diverged(
                        cursor,
                        env.event_index,
                        format!("admission={:?}", oracle_frame.admission),
                        format!("admission={admission:?}"),
                    ));
                }
                if input != expected_input {
                    return Err(self.fail_diverged(
                        cursor,
                        env.event_index,
                        "committed input matching recorded envelope",
                        "divergent committed input payload",
                    ));
                }
                Ok(())
            }
            #[cfg(feature = "host-bridge")]
            ObservedCommit::TaskRetired { id, .. } => Err(self.fail_diverged(
                cursor,
                env.event_index,
                "Input commit",
                format!("unexpected TaskRetired({id}) commit"),
            )),
        }
    }

    /// Execute one caller-supplied `Intent` strictly if it matches the next recorded event (`R17`).
    pub async fn step_send(
        &mut self,
        intent: S::Intent,
    ) -> Result<ReplayEnvStep<S::View>, ReplayEnvError> {
        self.ensure_not_aborted()?;
        let next_cursor = self.cursor + 1;
        let (event_index, expected_intent) = match self.peek_next() {
            Ok(env) => match &env.payload {
                RecordEventPayload::Input {
                    input: Input::Send(expected),
                    ..
                } => (env.event_index, expected.clone()),
                RecordEventPayload::Input {
                    input: Input::Receive { id, .. },
                    ..
                } => {
                    let ev = env.event_index;
                    return Err(self.fail_diverged(
                        next_cursor,
                        ev,
                        format!("Input::Receive(task={id})"),
                        "unexpected Input::Send from caller",
                    ));
                }
                other => {
                    let ev = env.event_index;
                    return Err(self.fail_diverged(
                        next_cursor,
                        ev,
                        format!("non-send event ({:?})", std::mem::discriminant(other)),
                        "unexpected Input::Send from caller",
                    ));
                }
            },
            Err(ReplayEnvError::ScheduleDivergence(div)) => {
                self.aborted.store(true, Ordering::Release);
                self.engine.cancel();
                self.first_divergence = Some(div.clone());
                return Err(ReplayEnvError::ScheduleDivergence(div));
            }
            Err(other) => return Err(other),
        };
        if intent != expected_intent {
            return Err(self.fail_diverged(
                next_cursor,
                event_index,
                "recorded Input::Send payload",
                "mismatched live Input::Send payload",
            ));
        }
        self.step_next().await
    }

    /// Deliver one caller-supplied `(TaskId, Reply)` strictly if it matches the next recorded
    /// `Input::Receive` event in schedule order (`R17`).
    pub async fn step_reply(
        &mut self,
        task_id: TaskId,
        reply: S::Reply,
    ) -> Result<ReplayEnvStep<S::View>, ReplayEnvError> {
        self.ensure_not_aborted()?;
        let next_cursor = self.cursor + 1;
        let (event_index, expected_id, expected_reply) = match self.peek_next() {
            Ok(env) => match &env.payload {
                RecordEventPayload::Input {
                    input: Input::Receive { id, reply },
                    ..
                } => (env.event_index, *id, reply.clone()),
                RecordEventPayload::Input {
                    input: Input::Send(_),
                    ..
                } => {
                    let ev = env.event_index;
                    return Err(self.fail_diverged(
                        next_cursor,
                        ev,
                        "Input::Send",
                        format!("unexpected Input::Receive(task={task_id})"),
                    ));
                }
                other => {
                    let ev = env.event_index;
                    return Err(self.fail_diverged(
                        next_cursor,
                        ev,
                        format!("non-reply event ({:?})", std::mem::discriminant(other)),
                        format!("unexpected Input::Receive(task={task_id})"),
                    ));
                }
            },
            Err(ReplayEnvError::ScheduleDivergence(div)) => {
                self.aborted.store(true, Ordering::Release);
                self.engine.cancel();
                self.first_divergence = Some(div.clone());
                return Err(ReplayEnvError::ScheduleDivergence(div));
            }
            Err(other) => return Err(other),
        };
        if task_id != expected_id {
            return Err(self.fail_diverged(
                next_cursor,
                event_index,
                format!("Input::Receive(task={expected_id})"),
                format!("Input::Receive(task={task_id})"),
            ));
        }
        if reply != expected_reply {
            return Err(self.fail_diverged(
                next_cursor,
                event_index,
                format!("recorded Reply for task {expected_id}"),
                format!("mismatched live Reply for task {task_id}"),
            ));
        }
        self.step_next().await
    }

    /// Advance the real async [`Engine<S>`] by one recorded schedule step and verify exact
    /// commit-by-commit equivalence against the canonical [`ReplayPlayer<S>`] oracle.
    pub async fn step_next(&mut self) -> Result<ReplayEnvStep<S::View>, ReplayEnvError> {
        self.ensure_not_aborted()?;
        let next_cursor = self.cursor + 1;
        let env = self.peek_next()?.clone();
        let oracle_frame = self.oracle_snapshot_at(next_cursor)?;

        match &env.payload {
            RecordEventPayload::Input {
                input: Input::Send(intent),
                ..
            } => {
                let input_time = oracle_frame
                    .input_time_ms
                    .unwrap_or(oracle_frame.store_time_ms);
                self.set_clock_for_input(next_cursor, input_time)?;
                let decision = match self.engine.dispatch(intent.clone()).await {
                    Ok(d) => d,
                    Err(err) => {
                        return Err(self.fail_diverged(
                            next_cursor,
                            env.event_index,
                            "successful Engine::dispatch",
                            format!("ActorError::{err:?}"),
                        ));
                    }
                };
                self.retire_cancelled_in_scheduler(&oracle_frame.cancelled_ids);
                #[cfg(feature = "host-bridge")]
                self.sync_host_refs();

                let drained = self
                    .drain_expected_commits(1, next_cursor, env.event_index)
                    .await?;
                self.verify_observed_input_commit(&drained[0], next_cursor, &env, &oracle_frame)?;

                for (id, work) in &oracle_frame.expected_spawns {
                    if let Err(reason) = self.wait_for_spawned_task(*id, work).await {
                        return Err(self.fail_diverged(
                            next_cursor,
                            env.event_index,
                            format!("spawned active Effect::Run(task={id})"),
                            reason,
                        ));
                    }
                }
                let live_view = self.engine.snapshot().map(|p| p.view);
                if live_view.as_ref() != Some(&oracle_frame.view) {
                    return Err(self.fail_diverged(
                        next_cursor,
                        env.event_index,
                        "view matching L1a ReplaySession oracle",
                        "divergent live Engine view",
                    ));
                }
                self.cursor = next_cursor;
                Ok(ReplayEnvStep {
                    cursor: next_cursor,
                    event_index: env.event_index,
                    store_seq: decision.sequence,
                    admission: Some(decision.admission),
                    view: live_view,
                })
            }
            RecordEventPayload::Input {
                input: Input::Receive { id, reply },
                ..
            } => {
                let id = *id;
                let reply = reply.clone();
                let input_time = oracle_frame
                    .input_time_ms
                    .unwrap_or(oracle_frame.store_time_ms);
                self.set_clock_for_input(next_cursor, input_time)?;

                // P1-3: Check whether this task belongs to the host-bridge TaskRef table first!
                #[cfg(feature = "host-bridge")]
                let host_task_ref = self
                    .host_tracker
                    .as_ref()
                    .and_then(|h| h.live_refs.get(&id).copied());
                #[cfg(not(feature = "host-bridge"))]
                let host_task_ref: Option<()> = None;

                #[cfg(feature = "host-bridge")]
                if let Some(task_ref) = host_task_ref {
                    let decision = match self.engine.complete_and_acknowledge(task_ref, reply).await
                    {
                        Ok(d) => d,
                        Err(err) => {
                            return Err(self.fail_diverged(
                                next_cursor,
                                env.event_index,
                                format!("host Engine::complete_and_acknowledge(task={id})"),
                                format!("ActorError::{err:?}"),
                            ));
                        }
                    };
                    self.retire_cancelled_in_scheduler(&oracle_frame.cancelled_ids);
                    self.sync_host_refs();

                    let drained = self
                        .drain_expected_commits(1, next_cursor, env.event_index)
                        .await?;
                    self.verify_observed_input_commit(
                        &drained[0],
                        next_cursor,
                        &env,
                        &oracle_frame,
                    )?;
                    for (child_id, work) in &oracle_frame.expected_spawns {
                        if let Err(reason) = self.wait_for_spawned_task(*child_id, work).await {
                            return Err(self.fail_diverged(
                                next_cursor,
                                env.event_index,
                                format!("spawned follow-up Effect::Run(task={child_id})"),
                                reason,
                            ));
                        }
                    }
                    let live_view = self.engine.snapshot().map(|p| p.view);
                    if live_view.as_ref() != Some(&oracle_frame.view) {
                        return Err(self.fail_diverged(
                            next_cursor,
                            env.event_index,
                            "view matching L1a ReplaySession oracle after host reply",
                            "divergent live Engine view after host reply",
                        ));
                    }
                    self.cursor = next_cursor;
                    return Ok(ReplayEnvStep {
                        cursor: next_cursor,
                        event_index: env.event_index,
                        store_seq: decision.sequence,
                        admission: Some(decision.admission),
                        view: live_view,
                    });
                }
                let _ = host_task_ref;

                // One-shot private driver task path.
                let tx_opt = {
                    let mut guard = self.scheduler.lock().unwrap_or_else(|e| e.into_inner());
                    guard.tasks.get_mut(&id).and_then(|t| t.reply_tx.take())
                };
                let Some(tx) = tx_opt else {
                    return Err(self.fail_diverged(
                        next_cursor,
                        env.event_index,
                        format!("spawned active task {id} awaiting reply"),
                        format!("task {id} was not spawned or already completed"),
                    ));
                };

                // Detect R14: InvalidReply followed immediately by deterministic failure_reply
                // applied within the same Writer::finish_driver turn.
                let paired_recovery = if oracle_frame.admission == Some(Admission::InvalidReply)
                    && self.failure_reply_configured
                {
                    self.oracle
                        .events()
                        .get(next_cursor)
                        .cloned()
                        .filter(|next_env| {
                            matches!(
                                next_env.payload,
                                RecordEventPayload::Input {
                                    input: Input::Receive { id: next_id, .. },
                                    ..
                                } if next_id == id
                            )
                        })
                } else {
                    None
                };

                if tx.send(Ok(reply)).is_err() {
                    return Err(self.fail_diverged(
                        next_cursor,
                        env.event_index,
                        format!("open reply channel for task {id}"),
                        format!("task {id} driver cancelled before reply delivery"),
                    ));
                }

                // Wait until the driver future has finished & posted its reply to Writer.
                loop {
                    let notified = self.task_notify.notified();
                    let done = {
                        let guard = self.scheduler.lock().unwrap_or_else(|e| e.into_inner());
                        guard.completed_or_cancelled.contains(&id)
                    };
                    if done {
                        break;
                    }
                    notified.await;
                }

                let expected_commits = if paired_recovery.is_some() { 2 } else { 1 };
                let drained = self
                    .drain_expected_commits(expected_commits, next_cursor, env.event_index)
                    .await?;

                // P1-2: Verify EVERY real commit produced by Writer — BOTH the first attempt
                // AND the exact recovery timestamp, store_seq, admission, and payload!
                self.verify_observed_input_commit(&drained[0], next_cursor, &env, &oracle_frame)?;

                let (final_cursor, final_ev_idx, final_frame) =
                    if let Some(rec_env) = paired_recovery {
                        let rec_cursor = next_cursor + 1;
                        let rec_frame = self.oracle_snapshot_at(rec_cursor)?;
                        self.verify_observed_input_commit(
                            &drained[1],
                            rec_cursor,
                            &rec_env,
                            &rec_frame,
                        )?;
                        (rec_cursor, rec_env.event_index, rec_frame)
                    } else {
                        (next_cursor, env.event_index, oracle_frame)
                    };

                self.retire_cancelled_in_scheduler(&final_frame.cancelled_ids);
                #[cfg(feature = "host-bridge")]
                self.sync_host_refs();

                for (child_id, work) in &final_frame.expected_spawns {
                    if let Err(reason) = self.wait_for_spawned_task(*child_id, work).await {
                        return Err(self.fail_diverged(
                            final_cursor,
                            final_ev_idx,
                            format!("spawned follow-up Effect::Run(task={child_id})"),
                            reason,
                        ));
                    }
                }

                let live_view = self.engine.snapshot().map(|p| p.view);
                if live_view.as_ref() != Some(&final_frame.view) {
                    return Err(self.fail_diverged(
                        final_cursor,
                        final_ev_idx,
                        "view matching L1a ReplaySession oracle after reply",
                        "divergent live Engine view after reply",
                    ));
                }

                self.cursor = final_cursor;
                Ok(ReplayEnvStep {
                    cursor: final_cursor,
                    event_index: final_ev_idx,
                    store_seq: final_frame.store_seq,
                    admission: final_frame.admission,
                    view: live_view,
                })
            }
            #[cfg(feature = "host-bridge")]
            RecordEventPayload::TaskRetired { id } => {
                let id = *id;
                let task_ref = self
                    .host_tracker
                    .as_ref()
                    .and_then(|h| h.live_refs.get(&id).copied())
                    .or_else(|| {
                        self.engine
                            .unacknowledged_cancellations()
                            .into_iter()
                            .find(|t| t.id == id)
                    });
                let Some(task_ref) = task_ref else {
                    return Err(self.fail_diverged(
                        next_cursor,
                        env.event_index,
                        format!("cancel-requested host TaskRef for task {id}"),
                        format!("no tracked host TaskRef found for task {id}"),
                    ));
                };
                if !self.engine.acknowledge_cancelled(task_ref) {
                    return Err(self.fail_diverged(
                        next_cursor,
                        env.event_index,
                        format!("acknowledge_cancelled(task={id}) == true"),
                        "acknowledge_cancelled returned false",
                    ));
                }
                self.sync_host_refs();
                // Note: Writer applies queued `retire_in_store` before the next transition (or on Drop).
                // Keep commit stream clean: no unexpected input commit occurred here.
                self.cursor = next_cursor;
                Ok(ReplayEnvStep {
                    cursor: next_cursor,
                    event_index: env.event_index,
                    store_seq: oracle_frame.store_seq,
                    admission: None,
                    view: self.engine.snapshot().map(|p| p.view),
                })
            }
            #[cfg(not(feature = "host-bridge"))]
            RecordEventPayload::TaskRetired { .. } => {
                self.aborted.store(true, Ordering::Release);
                self.engine.cancel();
                Err(ReplayEnvError::UnsupportedTapeSchedule(
                    "TaskRetired requires host-bridge mode",
                ))
            }
            RecordEventPayload::TasksRetired => {
                self.aborted.store(true, Ordering::Release);
                self.engine.cancel();
                Err(ReplayEnvError::UnsupportedTapeSchedule(
                    "bulk TasksRetired is not driven by Engine L2 harness",
                ))
            }
            RecordEventPayload::SessionEnded { reason } => {
                let reason = *reason;
                // P1-5: Match recorded termination semantics against actual shutdown report.
                match reason {
                    EndReason::GracefulClose => {
                        let report = self.engine.begin_close().wait().await;
                        if !report.is_clean() {
                            return Err(self.fail_diverged(
                                next_cursor,
                                env.event_index,
                                "clean GracefulClose CloseReport",
                                format!("non-clean CloseReport: {report:?}"),
                            ));
                        }
                    }
                    EndReason::Cancelled | EndReason::Dropped => {
                        let _ = self.engine.shutdown().await;
                    }
                    EndReason::DriverFault | EndReason::Revoked => {
                        return Err(ReplayEnvError::UnsupportedTapeSchedule(
                            "unsupported SessionEnded reason",
                        ));
                    }
                }
                self.cursor = next_cursor;
                Ok(ReplayEnvStep {
                    cursor: next_cursor,
                    event_index: env.event_index,
                    store_seq: oracle_frame.store_seq,
                    admission: None,
                    view: self.engine.snapshot().map(|p| p.view),
                })
            }
        }
    }

    /// Execute all remaining recorded steps through the real async [`Engine<S>`] and verify
    /// terminal canonical state hash parity against the verified recorded digest (P1-1 / P1-5).
    pub async fn run_to_end(&mut self) -> Result<ReplayEnvReport, ReplayEnvError> {
        while self.cursor < self.oracle.len() {
            let next_is_session_end = matches!(
                self.oracle.events().get(self.cursor).map(|e| &e.payload),
                Some(RecordEventPayload::SessionEnded { .. })
            );
            if next_is_session_end {
                // Export live Engine tape right before closing so terminal canonical Store hash
                // is verified against the recorded digest before Writer drops!
                let live_hash = self.capture_live_state_hash().await?;
                self.step_next().await?;
                if self.cursor != self.oracle.len() {
                    return Err(self.fail_diverged(
                        self.cursor,
                        0,
                        format!("all {} events consumed", self.oracle.len()),
                        format!("stopped early at cursor {}", self.cursor),
                    ));
                }
                return self.check_terminal_hash(live_hash);
            }
            self.step_next().await?;
        }
        self.verify_terminal_state().await
    }

    async fn capture_live_state_hash(&self) -> Result<[u8; 32], ReplayEnvError> {
        self.ensure_not_aborted()?;
        let live_tape = self
            .engine
            .export_flight_tape(None, TapeMeta::default())
            .await?;
        Ok(live_tape
            .header
            .end_state_hash
            .ok_or(FlightError::InvalidFormat("missing live end_state_hash"))?)
    }

    fn check_terminal_hash(
        &mut self,
        actual_hash: [u8; 32],
    ) -> Result<ReplayEnvReport, ReplayEnvError> {
        if self.cursor != self.oracle.len() {
            return Err(self.fail_diverged(
                self.cursor,
                0,
                format!("complete replay cursor=={}", self.oracle.len()),
                format!("partial cursor=={}", self.cursor),
            ));
        }
        let _ = self.oracle.seek(self.cursor)?;
        let oracle_hash = hash_store_canonical(self.oracle.current_store())?;
        // P1-1: Verify BOTH recorded digest AND canonical oracle digest match live Engine!
        if self.recorded_end_state_hash != actual_hash || oracle_hash != actual_hash {
            return Err(ReplayEnvError::TerminalStateMismatch {
                expected_hash: self.recorded_end_state_hash,
                actual_hash,
            });
        }
        Ok(ReplayEnvReport {
            executed_events: self.cursor,
            expected_end_state_hash: self.recorded_end_state_hash,
            actual_end_state_hash: actual_hash,
        })
    }

    /// Verify that the live async [`Engine<S>`] has completed all recorded events and its
    /// canonical `Store<S>` hash matches the verified recorded terminal digest.
    pub async fn verify_terminal_state(&mut self) -> Result<ReplayEnvReport, ReplayEnvError> {
        let actual_hash = self.capture_live_state_hash().await?;
        self.check_terminal_hash(actual_hash)
    }
}
