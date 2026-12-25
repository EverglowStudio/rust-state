//! Use [`Store`] to handle each transition yourself, or [`run_operation`] to drive
//! one serial request on your executor. The host supplies all I/O and time.
//!
//! Enable `runtime` for shared in-flight calls and actor-backed subscriptions.
//! Enable `serde` for typed test assertions or `qa` for bounded synthetic recordings.
#![forbid(unsafe_code)]

mod debounce;
mod hub;
#[cfg(feature = "list")]
mod list;
mod metrics;
mod operation;
#[cfg(feature = "recording-core")]
pub mod recording;
mod replay;
#[cfg(feature = "runtime-core")]
mod runtime;
mod subscription;
mod testing;
use std::collections::{BTreeMap, BTreeSet};

pub use debounce::{DebounceDeadline, DebounceSlot};
pub use hub::{DispatchBatch, Hub};
#[cfg(feature = "list")]
pub use list::{
    ByKey, ByRef, Change, Delta, IndexedProjection, IndexedRows, KeyExtractor, ListSegment,
    ListUpdate, ProjectedFrame, ProjectionDelta, RevisionError, SliceSegment,
};
#[cfg(feature = "runtime-core")]
pub use metrics::RuntimeCounters;
pub use metrics::{Batch, MetricPermit, Metrics, SharedMetrics};
pub use operation::{
    Operation, OperationContext, OperationError, OperationStep, Serial, run_operation,
    run_operation_planned,
};
#[cfg(feature = "qa")]
pub use replay::qa::{QaLimits, QaMode, QaRecorder, QaTape};
pub use replay::{Divergence, InputKind, Mismatch, Recorder, Recording, Tape, TraceStep};
#[cfg(feature = "runtime-core")]
pub use runtime::*;
#[cfg(feature = "runtime-core")]
pub use rust_runtime::{BoxFuture, BoxStream, SendOutsideWasm, SyncOutsideWasm, actor::ActorError};
pub use subscription::Scope;
#[cfg(feature = "subscriptions")]
pub use subscription::{
    ExclusiveSubscriptions, StaleDrain, Subscription, SubscriptionChanges, Subscriptions,
};
pub use testing::{Check, Expected, TaskSnapshot, TestStore, check};
#[cfg(feature = "testing-explore")]
pub use testing::{FailureScript, Fields, Scenario, ScenarioExpected, Scheduled, explore};

/// Unique within a store. Never route a reply to another session.
pub type TaskId = u64;

/// External intents (including unsolicited pushes) and one-shot task completions.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub enum Input<I, R> {
    Send(I),
    Receive { id: TaskId, reply: R },
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub enum Effect<W> {
    Run {
        id: TaskId,
        work: W,
    },
    Cancel {
        id: TaskId,
    },
    /// A replaceable instruction. No task is allocated and no reply is expected.
    Notify {
        work: W,
    },
}

/// Admission is part of the replay oracle. Only Applied invokes the reducer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Admission {
    Applied,
    Stale,
    UnknownTask,
    InvalidReply,
    TimeWentBack,
    /// No commit was made. Finish outstanding handoffs before retrying.
    Busy,
}

/// Ordered commands and accepted business facts, never executable callbacks.
#[must_use = "execute or explicitly inspect the commands and facts"]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Step<W, F> {
    pub seq: u64,
    pub time_ms: u64,
    pub admission: Admission,
    pub effects: Vec<Effect<W>>,
    pub facts: Vec<F>,
}

/// One decision shared by publication, execution, testing and QA. Only the
/// allowlisted metrics leave through the analytics channel. Input may contain PII.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Transition<I, R, W, F, V, M> {
    pub input: Input<I, R>,
    pub step: Step<W, F>,
    pub view: V,
    pub metrics: Vec<M>,
}

pub type TransitionOf<S> = Transition<
    <S as Feature>::Intent,
    <S as Feature>::Reply,
    <S as Feature>::Work,
    <S as Feature>::Fact,
    <S as Feature>::View,
    <S as Feature>::Metric,
>;

/// The implementing value is the entire application state for this store.
pub trait Feature: Sized {
    type Intent;
    type Reply;
    type Work;
    type Fact;
    type View;
    type Metric;

    /// Minimal evidence retained until the task is retired. Keep I/O and private
    /// request bodies in the driver. Pure input features can use Infallible.
    type ExpectedReply: Clone + std::fmt::Debug + Eq;
    fn expected(work: &Self::Work) -> Self::ExpectedReply;

    /// Read-only product projections. Use () for headless features.
    fn view(&self) -> Self::View;

    /// Pure allowlist projection for applied inputs only. No SDK calls here.
    fn metrics(
        &self,
        _input: &Input<Self::Intent, Self::Reply>,
        _step: &Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        Vec::new()
    }

    /// Stable name plus rules revision, checked before replay.
    const SCHEMA: &'static str;

    /// Validate a still-active task before consuming it. A rejection leaves the
    /// task active in a Store. An Engine driver only replies once, so a rejected
    /// reply requires a separate failure reply or a terminal writer failure.
    /// Model expected business failures as valid replies.
    fn accepts(&self, id: TaskId, expected: &Self::ExpectedReply, reply: &Self::Reply) -> bool;

    /// Optional product invariant shared by deterministic tests and replay.
    /// Errors are static field paths, never raw values or identifiers.
    fn check(&self) -> Result<(), &'static str> {
        Ok(())
    }

    /// Pure, synchronous transition. Supply time, randomness and I/O as inputs.
    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    );
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
struct Tasks {
    last: TaskId,
    active: BTreeSet<TaskId>,
    draining: BTreeSet<TaskId>,
}

/// A borrowed output buffer. No access to executors or previous results.
pub struct Context<'a, W, F> {
    tasks: &'a mut Tasks,
    step: &'a mut Step<W, F>,
}

impl<W, F> Context<'_, W, F> {
    /// Elapsed logical time supplied by the owner. Replays use the recorded value.
    pub fn now_ms(&self) -> u64 {
        self.step.time_ms
    }

    /// Schedule one completion. A stream should send distinct external intents.
    pub fn run(&mut self, work: W) -> TaskId {
        self.tasks.last = self.tasks.last.checked_add(1).expect("task ID exhausted");
        let id = self.tasks.last;
        self.tasks.active.insert(id);
        self.step.effects.push(Effect::Run { id, work });
        id
    }

    /// Replace the task in this feature-owned slot, cancelling it before the new run.
    /// Clear the slot when handling its reply. Other slots are unaffected.
    pub fn run_latest(&mut self, slot: &mut Option<TaskId>, work: W) -> TaskId {
        self.cancel_slot(slot);
        let id = self.run(work);
        *slot = Some(id);
        id
    }

    /// Clear a slot managed by [`Self::run_latest`]. Only a still-active task
    /// emits a cancel effect. Repeated cancellation is a no-op.
    pub fn cancel_slot(&mut self, slot: &mut Option<TaskId>) {
        if let Some(id) = slot.take() {
            self.cancel(id);
        }
    }

    /// Retire before notifying the executor, so even a racing reply is harmless.
    pub fn cancel(&mut self, id: TaskId) {
        self.retire(id);
    }

    fn retire(&mut self, id: TaskId) -> bool {
        if !self.tasks.active.remove(&id) {
            return false;
        }
        self.step.effects.push(Effect::Cancel { id });
        true
    }

    /// Stop accepting replies now, retain the slot until actual cleanup.
    pub fn drain(&mut self, id: TaskId) {
        if self.retire(id) {
            self.tasks.draining.insert(id);
        }
    }

    /// Return true exactly once, and only for an outstanding cleanup.
    pub fn drained(&mut self, id: TaskId) -> bool {
        self.tasks.draining.remove(&id)
    }

    /// Deliver a disposable hint in effect order, without an active task.
    pub fn notify(&mut self, work: W) {
        self.step.effects.push(Effect::Notify { work });
    }

    pub fn fact(&mut self, fact: F) {
        self.step.facts.push(fact);
    }
}

/// One owner serializes inputs. Only the reducer gets mutable state access.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(
        deny_unknown_fields,
        bound(
            serialize = "S: serde::Serialize, S::ExpectedReply: serde::Serialize",
            deserialize = "S: serde::Deserialize<'de>, S::ExpectedReply: serde::Deserialize<'de>"
        )
    )
)]
pub struct Store<S: Feature> {
    state: S,
    expected: BTreeMap<TaskId, S::ExpectedReply>,
    seq: u64,
    time_ms: u64,
    tasks: Tasks,
}

impl<S: Feature> Store<S> {
    /// Start at a fresh session boundary with no outstanding tasks.
    pub fn new(state: S) -> Self {
        Self {
            state,
            expected: BTreeMap::new(),
            seq: 0,
            time_ms: 0,
            tasks: Tasks::default(),
        }
    }

    pub fn state(&self) -> &S {
        &self.state
    }

    pub fn into_state(self) -> S {
        self.state
    }

    #[cfg(feature = "recording-core")]
    pub(crate) fn retire_task_for_replay(&mut self, id: TaskId) {
        self.tasks.active.remove(&id);
        self.expected.remove(&id);
    }

    #[cfg(feature = "recording-core")]
    pub(crate) fn retire_tasks_for_replay(&mut self) {
        self.tasks.active.clear();
        self.expected.clear();
    }

    #[cfg(feature = "recording-core")]
    pub(crate) fn last_task_id(&self) -> TaskId {
        self.tasks.last
    }

    pub fn pending(&self) -> &BTreeSet<TaskId> {
        &self.tasks.active
    }

    pub fn draining(&self) -> &BTreeSet<TaskId> {
        &self.tasks.draining
    }

    pub fn expected(&self, id: TaskId) -> Option<&S::ExpectedReply> {
        self.expected.get(&id)
    }

    pub fn time_ms(&self) -> u64 {
        self.time_ms
    }

    pub fn sequence(&self) -> u64 {
        self.seq
    }

    /// Validate task bookkeeping and the product's optional invariant.
    pub fn check(&self) -> Result<(), &'static str> {
        if self.tasks.active.iter().ne(self.expected.keys()) {
            return Err("tasks.expected");
        }
        if !self.tasks.active.is_disjoint(&self.tasks.draining) {
            return Err("tasks.draining");
        }
        if self
            .tasks
            .active
            .iter()
            .chain(&self.tasks.draining)
            .any(|id| !(1..=self.tasks.last).contains(id))
        {
            return Err("tasks.id");
        }
        self.state.check()
    }

    /// Send at the current logical time. Use [`Self::dispatch_at`] to advance it.
    pub fn send(&mut self, intent: S::Intent) -> TransitionOf<S> {
        self.dispatch(Input::Send(intent))
    }

    /// Complete a task at the current logical time. For a timer, pass the elapsed
    /// time and [`Input::Receive`] to [`Self::dispatch_at`] instead.
    pub fn receive(&mut self, id: TaskId, reply: S::Reply) -> TransitionOf<S> {
        self.dispatch(Input::Receive { id, reply })
    }

    pub fn dispatch(&mut self, input: Input<S::Intent, S::Reply>) -> TransitionOf<S> {
        self.dispatch_at(self.time_ms, input)
    }

    /// Supply elapsed time when the domain needs deadlines or duration buckets.
    /// Time never advances implicitly, and timers are ordinary one-shot effects.
    pub fn dispatch_at(
        &mut self,
        time_ms: u64,
        input: Input<S::Intent, S::Reply>,
    ) -> TransitionOf<S> {
        self.transition(time_ms, input, true)
    }

    fn transition(
        &mut self,
        time_ms: u64,
        input: Input<S::Intent, S::Reply>,
        collect_metrics: bool,
    ) -> TransitionOf<S> {
        let step = self.step_at(time_ms, &input);
        let metrics = if collect_metrics && step.admission == Admission::Applied {
            self.state.metrics(&input, &step)
        } else {
            Vec::new()
        };
        Transition {
            input,
            step,
            view: self.state.view(),
            metrics,
        }
    }

    /// The single commit path. Headless owners need not project views or metrics.
    pub fn step_at(
        &mut self,
        time_ms: u64,
        input: &Input<S::Intent, S::Reply>,
    ) -> Step<S::Work, S::Fact> {
        self.step_with(time_ms, input, S::reduce)
    }

    fn step_with(
        &mut self,
        time_ms: u64,
        input: &Input<S::Intent, S::Reply>,
        reduce: impl FnOnce(&mut S, &Input<S::Intent, S::Reply>, &mut Context<S::Work, S::Fact>),
    ) -> Step<S::Work, S::Fact> {
        self.seq = self.seq.checked_add(1).expect("input sequence exhausted");
        let admission = match input {
            _ if time_ms < self.time_ms => Admission::TimeWentBack,
            Input::Send(_) => Admission::Applied,
            Input::Receive { id, .. } if !(1..=self.tasks.last).contains(id) => {
                Admission::UnknownTask
            }
            Input::Receive { id, .. } if !self.tasks.active.contains(id) => Admission::Stale,
            Input::Receive { id, reply } => match self.expected.entry(*id) {
                std::collections::btree_map::Entry::Occupied(entry)
                    if self.state.accepts(*id, entry.get(), reply) =>
                {
                    entry.remove();
                    self.tasks.active.remove(id);
                    Admission::Applied
                }
                _ => Admission::InvalidReply,
            },
        };
        let mut step = Step {
            seq: self.seq,
            time_ms,
            admission,
            effects: Vec::new(),
            facts: Vec::new(),
        };
        if admission == Admission::Applied {
            self.time_ms = time_ms;
            reduce(
                &mut self.state,
                input,
                &mut Context {
                    tasks: &mut self.tasks,
                    step: &mut step,
                },
            );
            for effect in &step.effects {
                match effect {
                    Effect::Run { id, work } if self.tasks.active.contains(id) => {
                        self.expected.insert(*id, S::expected(work));
                    }
                    Effect::Cancel { id } => {
                        self.expected.remove(id);
                    }
                    Effect::Run { .. } | Effect::Notify { .. } => {}
                }
            }
        }
        step
    }
}
