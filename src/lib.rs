//! Use [`Store`] to handle each transition yourself, or [`run_operation`] to drive
//! one serial request on your executor. The host supplies all I/O and time.
//!
//! Enable `runtime` for shared in-flight calls and actor-backed subscriptions.
//! Enable `serde` independently for serializable transitions and QA recordings.
#![forbid(unsafe_code)]

mod metrics;
mod operation;
mod replay;
#[cfg(feature = "runtime")]
mod runtime;
mod testing;
use std::collections::BTreeSet;

pub use metrics::{Batch, Metrics, SharedMetrics};
pub use operation::{OperationError, run_operation};
pub use replay::{Divergence, InputKind, Mismatch, Recorder, Recording, Tape, TraceStep};
#[cfg(feature = "runtime")]
pub use runtime::{Calls, Completion, Engine, Published, RuntimeFeature};
#[cfg(feature = "runtime")]
pub use rust_runtime::{BoxFuture, BoxStream, SendOutsideWasm, SyncOutsideWasm, actor::ActorError};
pub use testing::{Expected, TestStore};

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
    Run { id: TaskId, work: W },
    Cancel { id: TaskId },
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
    /// reply stops its writer. Model expected failures as valid replies.
    fn accepts(&self, _id: TaskId, _reply: &Self::Reply) -> bool {
        true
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
        if self.tasks.active.remove(&id) {
            self.step.effects.push(Effect::Cancel { id });
        }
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
    serde(deny_unknown_fields)
)]
pub struct Store<S> {
    state: S,
    seq: u64,
    time_ms: u64,
    tasks: Tasks,
}

impl<S: Feature> Store<S> {
    /// Start at a fresh session boundary with no outstanding tasks.
    pub fn new(state: S) -> Self {
        Self {
            state,
            seq: 0,
            time_ms: 0,
            tasks: Tasks::default(),
        }
    }

    pub fn state(&self) -> &S {
        &self.state
    }

    pub fn pending(&self) -> &BTreeSet<TaskId> {
        &self.tasks.active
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
        self.seq = self.seq.checked_add(1).expect("input sequence exhausted");
        let admission = match &input {
            _ if time_ms < self.time_ms => Admission::TimeWentBack,
            Input::Send(_) => Admission::Applied,
            Input::Receive { id, .. } if !(1..=self.tasks.last).contains(id) => {
                Admission::UnknownTask
            }
            Input::Receive { id, .. } if !self.tasks.active.contains(id) => Admission::Stale,
            Input::Receive { id, reply } if !self.state.accepts(*id, reply) => {
                Admission::InvalidReply
            }
            Input::Receive { id, .. } => {
                self.tasks.active.remove(id);
                Admission::Applied
            }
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
            self.state.reduce(
                &input,
                &mut Context {
                    tasks: &mut self.tasks,
                    step: &mut step,
                },
            );
        }
        let metrics = if admission == Admission::Applied {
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
}
