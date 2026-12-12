//! Single-writer state machine. The host executes commands after a transition.
//! The library never schedules a task, reads a clock or calls an analytics SDK.
#![forbid(unsafe_code)]

mod metrics;
mod replay;
mod testing;
use std::collections::BTreeSet;

pub use metrics::{Batch, Metrics};
pub use replay::{Mismatch, Recorder, Recording, Tape};
pub use testing::TestStore;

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

/// The implementing value is the entire application state for this store.
pub trait Feature: Sized {
    type Intent;
    type Reply;
    type Work;
    type Fact;

    /// Stable name plus rules revision, checked before replay.
    const SCHEMA: &'static str;

    /// Validate a still-active task before consuming it. A rejected reply leaves it active.
    fn accepts(&self, _id: TaskId, _reply: &Self::Reply) -> bool {
        true
    }

    /// Pure, synchronous transition. Supply time, randomness and I/O as inputs.
    fn reduce(
        &mut self,
        input: Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    );
}

#[derive(Default)]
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

    pub fn send(&mut self, intent: S::Intent) -> Step<S::Work, S::Fact> {
        self.dispatch(Input::Send(intent))
    }

    pub fn receive(&mut self, id: TaskId, reply: S::Reply) -> Step<S::Work, S::Fact> {
        self.dispatch(Input::Receive { id, reply })
    }

    pub fn dispatch(&mut self, input: Input<S::Intent, S::Reply>) -> Step<S::Work, S::Fact> {
        self.dispatch_at(self.time_ms, input)
    }

    /// Supply elapsed time when the domain needs deadlines or duration buckets.
    /// Time never advances implicitly, and timers are ordinary one-shot effects.
    pub fn dispatch_at(
        &mut self,
        time_ms: u64,
        input: Input<S::Intent, S::Reply>,
    ) -> Step<S::Work, S::Fact> {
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
                input,
                &mut Context {
                    tasks: &mut self.tasks,
                    step: &mut step,
                },
            );
        }
        step
    }
}
