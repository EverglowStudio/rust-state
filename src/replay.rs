//! Bounded QA recordings. No disk access, executors or telemetry sinks.
use super::{Feature, Input, Store, Transition, TransitionOf};
use std::{collections::VecDeque, num::NonZeroUsize};

const FORMAT: u32 = 2;

#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
struct Frame<S, T> {
    transition: T,
    after: Store<S>,
}

/// Contains raw inputs and full private state. Only for trusted synthetic QA data.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Tape<S, T> {
    format: u32,
    schema: String,
    checkpoint: Store<S>,
    end_seq: u64,
    frames: VecDeque<Frame<S, T>>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Mismatch {
    Format,
    Schema,
    Incomplete,
    Checkpoint,
    Sequence(u64),
    Admission(u64),
    Effects(u64),
    Facts(u64),
    State(u64),
    View(u64),
    Metrics(u64),
    Unfinished(u64),
}

pub type Recording<S> = Tape<S, TransitionOf<S>>;

/// Explicit QA wrapper. Normal Store dispatch never clones the full state.
pub struct Recorder<S: Feature> {
    store: Store<S>,
    limit: NonZeroUsize,
    tape: Recording<S>,
}

impl<S> Recorder<S>
where
    S: Feature + Clone,
    TransitionOf<S>: Clone,
{
    pub fn new(initial: S, limit: NonZeroUsize) -> Self {
        let store = Store::new(initial);
        Self {
            tape: Tape {
                format: FORMAT,
                schema: S::SCHEMA.to_owned(),
                checkpoint: store.clone(),
                end_seq: 0,
                frames: VecDeque::new(),
            },
            store,
            limit,
        }
    }

    pub fn state(&self) -> &S {
        self.store.state()
    }

    pub fn dispatch(&mut self, input: Input<S::Intent, S::Reply>) -> TransitionOf<S> {
        self.dispatch_at(self.store.time_ms, input)
    }

    pub fn dispatch_at(
        &mut self,
        time_ms: u64,
        input: Input<S::Intent, S::Reply>,
    ) -> TransitionOf<S> {
        let tx = self.store.dispatch_at(time_ms, input);
        if self.tape.frames.len() == self.limit.get() {
            self.tape.checkpoint = self.tape.frames.pop_front().unwrap().after;
        }
        self.tape.end_seq = tx.step.seq;
        self.tape.frames.push_back(Frame {
            transition: tx.clone(),
            after: self.store.clone(),
        });
        tx
    }

    pub fn finish(self) -> Recording<S> {
        self.tape
    }
}

impl<S, T> Tape<S, T> {
    pub fn steps(&self) -> usize {
        self.frames.len()
    }
    pub fn checkpoint_seq(&self) -> u64 {
        self.checkpoint.seq
    }
    pub fn transitions(&self) -> impl Iterator<Item = &T> {
        self.frames.iter().map(|frame| &frame.transition)
    }
}

impl<S, I, R, W, F, V, M> Tape<S, Transition<I, R, W, F, V, M>>
where
    S: Feature<Intent = I, Reply = R, Work = W, Fact = F, View = V, Metric = M> + Clone + PartialEq,
    I: Clone,
    R: Clone,
    W: PartialEq,
    F: PartialEq,
    V: PartialEq,
    M: PartialEq,
{
    /// Strict completion for CI. Use replay_prefix to inspect an interrupted session.
    pub fn replay(&self) -> Result<S, Mismatch> {
        let store = self.verify()?;
        if !store.pending().is_empty() {
            return Err(Mismatch::Unfinished(store.seq));
        }
        Ok(store.state)
    }

    pub fn replay_prefix(&self) -> Result<S, Mismatch> {
        self.verify().map(|store| store.state)
    }

    fn verify(&self) -> Result<Store<S>, Mismatch> {
        if self.format != FORMAT {
            return Err(Mismatch::Format);
        }
        if self.schema != S::SCHEMA {
            return Err(Mismatch::Schema);
        }
        if self.end_seq.checked_sub(self.checkpoint.seq) != Some(self.frames.len() as u64) {
            return Err(Mismatch::Incomplete);
        }
        let mut store = self.checkpoint.clone();
        if store
            .tasks
            .active
            .iter()
            .any(|id| !(1..=store.tasks.last).contains(id))
            || (store.seq == 0 && (store.tasks.last != 0 || store.time_ms != 0))
            || store.tasks.last == u64::MAX
        {
            return Err(Mismatch::Checkpoint);
        }
        for frame in &self.frames {
            let expected = &frame.transition;
            let actual = store.dispatch_at(expected.step.time_ms, expected.input.clone());
            let step = actual.step;
            let seq = step.seq;
            if seq != expected.step.seq || seq != frame.after.seq {
                return Err(Mismatch::Sequence(seq));
            }
            if step.admission != expected.step.admission {
                return Err(Mismatch::Admission(seq));
            }
            if step.effects != expected.step.effects {
                return Err(Mismatch::Effects(seq));
            }
            if step.facts != expected.step.facts {
                return Err(Mismatch::Facts(seq));
            }
            if store.state != frame.after.state
                || store.tasks != frame.after.tasks
                || store.time_ms != frame.after.time_ms
            {
                return Err(Mismatch::State(seq));
            }
            if actual.view != expected.view {
                return Err(Mismatch::View(seq));
            }
            if actual.metrics != expected.metrics {
                return Err(Mismatch::Metrics(seq));
            }
        }
        Ok(store)
    }
}
