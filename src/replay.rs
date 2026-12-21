//! Bounded QA recordings. No disk access, executors or telemetry sinks.
use super::{Admission, Effect, Feature, Input, Store, Transition, TransitionOf};
use std::{collections::VecDeque, fmt, num::NonZeroUsize};

#[cfg(test)]
mod tests;

pub(crate) const FORMAT: u32 = 3;

#[derive(Clone)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(
        deny_unknown_fields,
        bound(
            serialize = "Store<S>: serde::Serialize, T: serde::Serialize",
            deserialize = "Store<S>: serde::Deserialize<'de>, T: serde::Deserialize<'de>"
        )
    )
)]
struct Frame<S: Feature, T> {
    transition: T,
    after: Store<S>,
}

/// Contains raw inputs and full private state. Only for trusted synthetic QA data.
#[derive(Clone)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(
        deny_unknown_fields,
        bound(
            serialize = "Store<S>: serde::Serialize, T: serde::Serialize",
            deserialize = "Store<S>: serde::Deserialize<'de>, T: serde::Deserialize<'de>"
        )
    )
)]
pub struct Tape<S: Feature, T> {
    format: u32,
    schema: String,
    checkpoint: Store<S>,
    end_seq: u64,
    frames: VecDeque<Frame<S, T>>,
}

impl<S: Feature, T> fmt::Debug for Tape<S, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tape")
            .field("checkpoint_seq", &self.checkpoint_seq())
            .field("steps", &self.steps())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum InputKind {
    Send,
    Receive,
}

/// Structural counts from one recorded step. Contains no payloads or task IDs.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct TraceStep {
    pub seq: u64,
    pub input: InputKind,
    pub admission: Admission,
    pub runs: usize,
    pub cancels: usize,
    pub notifications: usize,
    pub draining: usize,
    pub facts: usize,
    pub metrics: usize,
    pub pending: usize,
}

impl fmt::Display for TraceStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "step {} {:?} {:?} runs={} cancels={} facts={} metrics={} pending={}",
            self.seq,
            self.input,
            self.admission,
            self.runs,
            self.cancels,
            self.facts,
            self.metrics,
            self.pending
        )
    }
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

/// First strict replay failure. Paths use framework field names and zero-based
/// list positions only. Feature-defined values, including map keys, are opaque.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Divergence {
    pub mismatch: Mismatch,
    pub path: String,
}

impl Mismatch {
    fn at(self, path: impl Into<String>) -> Divergence {
        Divergence {
            mismatch: self,
            path: path.into(),
        }
    }
}

impl fmt::Display for Divergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} at {}", self.mismatch, self.path)
    }
}

impl std::error::Error for Divergence {}

pub type Recording<S> = Tape<S, TransitionOf<S>>;

/// Explicit QA wrapper. Normal Store dispatch never clones the full state.
pub struct Recorder<S: Feature> {
    store: Store<S>,
    limit: NonZeroUsize,
    tape: Recording<S>,
}

impl<S: Feature + Clone> Recording<S> {
    pub(crate) fn start(store: &Store<S>) -> Self {
        Self {
            format: FORMAT,
            schema: S::SCHEMA.to_owned(),
            checkpoint: store.clone(),
            end_seq: store.seq,
            frames: VecDeque::new(),
        }
    }

    pub(crate) fn append(
        &mut self,
        store: &Store<S>,
        limit: NonZeroUsize,
        transition: TransitionOf<S>,
    ) {
        if self.frames.len() == limit.get() {
            self.checkpoint = self.frames.pop_front().unwrap().after;
        }
        self.end_seq = transition.step.seq;
        self.frames.push_back(Frame {
            transition,
            after: store.clone(),
        });
    }
}

impl<S> Recorder<S>
where
    S: Feature + Clone,
    TransitionOf<S>: Clone,
{
    pub fn new(initial: S, limit: NonZeroUsize) -> Self {
        Self::from_store(Store::new(initial), limit)
    }

    /// Begin recording from an existing store, preserving its logical clock and tasks.
    pub fn from_store(store: Store<S>, limit: NonZeroUsize) -> Self {
        Self {
            tape: Recording::start(&store),
            store,
            limit,
        }
    }

    pub fn store(&self) -> &Store<S> {
        &self.store
    }

    pub fn state(&self) -> &S {
        self.store.state()
    }

    /// Record an intent at the current logical time, as in [`Store::send`].
    pub fn send(&mut self, intent: S::Intent) -> TransitionOf<S> {
        self.dispatch(Input::Send(intent))
    }

    /// Record a task completion at the current logical time.
    pub fn receive(&mut self, id: super::TaskId, reply: S::Reply) -> TransitionOf<S> {
        self.dispatch(Input::Receive { id, reply })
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
        self.tape.append(&self.store, self.limit, tx.clone());
        tx
    }

    pub fn finish(self) -> Recording<S> {
        self.tape
    }
}

impl<S: Feature, T> Tape<S, T> {
    pub fn steps(&self) -> usize {
        self.frames.len()
    }
    pub fn checkpoint_seq(&self) -> u64 {
        self.checkpoint.seq
    }
    /// Raw QA data, including inputs and task IDs. Use `trace()` for diagnostics.
    pub fn transitions(&self) -> impl Iterator<Item = &T> {
        self.frames.iter().map(|frame| &frame.transition)
    }
}

impl<S: Feature, I, R, W, F, V, M> Tape<S, Transition<I, R, W, F, V, M>> {
    /// Borrow recorded metrics in step and emission order, skipping empty steps.
    /// This reads the retained window without replaying or publishing anything.
    pub fn metrics(&self) -> impl Iterator<Item = (u64, &M)> {
        self.transitions().flat_map(|tx| {
            let seq = tx.step.seq;
            tx.metrics.iter().map(move |metric| (seq, metric))
        })
    }

    /// Inspect the retained steps in order without executing any feature code.
    /// These summaries describe the recording. Call `verify()` to check it.
    pub fn trace(&self) -> impl ExactSizeIterator<Item = TraceStep> + DoubleEndedIterator + '_ {
        self.frames.iter().map(|frame| {
            let tx = &frame.transition;
            let step = &tx.step;
            let runs = step
                .effects
                .iter()
                .filter(|e| matches!(e, Effect::Run { .. }))
                .count();
            TraceStep {
                seq: step.seq,
                input: match tx.input {
                    Input::Send(_) => InputKind::Send,
                    Input::Receive { .. } => InputKind::Receive,
                },
                admission: step.admission,
                runs,
                cancels: step
                    .effects
                    .iter()
                    .filter(|e| matches!(e, Effect::Cancel { .. }))
                    .count(),
                notifications: step
                    .effects
                    .iter()
                    .filter(|e| matches!(e, Effect::Notify { .. }))
                    .count(),
                draining: frame.after.tasks.draining.len(),
                facts: step.facts.len(),
                metrics: tx.metrics.len(),
                pending: frame.after.tasks.active.len(),
            }
        })
    }
}

fn first_difference<T: PartialEq>(actual: &[T], expected: &[T]) -> Option<usize> {
    actual
        .iter()
        .zip(expected)
        .position(|(a, b)| a != b)
        .or_else(|| (actual.len() != expected.len()).then_some(actual.len().min(expected.len())))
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
    /// Strictly verify completion without returning private state.
    pub fn verify(&self) -> Result<(), Divergence> {
        self.replay().map(drop)
    }

    /// Return the final state or the first divergence in one strict pass.
    /// Use `replay_prefix` to inspect an interrupted session.
    pub fn replay(&self) -> Result<S, Divergence> {
        let store = self.verify_prefix()?;
        if !store.pending().is_empty() {
            let path = if self.frames.is_empty() {
                "checkpoint.tasks.active"
            } else {
                "after.tasks.active"
            };
            return Err(Mismatch::Unfinished(store.seq).at(path));
        }
        if !store.draining().is_empty() {
            return Err(Mismatch::Unfinished(store.seq).at("after.tasks.draining"));
        }
        Ok(store.state)
    }

    /// Perform the same checks as `replay` but allow tasks to remain pending.
    pub fn replay_prefix(&self) -> Result<S, Divergence> {
        self.verify_prefix().map(|store| store.state)
    }

    fn verify_prefix(&self) -> Result<Store<S>, Divergence> {
        if self.format != FORMAT {
            return Err(Mismatch::Format.at("format"));
        }
        if self.schema != S::SCHEMA {
            return Err(Mismatch::Schema.at("schema"));
        }
        if self.end_seq.checked_sub(self.checkpoint.seq) != Some(self.frames.len() as u64) {
            return Err(Mismatch::Incomplete.at("end_seq"));
        }
        let mut store = self.checkpoint.clone();
        if store
            .tasks
            .active
            .iter()
            .any(|id| !(1..=store.tasks.last).contains(id))
        {
            return Err(Mismatch::Checkpoint.at("checkpoint.tasks.active"));
        }
        if (store.seq == 0 && store.tasks.last != 0) || store.tasks.last == u64::MAX {
            return Err(Mismatch::Checkpoint.at("checkpoint.tasks.last"));
        }
        if store.seq == 0 && store.time_ms != 0 {
            return Err(Mismatch::Checkpoint.at("checkpoint.time_ms"));
        }
        store
            .check()
            .map_err(|path| Mismatch::Checkpoint.at(format!("checkpoint.{path}")))?;
        for frame in &self.frames {
            let expected = &frame.transition;
            let actual = store.dispatch_at(expected.step.time_ms, expected.input.clone());
            let step = actual.step;
            let seq = step.seq;
            if seq != expected.step.seq {
                return Err(Mismatch::Sequence(seq).at("transition.step.seq"));
            }
            if seq != frame.after.seq {
                return Err(Mismatch::Sequence(seq).at("after.seq"));
            }
            if step.admission != expected.step.admission {
                return Err(Mismatch::Admission(seq).at("transition.step.admission"));
            }
            if let Some(i) = first_difference(&step.effects, &expected.step.effects) {
                let field = match (step.effects.get(i), expected.step.effects.get(i)) {
                    (Some(Effect::Run { id: a, .. }), Some(Effect::Run { id: b, .. })) => {
                        if a == b { ".work" } else { ".id" }
                    }
                    (Some(Effect::Cancel { .. }), Some(Effect::Cancel { .. })) => ".id",
                    _ => "",
                };
                return Err(
                    Mismatch::Effects(seq).at(format!("transition.step.effects[{i}]{field}"))
                );
            }
            if let Some(i) = first_difference(&step.facts, &expected.step.facts) {
                return Err(Mismatch::Facts(seq).at(format!("transition.step.facts[{i}]")));
            }
            if store.state != frame.after.state {
                return Err(Mismatch::State(seq).at("after.state"));
            }
            if store.tasks.last != frame.after.tasks.last {
                return Err(Mismatch::State(seq).at("after.tasks.last"));
            }
            if store.tasks.active != frame.after.tasks.active {
                return Err(Mismatch::State(seq).at("after.tasks.active"));
            }
            if store.tasks.draining != frame.after.tasks.draining {
                return Err(Mismatch::State(seq).at("after.tasks.draining"));
            }
            if store.expected != frame.after.expected {
                return Err(Mismatch::State(seq).at("after.tasks.expected"));
            }
            store
                .check()
                .map_err(|path| Mismatch::State(seq).at(format!("after.{path}")))?;
            if store.time_ms != frame.after.time_ms {
                return Err(Mismatch::State(seq).at("after.time_ms"));
            }
            if actual.view != expected.view {
                return Err(Mismatch::View(seq).at("transition.view"));
            }
            if let Some(i) = first_difference(&actual.metrics, &expected.metrics) {
                return Err(Mismatch::Metrics(seq).at(format!("transition.metrics[{i}]")));
            }
        }
        Ok(store)
    }
}
