//! Frame-limited, typed test oracles. The optional serde representation lets
//! tests mutate individual fields in memory. It has no wire version or byte
//! budget. Use the qa feature's QaTape for bounded, persistent synthetic data.
use super::{
    Admission, Check, Effect, Feature, Input, Store, TaskId, Transition, TransitionOf, check,
    testing::{Location, declared},
};
use std::{collections::VecDeque, fmt, num::NonZeroUsize};

#[cfg(feature = "qa")]
pub mod qa;
#[cfg(test)]
mod tests;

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

/// Typed test assertions containing raw inputs and full private state.
/// The serde projection is only for in-memory fault injection.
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
    pub schema: &'static str,
    pub phase: &'static str,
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
            "schema {} phase {} step {} {:?} {:?} runs={} cancels={} notifications={} facts={} metrics={} pending={} draining={}",
            self.schema,
            self.phase,
            self.seq,
            self.input,
            self.admission,
            self.runs,
            self.cancels,
            self.notifications,
            self.facts,
            self.metrics,
            self.pending,
            self.draining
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
    Digest(u64),
    Expectation(u64),
    Encoding,
    Budget,
}

/// First strict replay failure. Paths use framework field names and zero-based
/// list positions only. Feature-defined values, including map keys, are opaque.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Divergence {
    pub mismatch: Mismatch,
    pub path: String,
    pub schema: &'static str,
    pub phase: &'static str,
    pub seq: u64,
}

impl Location {
    fn error(self, mismatch: Mismatch, path: impl Into<String>) -> Divergence {
        Divergence {
            mismatch,
            schema: self.schema,
            phase: self.phase,
            seq: self.seq,
            path: path.into(),
        }
    }
}

impl fmt::Display for Divergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "schema {} phase {} step {} {:?} at {}",
            self.schema, self.phase, self.seq, self.mismatch, self.path
        )
    }
}

impl std::error::Error for Divergence {}

pub type Recording<S> = Tape<S, TransitionOf<S>>;

/// Programmatic test oracle for small synthetic cases, including features
/// without a codec. Keeps full typed snapshots for field-by-field assertions.
/// Use QaRecorder with the qa feature when recording a bounded wire window.
pub struct Recorder<S: Feature> {
    store: Store<S>,
    limit: NonZeroUsize,
    tape: Recording<S>,
}

impl<S: Feature + Clone> Recording<S> {
    pub(crate) fn start(store: &Store<S>) -> Self {
        Self {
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
                schema: S::SCHEMA,
                phase: Location::of(&frame.after).phase,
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
        self.replay_with(&[], &[], None)
    }

    /// Assert the complete set of obligations at an intentional script boundary.
    pub fn replay_prefix(&self, active: &[TaskId], draining: &[TaskId]) -> Result<S, Divergence> {
        self.replay_with(active, draining, None)
    }

    pub fn replay_with(
        &self,
        active: &[TaskId],
        draining: &[TaskId],
        property: Option<Check<S>>,
    ) -> Result<S, Divergence> {
        let at = Location::of(&self.checkpoint);
        if self.schema != S::SCHEMA {
            return Err(at.error(Mismatch::Schema, "schema"));
        }
        if self.end_seq.checked_sub(self.checkpoint.seq) != Some(self.frames.len() as u64) {
            return Err(at.error(Mismatch::Incomplete, "end_seq"));
        }
        let mut store = self.checkpoint.clone();
        verify_checkpoint(&store)?;
        for frame in &self.frames {
            let _ = verify_frame(&mut store, frame, property)?;
        }
        verify_end(store, self.frames.is_empty(), active, draining)
    }
}

fn verify_end<S: Feature>(
    store: Store<S>,
    empty: bool,
    active: &[TaskId],
    draining: &[TaskId],
) -> Result<S, Divergence> {
    let at = Location::of(&store);
    let prefix = if empty { "checkpoint" } else { "after" };
    if !declared(store.pending(), active) {
        return Err(at.error(
            Mismatch::Unfinished(store.seq),
            format!("{prefix}.tasks.active"),
        ));
    }
    if !declared(store.draining(), draining) {
        return Err(at.error(
            Mismatch::Unfinished(store.seq),
            format!("{prefix}.tasks.draining"),
        ));
    }
    Ok(store.state)
}

pub(crate) fn verify_checkpoint<S: Feature>(store: &Store<S>) -> Result<(), Divergence> {
    let at = Location::of(store);
    if store
        .tasks
        .active
        .iter()
        .any(|id| !(1..=store.tasks.last).contains(id))
    {
        return Err(at.error(Mismatch::Checkpoint, "checkpoint.tasks.active"));
    }
    if (store.seq == 0 && store.tasks.last != 0) || store.tasks.last == u64::MAX {
        return Err(at.error(Mismatch::Checkpoint, "checkpoint.tasks.last"));
    }
    if store.seq == 0 && store.time_ms != 0 {
        return Err(at.error(Mismatch::Checkpoint, "checkpoint.time_ms"));
    }
    store
        .check()
        .map_err(|path| at.error(Mismatch::Checkpoint, format!("checkpoint.{path}")))?;

    Ok(())
}

fn verify_frame<S: Feature + PartialEq>(
    store: &mut Store<S>,
    frame: &Frame<S, TransitionOf<S>>,
    property: Option<Check<S>>,
) -> Result<TransitionOf<S>, Divergence>
where
    S::Intent: Clone,
    S::Reply: Clone,
    S::Work: PartialEq,
    S::Fact: PartialEq,
    S::View: PartialEq,
    S::Metric: PartialEq,
{
    let expected = &frame.transition;
    let actual = store.dispatch_at(expected.step.time_ms, expected.input.clone());
    let step = &actual.step;
    let seq = step.seq;
    let at = Location::of(store);
    if seq != expected.step.seq {
        return Err(at.error(Mismatch::Sequence(seq), "transition.step.seq"));
    }
    if seq != frame.after.seq {
        return Err(at.error(Mismatch::Sequence(seq), "after.seq"));
    }
    if step.admission != expected.step.admission {
        return Err(at.error(Mismatch::Admission(seq), "transition.step.admission"));
    }
    if let Some(i) = first_difference(&step.effects, &expected.step.effects) {
        let field = match (step.effects.get(i), expected.step.effects.get(i)) {
            (Some(Effect::Run { id: a, .. }), Some(Effect::Run { id: b, .. })) => {
                if a == b {
                    ".work"
                } else {
                    ".id"
                }
            }
            (Some(Effect::Cancel { .. }), Some(Effect::Cancel { .. })) => ".id",
            (Some(Effect::Notify { .. }), Some(Effect::Notify { .. })) => ".work",
            _ => "",
        };
        return Err(at.error(
            Mismatch::Effects(seq),
            format!("transition.step.effects[{i}]{field}"),
        ));
    }
    if let Some(i) = first_difference(&step.facts, &expected.step.facts) {
        return Err(at.error(Mismatch::Facts(seq), format!("transition.step.facts[{i}]")));
    }
    if store.state != frame.after.state {
        return Err(at.error(Mismatch::State(seq), "after.state"));
    }
    if store.tasks.last != frame.after.tasks.last {
        return Err(at.error(Mismatch::State(seq), "after.tasks.last"));
    }
    if store.tasks.active != frame.after.tasks.active {
        return Err(at.error(Mismatch::State(seq), "after.tasks.active"));
    }
    if store.tasks.draining != frame.after.tasks.draining {
        return Err(at.error(Mismatch::State(seq), "after.tasks.draining"));
    }
    if store.expected != frame.after.expected {
        return Err(at.error(Mismatch::State(seq), "after.tasks.expected"));
    }
    check(store, step, property)
        .map_err(|path| at.error(Mismatch::State(seq), format!("after.{path}")))?;
    if store.time_ms != frame.after.time_ms {
        return Err(at.error(Mismatch::State(seq), "after.time_ms"));
    }
    if actual.view != expected.view {
        return Err(at.error(Mismatch::View(seq), "transition.view"));
    }
    if let Some(i) = first_difference(&actual.metrics, &expected.metrics) {
        return Err(at.error(Mismatch::Metrics(seq), format!("transition.metrics[{i}]")));
    }

    Ok(actual)
}
