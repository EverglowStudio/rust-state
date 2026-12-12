//! Explicit QA recordings. No disk access, callbacks, executors or telemetry sinks.
use super::{Feature, Input, Step, Store};
use std::num::NonZeroUsize;

const FORMAT: u32 = 1;

#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
struct Frame<S, I, R, W, F> {
    input: Input<I, R>,
    output: Step<W, F>,
    state: S,
}

/// Exact QA oracle. Contains raw data. Only record approved, bounded fixtures.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Tape<S, I, R, W, F> {
    format: u32,
    schema: String,
    initial: S,
    count: u64,
    frames: Vec<Frame<S, I, R, W, F>>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Mismatch {
    Format,
    Schema,
    Incomplete,
    Sequence(u64),
    Admission(u64),
    Effects(u64),
    Facts(u64),
    State(u64),
}

pub type Recording<S> = Tape<
    S,
    <S as Feature>::Intent,
    <S as Feature>::Reply,
    <S as Feature>::Work,
    <S as Feature>::Fact,
>;

/// Wrap a fresh store explicitly. The normal Store path never clones state.
pub struct Recorder<S: Feature> {
    store: Store<S>,
    limit: NonZeroUsize,
    tape: Recording<S>,
}

impl<S> Recorder<S>
where
    S: Feature + Clone,
    S::Intent: Clone,
    S::Reply: Clone,
    S::Work: Clone,
    S::Fact: Clone,
{
    pub fn new(initial: S, limit: NonZeroUsize) -> Self {
        Self {
            store: Store::new(initial.clone()),
            limit,
            tape: Tape {
                format: FORMAT,
                schema: S::SCHEMA.to_owned(),
                initial,
                count: 0,
                frames: Vec::new(),
            },
        }
    }

    pub fn state(&self) -> &S {
        self.store.state()
    }

    /// Once full, keep processing live inputs but refuse an incomplete export.
    pub fn dispatch(&mut self, input: Input<S::Intent, S::Reply>) -> Step<S::Work, S::Fact> {
        self.dispatch_at(self.store.time_ms, input)
    }

    pub fn dispatch_at(
        &mut self,
        time_ms: u64,
        input: Input<S::Intent, S::Reply>,
    ) -> Step<S::Work, S::Fact> {
        let capture = self.tape.frames.len() < self.limit.get();
        let copy = capture.then(|| input.clone());
        let output = self.store.dispatch_at(time_ms, input);
        self.tape.count = output.seq;
        if let Some(input) = copy {
            self.tape.frames.push(Frame {
                input,
                output: output.clone(),
                state: self.store.state().clone(),
            });
        }
        output
    }

    pub fn finish(self) -> Result<Recording<S>, Mismatch> {
        self.tape.check_length()?;
        Ok(self.tape)
    }
}

impl<S, I, R, W, F> Tape<S, I, R, W, F> {
    fn check_length(&self) -> Result<(), Mismatch> {
        if self.frames.len() as u64 == self.count {
            Ok(())
        } else {
            Err(Mismatch::Incomplete)
        }
    }

    pub fn steps(&self) -> u64 {
        self.count
    }
}

impl<S, I, R, W, F> Tape<S, I, R, W, F>
where
    S: Feature<Intent = I, Reply = R, Work = W, Fact = F> + Clone + PartialEq,
    I: Clone,
    R: Clone,
    W: PartialEq,
    F: PartialEq,
{
    /// Recompute each transition. Only a final state or first divergence escapes.
    pub fn replay(&self) -> Result<S, Mismatch> {
        if self.format != FORMAT {
            return Err(Mismatch::Format);
        }
        if self.schema != S::SCHEMA {
            return Err(Mismatch::Schema);
        }
        self.check_length()?;
        let mut store = Store::new(self.initial.clone());
        for frame in &self.frames {
            let step = store.dispatch_at(frame.output.time_ms, frame.input.clone());
            let seq = step.seq;
            if seq != frame.output.seq {
                return Err(Mismatch::Sequence(seq));
            }
            if step.admission != frame.output.admission {
                return Err(Mismatch::Admission(seq));
            }
            if step.effects != frame.output.effects {
                return Err(Mismatch::Effects(seq));
            }
            if step.facts != frame.output.facts {
                return Err(Mismatch::Facts(seq));
            }
            if store.state() != &frame.state {
                return Err(Mismatch::State(seq));
            }
        }
        Ok(store.state)
    }
}
