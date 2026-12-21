//! Only the explicit QA constructors install the encoder. Live dispatch never
//! serializes a state, clones a workload or requires a codec on private types.
use super::*;
use crate::{Divergence, QaLimits, QaMode, QaTape, replay::qa::Window};
use serde::Serialize;

/// Encoding is required only at capture construction. Replay additionally
/// requires lossless decoding and comparison of the synthetic fixture.
pub trait Recordable:
    RuntimeFeature<
        Intent: Serialize,
        Reply: Serialize,
        View: Serialize,
        Work: Serialize,
        Fact: Serialize,
        Metric: Serialize,
        ExpectedReply: Serialize,
    > + Serialize
{
}

impl<S> Recordable for S where
    S: RuntimeFeature<
            Intent: Serialize,
            Reply: Serialize,
            View: Serialize,
            Work: Serialize,
            Fact: Serialize,
            Metric: Serialize,
            ExpectedReply: Serialize,
        > + Serialize
{
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordingError {
    Runtime(ActorError),
    Interrupted(Divergence),
}

impl std::fmt::Display for RecordingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Runtime(error) => write!(f, "recording writer failed ({error:?})"),
            Self::Interrupted(error) => write!(f, "recording interrupted ({error})"),
        }
    }
}
impl std::error::Error for RecordingError {}
impl From<ActorError> for RecordingError {
    fn from(error: ActorError) -> Self {
        Self::Runtime(error)
    }
}
impl From<Divergence> for RecordingError {
    fn from(error: Divergence) -> Self {
        Self::Interrupted(error)
    }
}

/// Field names and order are the Transition wire shape. Revision and changed
/// describe publication, which is independent of pure replay.
#[derive(Serialize)]
struct Borrowed<'a, I, T, V, M> {
    input: &'a I,
    step: &'a T,
    view: &'a V,
    metrics: &'a [M],
}

type Prepare<S> = fn(
    &mut Window<S>,
    &Store<S>,
    u64,
    &Input<<S as Feature>::Intent, <S as Feature>::Reply>,
) -> bool;

pub(super) struct Capture<S: RuntimeFeature> {
    window: Window<S>,
    prepare: Prepare<S>,
    write: fn(&mut Window<S>, &Store<S>, &DispatchBatch<S>),
}

impl<S: RuntimeFeature> Capture<S> {
    pub fn new(store: &Store<S>, mode: QaMode, limits: QaLimits) -> Result<Self, Divergence>
    where
        S: Recordable,
    {
        Ok(Self {
            window: Window::new(store, mode, limits)?,
            prepare: Window::prepare,
            write: |window, store, tx| {
                let frame = Borrowed {
                    input: &tx.input,
                    step: &tx.step,
                    view: &tx.view,
                    metrics: &tx.metrics,
                };
                window.append(store, &tx.step, &frame);
            },
        })
    }

    pub fn prepare(
        &mut self,
        store: &Store<S>,
        time_ms: u64,
        input: &Input<S::Intent, S::Reply>,
    ) -> bool {
        (self.prepare)(&mut self.window, store, time_ms, input)
    }

    pub fn append(&mut self, store: &Store<S>, tx: &DispatchBatch<S>) {
        (self.write)(&mut self.window, store, tx);
    }

    pub fn finish(self) -> Result<QaTape<S>, Divergence> {
        self.window.finish()
    }
}
