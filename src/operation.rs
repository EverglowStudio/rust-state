use crate::{Admission, Context, DispatchBatch, Effect, Feature, Hub, Input, Step, TaskId};
use std::{error::Error, fmt};

/// A driver or guard can abort with its original error. Protocol failures do
/// not carry raw inputs, work or replies.
#[derive(PartialEq, Eq)]
pub enum OperationError<E> {
    Aborted(E),
    Rejected(Admission),
}

impl<E> fmt::Display for OperationError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Aborted(_) => f.write_str("operation aborted by driver or guard"),
            Self::Rejected(reason) => write!(f, "operation input rejected ({reason:?})"),
        }
    }
}

impl<E> fmt::Debug for OperationError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl<E: Error + 'static> Error for OperationError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Aborted(error) => Some(error),
            _ => None,
        }
    }
}

/// The complete control flow of one serial step. A business rejection is a
/// terminal output, not a driver failure.
///
/// ```compile_fail
/// use rust_state::OperationStep;
/// fn parallel() -> OperationStep<u32, ()> {
///     [OperationStep::Continue(1), OperationStep::Continue(2)]
/// }
/// ```
pub enum OperationStep<W, T> {
    Continue(W),
    Finish(T),
}

/// Serial rules can record facts but cannot schedule or cancel tasks directly.
pub struct OperationContext<'a, F> {
    time_ms: u64,
    facts: &'a mut Vec<F>,
}

impl<F> OperationContext<'_, F> {
    pub fn now_ms(&self) -> u64 {
        self.time_ms
    }
    pub fn fact(&mut self, fact: F) {
        self.facts.push(fact);
    }
}

/// A deterministic recipe for one intent and its sequence of one-shot replies.
/// Use [`Serial`] to run the same rules with a Store, Hub, TestStore or Recorder.
pub trait Operation: Sized {
    const SCHEMA: &'static str;
    type Intent;
    type Reply;
    type Work;
    type Fact;
    type Metric;
    type Output: Clone + PartialEq;
    type ExpectedReply: Clone + fmt::Debug + Eq;

    fn expected(work: &Self::Work) -> Self::ExpectedReply;
    fn accepts(&self, id: TaskId, expected: &Self::ExpectedReply, reply: &Self::Reply) -> bool;
    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut OperationContext<Self::Fact>,
    ) -> OperationStep<Self::Work, Self::Output>;

    fn metrics(
        &self,
        _input: &Input<Self::Intent, Self::Reply>,
        _step: &Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        Vec::new()
    }

    fn check(&self) -> Result<(), &'static str> {
        Ok(())
    }
}

#[cfg(feature = "serde")]
mod serial_result_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    enum TaggedResult<T> {
        Pending,
        Finished(T),
    }

    pub fn serialize<T: Serialize, S: Serializer>(
        value: &Option<T>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            None => TaggedResult::<&T>::Pending.serialize(serializer),
            Some(v) => TaggedResult::Finished(v).serialize(serializer),
        }
    }

    pub fn deserialize<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<T>, D::Error> {
        match TaggedResult::<T>::deserialize(deserializer)? {
            TaggedResult::Pending => Ok(None),
            TaggedResult::Finished(v) => Ok(Some(v)),
        }
    }
}

/// Pure adapter. Extra starts while waiting are ignored. A new start after
/// completion retains domain state and clears the previous result.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(
        deny_unknown_fields,
        bound(
            serialize = "O: serde::Serialize, O::Output: serde::Serialize",
            deserialize = "O: serde::Deserialize<'de>, O::Output: serde::Deserialize<'de>"
        )
    )
)]
pub struct Serial<O: Operation> {
    pub state: O,
    #[cfg_attr(feature = "serde", serde(with = "serial_result_serde"))]
    pub result: Option<O::Output>,
}

impl<O: Operation> Serial<O> {
    pub fn new(state: O) -> Self {
        Self {
            state,
            result: None,
        }
    }
}

impl<O: Operation> Feature for Serial<O> {
    const SCHEMA: &'static str = O::SCHEMA;
    type Intent = O::Intent;
    type Reply = O::Reply;
    type Work = O::Work;
    type Fact = O::Fact;
    type Metric = O::Metric;
    type View = Option<O::Output>;
    type ExpectedReply = O::ExpectedReply;

    fn expected(work: &O::Work) -> O::ExpectedReply {
        O::expected(work)
    }
    fn accepts(&self, id: TaskId, expected: &O::ExpectedReply, reply: &O::Reply) -> bool {
        self.state.accepts(id, expected, reply)
    }
    fn view(&self) -> Self::View {
        self.result.clone()
    }
    fn check(&self) -> Result<(), &'static str> {
        self.state.check()
    }
    fn metrics(
        &self,
        input: &Input<O::Intent, O::Reply>,
        step: &Step<O::Work, O::Fact>,
    ) -> Vec<O::Metric> {
        if step.effects.is_empty() && self.result.is_none() {
            return Vec::new();
        }
        self.state.metrics(input, step)
    }
    fn reduce(&mut self, input: &Input<O::Intent, O::Reply>, cx: &mut Context<O::Work, O::Fact>) {
        if !cx.tasks.active.is_empty() {
            return;
        }
        let mut out = OperationContext {
            time_ms: cx.now_ms(),
            facts: &mut cx.step.facts,
        };
        self.result = match self.state.reduce(input, &mut out) {
            OperationStep::Continue(work) => {
                cx.run(work);
                None
            }
            OperationStep::Finish(result) => Some(result),
        };
    }
}

/// Own a fresh, private Hub for the entire lifetime of a single operation,
/// allowing synchronous planning from `&O` before each awaited step and
/// returning the terminal domain state alongside output and `io`.
///
/// `sample` executes BEFORE `hub.apply` so callers can enforce account/lifecycle
/// preconditions before invoking the reducer. `plan` extracts owned work parameters
/// from `&O` synchronously, avoiding borrowed lifetimes across `.await`.
#[allow(clippy::too_many_arguments)]
pub async fn run_operation_planned<O: Operation, E, D, Pl, Fut, P>(
    operation: O,
    intent: O::Intent,
    mut io: D,
    mut plan: impl FnMut(&O, O::Work) -> Pl,
    mut drive: impl FnMut(D, Pl) -> Fut,
    mut sample: impl FnMut(&O, &Input<O::Intent, O::Reply>) -> Result<(u64, Option<P>), E>,
    mut guard: impl FnMut(&O, &Input<O::Intent, O::Reply>) -> Result<(), E>,
    mut commit: impl FnMut(&O, &DispatchBatch<Serial<O>>, Option<P>) -> Result<(), E>,
) -> Result<(O::Output, O, D), OperationError<E>>
where
    Fut: Future<Output = Result<(D, O::Reply), E>>,
{
    let mut hub = Hub::new(Serial::new(operation));
    let mut input = Input::Send(intent);
    loop {
        let (now, permit) = sample(&hub.state().state, &input).map_err(OperationError::Aborted)?;
        hub.enable_metrics(permit.is_some());
        let batch = hub.apply(input, now);
        if batch.step.admission != Admission::Applied {
            return Err(OperationError::Rejected(batch.step.admission));
        }
        let state = &hub.state().state;
        guard(state, &batch.input).map_err(OperationError::Aborted)?;
        commit(state, &batch, permit).map_err(OperationError::Aborted)?;
        if let Some(result) = batch.view {
            return Ok((result, hub.into_state().state, io));
        }
        let Some(Effect::Run { id, work }) = batch.step.effects.into_iter().next() else {
            unreachable!("Serial always issues exactly one run for Continue")
        };
        let planned = plan(&hub.state().state, work);
        let (next, reply) = drive(io, planned).await.map_err(OperationError::Aborted)?;
        io = next;
        input = Input::Receive { id, reply };
    }
}

/// Own a fresh, private Hub for the entire lifetime of a single operation.
/// Sample logical time and optional metrics consent immediately before reduction.
/// Every applied step, including the last, must pass the synchronous guard before
/// publication. The commit hook receives the same permit and can revalidate it
/// atomically with publication. Neither hook can replace a transition.
///
/// `io` stays with the driver across awaits. No Clone, Sync or serialization
/// bound applies to it or to live work. Rejection, abort and cancellation drop
/// the entire task owner. A lost write receipt still requires reconciliation by
/// the original command ID. No operation is automatically retried.
pub async fn run_operation<O: Operation, E, D, Fut, P>(
    operation: O,
    intent: O::Intent,
    io: D,
    drive: impl FnMut(D, O::Work) -> Fut,
    mut sample: impl FnMut() -> (u64, Option<P>),
    guard: impl FnMut(&O, &Input<O::Intent, O::Reply>) -> Result<(), E>,
    commit: impl FnMut(&O, &DispatchBatch<Serial<O>>, Option<P>) -> Result<(), E>,
) -> Result<(O::Output, D), OperationError<E>>
where
    Fut: Future<Output = Result<(D, O::Reply), E>>,
{
    let (output, _, io) = run_operation_planned(
        operation,
        intent,
        io,
        |_, work| work,
        drive,
        |_, _| Ok(sample()),
        guard,
        commit,
    )
    .await?;
    Ok((output, io))
}
