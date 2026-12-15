use crate::{Admission, Effect, Input, Transition};
use std::{error::Error, fmt};

/// A driver or guard can abort with its original error. Protocol failures do
/// not carry raw inputs, work or replies.
#[derive(PartialEq, Eq)]
pub enum OperationError<E> {
    Aborted(E),
    Rejected(Admission),
    /// Cancellation, parallel work, or a result with more work attached.
    InvalidEffects,
    /// Neither a terminal result nor a next task.
    Unfinished,
}

impl<E> fmt::Display for OperationError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Aborted(_) => f.write_str("operation aborted by driver or guard"),
            Self::Rejected(reason) => write!(f, "operation input rejected ({reason:?})"),
            Self::InvalidEffects => f.write_str("invalid effects for a serial operation"),
            Self::Unfinished => f.write_str("operation stopped without a result"),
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

/// Drive a single intent to a terminal `Some(result)` view on the caller's executor.
///
/// Pass `|input| store.dispatch(input)` over a fresh [`Store`](crate::Store) or
/// [`Recorder`](crate::Recorder). Each nonterminal step must start exactly one task.
/// A terminal step has no effects. Cancellation, parallel work and any effect
/// alongside a result return [`OperationError::InvalidEffects`].
///
/// `io` can be owned request data, a mutable reference, or `()`. The driver
/// returns `Ok((io, reply))`. Only the reply goes to the store. This lets the
/// driver carry private resources across awaits without cloning or recording them.
///
/// `guard_step` runs synchronously after every applied input, including terminal
/// steps and steps with no metrics. Check that the operation is still authorized
/// before collecting events. An error aborts before the next task or the result.
/// Expected business failures belong in a valid reply and can lead to a result.
/// Dropping this future drops the active driver future and cannot undo completed I/O.
pub async fn run_operation<I, R, W, F, T, M, E, D, Fut>(
    intent: I,
    mut dispatch: impl FnMut(Input<I, R>) -> Transition<I, R, W, F, Option<T>, M>,
    mut io: D,
    mut drive: impl FnMut(D, W) -> Fut,
    mut guard_step: impl FnMut(Vec<M>) -> Result<(), E>,
) -> Result<(T, D), OperationError<E>>
where
    Fut: Future<Output = Result<(D, R), E>>,
{
    let mut input = Input::Send(intent);
    loop {
        let tx = dispatch(input);
        if tx.step.admission != Admission::Applied {
            return Err(OperationError::Rejected(tx.step.admission));
        }
        guard_step(tx.metrics).map_err(OperationError::Aborted)?;
        let mut effects = tx.step.effects.into_iter();
        match (tx.view, effects.next(), effects.next()) {
            (Some(result), None, None) => return Ok((result, io)),
            (None, None, None) => return Err(OperationError::Unfinished),
            (None, Some(Effect::Run { id, work }), None) => {
                let (next, reply) = drive(io, work).await.map_err(OperationError::Aborted)?;
                io = next;
                input = Input::Receive { id, reply };
            }
            _ => return Err(OperationError::InvalidEffects),
        }
    }
}
