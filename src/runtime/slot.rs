//! Optional single-slot job holder for synchronous adapters that own at most one
//! cancellable task at a time. The Store/Hub remains authoritative: a delayed
//! cancellation or completion never retires a newer replacement task.
use crate::{Effect, Input, TaskId};
use rust_runtime::CancellationToken;

/// Owns the cancellation token for at most one active task.
#[derive(Default)]
pub struct SingleSlot(Option<(TaskId, CancellationToken)>);

/// The newly scheduled job returned by [`SingleSlot::apply`].
pub struct SlotJob<W> {
    pub id: TaskId,
    pub work: W,
    pub stop: CancellationToken,
}

impl SingleSlot {
    pub fn new() -> Self {
        Self(None)
    }

    pub fn active_id(&self) -> Option<TaskId> {
        self.0.as_ref().map(|(id, _)| *id)
    }

    fn take(&mut self, id: TaskId) -> Option<CancellationToken> {
        self.0
            .take_if(|(active, _)| *active == id)
            .map(|(_, stop)| stop)
    }

    /// Reconcile a single committed batch's `input` and `effects` against the slot.
    /// Cancels any retired job and returns the new [`SlotJob`] if one was scheduled.
    pub fn apply<I, R, W>(
        &mut self,
        input: &Input<I, R>,
        effects: Vec<Effect<W>>,
    ) -> Option<SlotJob<W>> {
        if let Input::Receive { id, .. } = input {
            self.take(*id);
        }
        let mut next = None;
        for effect in effects {
            match effect {
                Effect::Cancel { id } => {
                    if let Some(token) = self.take(id) {
                        token.cancel();
                    }
                }
                Effect::Run { id, work } => {
                    assert!(
                        self.0.is_none() && next.is_none(),
                        "overlapping jobs in SingleSlot"
                    );
                    let stop = CancellationToken::new();
                    self.0 = Some((id, stop.clone()));
                    next = Some(SlotJob { id, work, stop });
                }
                Effect::Notify { .. } => {}
            }
        }
        next
    }

    /// Cancel and clear any active job immediately.
    pub fn cancel(&mut self) {
        if let Some((_, token)) = self.0.take() {
            token.cancel();
        }
    }
}

impl Drop for SingleSlot {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delayed_cancel_cannot_retire_replacement() {
        let mut slot = SingleSlot::default();
        let send = Input::<(), ()>::Send(());
        let old = slot
            .apply(&send, vec![Effect::Run { id: 7, work: () }])
            .unwrap();
        let current = slot
            .apply(
                &send,
                vec![
                    Effect::Cancel { id: old.id },
                    Effect::Run { id: 8, work: () },
                ],
            )
            .unwrap();
        assert!(old.stop.is_cancelled());
        assert_eq!(slot.active_id(), Some(8));
        assert!(
            slot.apply::<_, _, ()>(
                &Input::<(), ()>::Receive {
                    id: old.id,
                    reply: ()
                },
                vec![Effect::Cancel { id: old.id }]
            )
            .is_none()
        );
        assert!(!current.stop.is_cancelled());
        drop(slot);
        assert!(current.stop.is_cancelled());
    }
}
