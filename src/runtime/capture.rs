use super::*;

/// Capture is opt-in and synthetic. The copying function exists only when
/// the entire feature and the recorded transition are cloneable.
pub(super) struct Capture<S: RuntimeFeature> {
    pub tape: Recording<S>,
    limit: NonZeroUsize,
    write: fn(&mut Self, &Store<S>, &DispatchBatch<S>),
}

impl<S: RuntimeFeature> Capture<S> {
    pub fn new(store: &Store<S>, limit: NonZeroUsize) -> Self
    where
        S: Clone,
        S::Intent: Clone,
        S::Reply: Clone,
        S::Work: Clone,
        S::Metric: Clone,
    {
        Self {
            tape: Recording::start(store),
            limit,
            write: |recorder, store, tx| {
                recorder.tape.append(
                    store,
                    recorder.limit,
                    crate::Transition {
                        input: tx.input.clone(),
                        step: tx.step.clone(),
                        view: tx.view.clone(),
                        metrics: tx.metrics.clone(),
                    },
                );
            },
        }
    }

    pub fn append(&mut self, store: &Store<S>, tx: &DispatchBatch<S>) {
        (self.write)(self, store, tx);
    }
}
