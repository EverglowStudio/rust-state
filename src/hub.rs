//! Synchronous ownership boundary shared by embedded and actor-driven sessions.
use crate::{Admission, Feature, Input, Step, Store, TaskId, Transition, TransitionOf};
use std::collections::BTreeSet;

/// A committed step. Publish the view only when changed. Always deliver the
/// remaining outputs, even when the view retained its revision.
#[must_use = "execute effects and deliver facts outside the owner lock"]
pub struct DispatchBatch<S: Feature> {
    pub input: Input<S::Intent, S::Reply>,
    pub step: Step<S::Work, S::Fact>,
    pub view: S::View,
    pub metrics: Vec<S::Metric>,
    pub revision: u64,
    pub changed: bool,
}

impl<S: Feature> DispatchBatch<S> {
    pub fn into_transition(self) -> TransitionOf<S> {
        Transition {
            input: self.input,
            step: self.step,
            view: self.view,
            metrics: self.metrics,
        }
    }
}

/// One owner serializes all commits. Cloning takes an independent checkpoint,
/// never a second handle to the same writer or its I/O.
#[derive(Clone, Debug)]
pub struct Hub<S: Feature> {
    store: Store<S>,
    view: S::View,
    revision: u64,
    metrics: bool,
}

impl<S: Feature> Hub<S> {
    pub fn new(initial: S) -> Self {
        Self::from_store(Store::new(initial))
    }

    /// The caller must also own any outstanding work. Engine construction
    /// accepts only idle checkpoints.
    pub fn from_store(store: Store<S>) -> Self {
        let view = store.state().view();
        Self {
            store,
            view,
            revision: 0,
            metrics: false,
        }
    }

    pub fn store(&self) -> &Store<S> {
        &self.store
    }
    pub fn into_store(self) -> Store<S> {
        self.store
    }
    pub fn into_state(self) -> S {
        self.store.into_state()
    }
    pub fn state(&self) -> &S {
        self.store.state()
    }
    pub fn view(&self) -> &S::View {
        &self.view
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn pending(&self) -> &BTreeSet<TaskId> {
        self.store.pending()
    }
    pub fn draining(&self) -> &BTreeSet<TaskId> {
        self.store.draining()
    }
    pub fn enable_metrics(&mut self, enabled: bool) {
        self.metrics = enabled;
    }
}

impl<S: Feature<View: Clone + PartialEq>> Hub<S> {
    pub fn apply(&mut self, input: Input<S::Intent, S::Reply>, at_ms: u64) -> DispatchBatch<S> {
        self.apply_with(input, at_ms, S::reduce)
    }

    /// A permanently stopped owner has no live executor for these tasks.
    /// Retain draining obligations until their actual cleanup is acknowledged.
    #[cfg(feature = "runtime-core")]
    pub(crate) fn retire_tasks(&mut self) {
        self.store.tasks.active.clear();
        self.store.expected.clear();
    }

    /// Retire one specific active task whose host-side cancellation abort was
    /// acknowledged during graceful close, keeping Store and host book aligned.
    #[cfg(feature = "host-bridge")]
    pub(crate) fn retire_task(&mut self, id: TaskId) {
        self.store.tasks.active.remove(&id);
        self.store.expected.remove(&id);
    }

    #[cfg(feature = "recording-core")]
    pub(crate) fn retire_task_for_recording(&mut self, id: TaskId) {
        self.store.retire_task_for_replay(id);
    }

    #[cfg(feature = "recording-core")]
    pub(crate) fn retire_tasks_for_recording(&mut self) {
        self.store.retire_tasks_for_replay();
    }

    pub(crate) fn apply_with(
        &mut self,
        input: Input<S::Intent, S::Reply>,
        at_ms: u64,
        reduce: impl FnOnce(&mut S, &Input<S::Intent, S::Reply>, &mut crate::Context<S::Work, S::Fact>),
    ) -> DispatchBatch<S> {
        let step = self.store.step_with(at_ms, &input, reduce);
        let mut changed = false;
        let mut metrics = Vec::new();
        if step.admission == Admission::Applied {
            if self.metrics {
                metrics = self.state().metrics(&input, &step);
            }
            let view = self.state().view();
            if view != self.view {
                self.revision = self.revision.checked_add(1).expect("revision exhausted");
                self.view = view;
                changed = true;
            }
        }
        DispatchBatch {
            input,
            step,
            view: self.view.clone(),
            metrics,
            revision: self.revision,
            changed,
        }
    }

    pub fn complete(&mut self, id: TaskId, reply: S::Reply, at_ms: u64) -> DispatchBatch<S> {
        self.apply(Input::Receive { id, reply }, at_ms)
    }
}
