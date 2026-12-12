use super::{Mode, RuntimeFeature};
use futures_util::{
    FutureExt,
    future::{Shared, WeakShared},
};
use rust_state_core::{
    Admission, Effect, Input, Metrics, Recorder, Recording, Step, Store, TaskId,
};
use std::{collections::BTreeMap, num::NonZeroUsize};
use uniffi::async_runtime::{BoxFuture, SendOutsideWasm, SyncOutsideWasm};

struct Job<T> {
    work: WeakShared<BoxFuture<'static, T>>,
    waiters: usize,
}

/// Serialize admission and settlement under the owner's lock. Each intent must
/// either run one task or emit one fact deciding whether the caller can join.
/// Only the returned futures own the work. Poll and drop them outside the lock.
pub struct Calls<S: RuntimeFeature, T> {
    mode: Mode<S, ()>,
    jobs: BTreeMap<TaskId, Job<T>>,
    pub metrics: Metrics<S::Metric>,
}

impl<S: RuntimeFeature + Default, T> Default for Calls<S, T> {
    fn default() -> Self {
        Self::new(S::default())
    }
}

impl<S: RuntimeFeature, T> Calls<S, T> {
    pub fn new(initial: S) -> Self {
        Self {
            mode: Mode::Live(Store::new(initial)),
            jobs: BTreeMap::new(),
            metrics: Metrics::new(NonZeroUsize::new(64).unwrap()),
        }
    }

    pub fn store(&self) -> &Store<S> {
        match &self.mode {
            Mode::Live(store) => store,
            Mode::Qa(recorder, ()) => recorder.store(),
        }
    }

    pub fn is_idle(&self) -> bool {
        self.jobs.is_empty() && self.store().pending().is_empty()
    }

    /// Start a synthetic QA window at the current checkpoint. Consent and
    /// pending calls are unchanged. Live dispatch never clones the store.
    pub fn record(&mut self, limit: NonZeroUsize) {
        let recorder = Recorder::from_store(self.store().clone(), limit);
        self.mode = Mode::Qa(Box::new(recorder), ());
    }

    /// Return to live dispatch without resetting task IDs or metric consent.
    pub fn finish_recording(&mut self) -> Option<Recording<S>> {
        let Mode::Qa(recorder, ()) = &self.mode else {
            return None;
        };
        let live = Mode::Live(recorder.store().clone());
        let Mode::Qa(recorder, ()) = std::mem::replace(&mut self.mode, live) else {
            unreachable!()
        };
        Some(recorder.finish())
    }

    fn dispatch(&mut self, input: Input<S::Intent, S::Reply>) -> Step<S::Work, S::Fact> {
        let tx = self.mode.dispatch_at(0, input);
        self.metrics.extend(tx.metrics);
        tx.step
    }

    /// Admit one caller synchronously. The feature selects the work. Map a
    /// single fact to a task ID or a domain error. Build work without polling it.
    /// Unused callbacks are dropped under the lock. Keep any reentrant resources
    /// outside them and move those resources into the work only on a run.
    /// Reenter the original owner in `report` and call [Self::settle] there.
    ///
    /// # Panics
    /// Panics on an invalid admission shape or a join without a registered task.
    pub fn call<'a, E, Fut>(
        &mut self,
        intent: S::Intent,
        join: impl FnOnce(S::Fact) -> Result<TaskId, E>,
        run: impl FnOnce(&S, S::Work) -> Fut,
        report: impl FnOnce(Completion<'_, T>) + SendOutsideWasm + 'a,
    ) -> Result<(TaskId, BoxFuture<'a, T>), E>
    where
        T: Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
        Fut: Future<Output = T> + SendOutsideWasm + 'static,
    {
        let step = self.dispatch(Input::Send(intent));
        let mut effects = step.effects.into_iter();
        let mut facts = step.facts.into_iter();
        let (id, work) = match (effects.next(), effects.next(), facts.next(), facts.next()) {
            (Some(Effect::Run { id, work }), None, None, None) => {
                let work: BoxFuture<'static, T> = Box::pin(run(self.store().state(), work));
                let work = work.shared();
                self.jobs.insert(
                    id,
                    Job {
                        work: work.downgrade().unwrap(),
                        waiters: 1,
                    },
                );
                (id, work)
            }
            (None, None, Some(fact), None) => {
                let id = join(fact)?;
                let job = self.jobs.get_mut(&id).expect("unknown task");
                job.waiters += 1;
                (id, job.work.upgrade().expect("missing caller"))
            }
            _ => panic!("expected one run or one fact"),
        };
        // Construct before returning so even an unpolled caller reports its exit.
        let mut guard = Wait {
            id,
            work,
            report: Some(report),
        };
        Ok((
            id,
            Box::pin(async move {
                // Keep the original handle alive until settlement. A new caller
                // can still join between the final poll and reacquiring the lock.
                let value = guard.work.clone().await;
                guard.finish(Some(&value));
                value
            }),
        ))
    }

    /// Map the first result or last withdrawal to one terminal input under
    /// the admission lock. A retired store cannot settle a replacement task.
    ///
    /// # Panics
    /// Panics if the terminal input fails to retire the task, starts new work
    /// or cancels anything other than the withdrawn task.
    pub fn settle(
        &mut self,
        end: Completion<'_, T>,
        reply: impl FnOnce(&T) -> S::Reply,
        withdraw: impl FnOnce(TaskId) -> S::Intent,
    ) {
        let Completion { id, work, value } = end;
        let Some(job) = self.jobs.get_mut(&id) else {
            return;
        };
        if !job.work.upgrade().is_some_and(|active| active.ptr_eq(work)) {
            return;
        }
        job.waiters -= 1;
        if value.is_none() && job.waiters > 0 {
            return;
        }
        self.jobs.remove(&id);
        let input = match value {
            Some(value) => Input::Receive {
                id,
                reply: reply(value),
            },
            None => Input::Send(withdraw(id)),
        };
        let step = self.dispatch(input);
        assert_eq!(step.admission, Admission::Applied);
        assert!(!self.store().pending().contains(&id), "task still pending");
        match (value, step.effects.as_slice()) {
            (Some(_), []) => {}
            (None, [Effect::Cancel { id: cancelled }]) if *cancelled == id => {}
            _ => panic!("unexpected terminal effects"),
        }
    }
}

/// One caller has finished or dropped its wait. Pass this directly to
/// [Calls::settle] while holding the lock protecting the same session.
pub struct Completion<'a, T> {
    id: TaskId,
    work: &'a Shared<BoxFuture<'static, T>>,
    value: Option<&'a T>,
}

struct Wait<T, F: FnOnce(Completion<'_, T>)> {
    id: TaskId,
    work: Shared<BoxFuture<'static, T>>,
    report: Option<F>,
}

impl<T, F: FnOnce(Completion<'_, T>)> Wait<T, F> {
    fn finish(&mut self, value: Option<&T>) {
        if let Some(report) = self.report.take() {
            report(Completion {
                id: self.id,
                work: &self.work,
                value,
            });
        }
    }
}

impl<T, F: FnOnce(Completion<'_, T>)> Drop for Wait<T, F> {
    fn drop(&mut self) {
        self.finish(None);
    }
}
