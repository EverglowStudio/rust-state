use futures_util::{
    FutureExt,
    future::{Shared, WeakShared},
};
use rust_state_core::TaskId;
use std::collections::BTreeMap;
use uniffi::async_runtime::{BoxFuture, SendOutsideWasm};

struct Job<T> {
    work: WeakShared<BoxFuture<'static, T>>,
    waiters: usize,
}

/// Keep this next to one store, under the same lock. The feature decides which
/// callers share a task. Only callers own the work, never the registry.
pub struct InFlight<T>(BTreeMap<TaskId, Job<T>>);

impl<T> Default for InFlight<T> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<T: Clone> InFlight<T> {
    /// Register a new `Run` without polling its future.
    ///
    /// # Panics
    /// Panics if this store already registered the same task ID.
    pub fn start(
        &mut self,
        id: TaskId,
        work: impl Future<Output = T> + SendOutsideWasm + 'static,
    ) -> Ticket<T> {
        let work: BoxFuture<'static, T> = Box::pin(work);
        let work = work.shared();
        let job = Job {
            work: work.downgrade().unwrap(),
            waiters: 1,
        };
        assert!(self.0.insert(id, job).is_none(), "duplicate task");
        Ticket { id, work }
    }

    /// Join an existing task selected by the feature under the same lock.
    ///
    /// # Panics
    /// Panics if the task has no registered caller.
    pub fn join(&mut self, id: TaskId) -> Ticket<T> {
        let job = self.0.get_mut(&id).expect("unknown task");
        let work = job.work.upgrade().expect("ticket dropped without waiting");
        job.waiters += 1;
        Ticket { id, work }
    }

    /// Call once per waiter from [`Ticket::wait`], after checking store identity.
    /// Only the first completion or last cancellation returns true. Dispatch
    /// that transition before releasing the store lock.
    pub fn settle(&mut self, id: TaskId, result: Option<&T>) -> bool {
        let Some(job) = self.0.get_mut(&id) else {
            return false;
        };
        job.waiters -= 1;
        if result.is_none() && job.waiters > 0 {
            return false;
        }
        self.0.remove(&id);
        true
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// One registered caller. Call [`Self::wait`] immediately after unlocking.
/// Dropping a bare ticket cannot report cancellation to its store.
#[must_use = "call wait after releasing the store lock"]
pub struct Ticket<T> {
    id: TaskId,
    work: Shared<BoxFuture<'static, T>>,
}

impl<T: Clone> Ticket<T> {
    /// Report the original result or a dropped wait, even before the first poll.
    /// Do not hold the store lock while polling or dropping the returned future.
    pub fn wait(self, report: impl FnOnce(TaskId, Option<&T>)) -> impl Future<Output = T> {
        let mut guard = Wait {
            ticket: self,
            report: Some(report),
        };
        async move {
            // Keep a strong handle through the callback. Another caller can still
            // join between the final poll and settlement under the store lock.
            let result = guard.ticket.work.clone().await;
            guard.report.take().unwrap()(guard.ticket.id, Some(&result));
            result
        }
    }
}

struct Wait<T, F: FnOnce(TaskId, Option<&T>)> {
    ticket: Ticket<T>,
    report: Option<F>,
}

impl<T, F: FnOnce(TaskId, Option<&T>)> Drop for Wait<T, F> {
    fn drop(&mut self) {
        if let Some(report) = self.report.take() {
            report(self.ticket.id, None);
        }
    }
}
