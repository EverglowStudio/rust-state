use super::{Clock, MonotonicClock, RuntimeFeature};
use crate::{
    Admission, CallFeature, DispatchBatch, Effect, Hub, Input, Metrics, Store, TaskId, reduce_call,
};
#[cfg(feature = "qa")]
use crate::{Divergence, QaLimits, QaMode, QaTape, Recordable, runtime::capture::Capture};
use futures_util::{
    FutureExt,
    future::{Shared, WeakShared},
};
use rust_runtime::{BoxFuture, SendOutsideWasm, SyncOutsideWasm};
use std::collections::BTreeMap;

use rust_runtime::CancellationToken;
use std::sync::{Arc, OnceLock};

/// The single fact a non-running admission can return.
pub enum CallChoice<T, E> {
    Join(TaskId),
    Recheck(TaskId),
    Skip(T),
    Reject(E),
    Invalid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallKind {
    Run(TaskId),
    Join(TaskId),
    Recheck(TaskId),
    Skip,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallFault {
    Admission,
    MissingJob,
    Terminal,
    Closed,
}

#[derive(Debug)]
pub enum CallError<E> {
    Rejected(E),
    Protocol(CallFault),
}
impl<E> CallError<E> {
    pub fn into_domain(self, protocol: impl FnOnce(CallFault) -> E) -> E {
        match self {
            Self::Rejected(e) => e,
            Self::Protocol(f) => protocol(f),
        }
    }
}

#[must_use = "dropping a ticket withdraws this waiter"]
pub struct CallTicket<'a, T> {
    pub kind: CallKind,
    pub wait: BoxFuture<'a, Result<T, CallFault>>,
}
impl<'a, T: SendOutsideWasm + 'a> CallTicket<'a, T> {
    pub fn id(&self) -> Option<TaskId> {
        match self.kind {
            CallKind::Run(id) | CallKind::Join(id) | CallKind::Recheck(id) => Some(id),
            CallKind::Skip => None,
        }
    }
    pub fn map_failure(
        self,
        fail: impl FnOnce(CallFault) -> T + SendOutsideWasm + 'a,
    ) -> BoxFuture<'a, T> {
        Box::pin(async move { self.wait.await.unwrap_or_else(fail) })
    }
}

/// Take this out of the owner's lock before dropping private resources.
#[derive(Debug, PartialEq, Eq)]
pub enum Settlement<P> {
    Retired(Option<P>),
    Waiting,
    Stale,
}

#[derive(Default)]
struct Health {
    error: OnceLock<CallFault>,
    stop: CancellationToken,
}

struct Job<T, P> {
    private: Option<P>,
    work: WeakShared<BoxFuture<'static, T>>,
    waiters: usize,
}

/// Serialize admission and settlement under the owner's lock. Each intent must
/// either run one task or emit one fact deciding whether the caller can join.
/// Only the returned futures own the work. Poll and drop them outside the lock.
pub struct Calls<S: RuntimeFeature, T, P = ()> {
    hub: Hub<S>,
    #[cfg(feature = "qa")]
    qa: Option<Capture<S>>,
    clock: Box<dyn Clock>,
    jobs: BTreeMap<TaskId, Job<T, P>>,
    health: Arc<Health>,
    pub metrics: Metrics<S::Metric>,
}

impl<S: RuntimeFeature, T, P> Drop for Calls<S, T, P> {
    fn drop(&mut self) {
        self.health.error.get_or_init(|| CallFault::Closed);
        self.health.stop.cancel();
    }
}

impl<S: RuntimeFeature + Default, T, P> Default for Calls<S, T, P> {
    fn default() -> Self {
        Self::new(S::default())
    }
}

impl<S: RuntimeFeature, T, P> Calls<S, T, P> {
    pub fn new(initial: S) -> Self {
        Self {
            hub: Hub::new(initial),
            #[cfg(feature = "qa")]
            qa: None,
            clock: Box::new(MonotonicClock::default()),
            jobs: BTreeMap::new(),
            health: Arc::default(),
            metrics: Metrics::default(),
        }
    }

    pub fn store(&self) -> &Store<S> {
        self.hub.store()
    }

    pub fn with_clock(mut self, clock: impl Clock) -> Self {
        self.clock = Box::new(clock);
        self
    }

    pub fn is_idle(&self) -> bool {
        self.jobs.is_empty() && self.hub.pending().is_empty() && self.hub.draining().is_empty()
    }

    /// Begin an explicitly budgeted synthetic recording from the current Store.
    #[cfg(feature = "qa")]
    pub fn record(&mut self, mode: QaMode, limits: QaLimits) -> Result<(), Divergence>
    where
        S: Recordable,
    {
        self.qa = Some(Capture::new(self.store(), mode, limits)?);
        Ok(())
    }

    /// A failed capture never yields a partial window. Calls keep running.
    #[cfg(feature = "qa")]
    pub fn finish_recording(&mut self) -> Result<Option<QaTape<S>>, Divergence> {
        self.qa.take().map(Capture::finish).transpose()
    }

    fn dispatch(&mut self, input: Input<S::Intent, S::Reply>) -> DispatchBatch<S>
    where
        S: CallFeature,
    {
        let now = self.clock.now_ms();
        let collect = self.metrics.enabled();
        #[cfg(feature = "qa")]
        let collect = self
            .qa
            .as_mut()
            .is_some_and(|qa| qa.prepare(self.hub.store(), now, &input))
            || collect;
        self.hub.enable_metrics(collect);
        let tx = self.hub.apply_with(input, now, reduce_call);
        #[cfg(feature = "qa")]
        if let Some(qa) = &mut self.qa {
            qa.append(self.hub.store(), &tx);
        }
        tx
    }

    /// Attach private driver data only to a newly admitted run. Rejected
    /// attachments are returned to the caller, never dropped here.
    pub fn attach(&mut self, id: TaskId, value: P) -> Result<(), P> {
        if self.fault().is_some() {
            return Err(value);
        }
        match self.jobs.get_mut(&id) {
            Some(job) if job.private.is_none() => {
                job.private = Some(value);
                Ok(())
            }
            _ => Err(value),
        }
    }
    pub fn attachment(&self, id: TaskId) -> Option<&P> {
        self.jobs.get(&id).and_then(|job| job.private.as_ref())
    }
    /// Retire this registry permanently. Wake all waiters immediately and hand
    /// private attachments to the caller for destruction outside the account lock.
    pub fn retire(&mut self) -> Vec<P> {
        self.stop(CallFault::Closed);
        std::mem::take(&mut self.jobs)
            .into_values()
            .filter_map(|job| job.private)
            .collect()
    }
    pub fn fault(&self) -> Option<CallFault> {
        self.health.error.get().copied()
    }

    /// An invalid shape is a developer error after a committed reduction.
    /// Quarantine the whole instance, wake its waiters and keep all private
    /// attachments owned until their original registry is retired.
    fn stop(&mut self, error: CallFault) -> CallFault {
        self.hub.retire_tasks();
        self.jobs.retain(|_, job| job.private.is_some());
        let reason = *self.health.error.get_or_init(|| error);
        self.health.stop.cancel();
        reason
    }

    /// Borrow both handlers. Keep their captures in the caller until a run
    /// or waiter needs them. Declare them before acquiring the owner lock,
    /// then drop any unused captures and poll or drop tickets unlocked.
    pub fn call<'a, E, Fut>(
        &mut self,
        intent: S::Intent,
        decide: fn(S::Fact) -> CallChoice<T, E>,
        run: &mut impl FnMut(&S, S::Work) -> Fut,
        report: &mut Option<impl FnOnce(Completion<'_, T>) + SendOutsideWasm + 'a>,
    ) -> Result<CallTicket<'a, T>, CallError<E>>
    where
        S: CallFeature,
        T: Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
        Fut: Future<Output = T> + SendOutsideWasm + 'static,
    {
        if let Some(error) = self.fault() {
            return Err(CallError::Protocol(error));
        }
        if report.is_none() || self.hub.state().withdrawal(&intent).is_some() {
            return Err(CallError::Protocol(self.stop(CallFault::Admission)));
        }
        let tx = self.dispatch(Input::Send(intent));
        let step = tx.step;
        if step.admission != Admission::Applied {
            return Err(CallError::Protocol(self.stop(CallFault::Admission)));
        }
        let mut effects = step.effects.into_iter();
        let mut facts = step.facts.into_iter();
        let (kind, id, work) = match (effects.next(), effects.next(), facts.next(), facts.next()) {
            (Some(Effect::Run { id, work }), None, None, None)
                if self.hub.pending().contains(&id) =>
            {
                let work: BoxFuture<'static, T> = Box::pin(run(self.hub.state(), work));
                let work = work.shared();
                self.jobs.insert(
                    id,
                    Job {
                        private: None,
                        work: work.downgrade().expect("fresh shared future"),
                        waiters: 1,
                    },
                );
                (CallKind::Run(id), id, work)
            }
            (None, None, Some(fact), None) => {
                let kind = decide(fact);
                let (id, kind) = match kind {
                    CallChoice::Join(id) => (id, CallKind::Join(id)),
                    CallChoice::Recheck(id) => (id, CallKind::Recheck(id)),
                    CallChoice::Skip(value) => {
                        self.metrics.extend(tx.metrics);
                        return Ok(CallTicket {
                            kind: CallKind::Skip,
                            wait: Box::pin(async move { Ok(value) }),
                        });
                    }
                    CallChoice::Reject(e) => {
                        self.metrics.extend(tx.metrics);
                        return Err(CallError::Rejected(e));
                    }
                    CallChoice::Invalid => {
                        return Err(CallError::Protocol(self.stop(CallFault::Admission)));
                    }
                };
                let Some(job) = self.jobs.get_mut(&id) else {
                    return Err(CallError::Protocol(self.stop(CallFault::MissingJob)));
                };
                let Some(work) = job.work.upgrade() else {
                    return Err(CallError::Protocol(self.stop(CallFault::MissingJob)));
                };
                job.waiters += 1;
                (kind, id, work)
            }
            _ => return Err(CallError::Protocol(self.stop(CallFault::Admission))),
        };
        // The guard must exist before the first poll. Hold a strong handle
        // until report reacquires the admission lock, so a late join is valid.
        self.metrics.extend(tx.metrics);
        let mut guard = Wait {
            id,
            work,
            report: report.take(),
        };
        let health = self.health.clone();
        Ok(CallTicket {
            kind,
            wait: Box::pin(async move {
                let value = tokio::select! {biased;
                    _=health.stop.cancelled()=>return Err(health.error.get().copied().unwrap_or(CallFault::Closed)),
                    value=guard.work.clone()=>value,
                };
                guard.finish(Some(&value));
                if let Some(fault) = health.error.get() {
                    return Err(*fault);
                }
                Ok(value)
            }),
        })
    }

    /// Only the first result or last withdrawal can settle a shared job.
    /// Both projections stay borrowed so a stale waiter never destroys an
    /// unused private capture under the lock.
    pub fn settle(
        &mut self,
        end: Completion<'_, T>,
        reply: &mut impl FnMut(&T) -> S::Reply,
        withdraw: &impl Fn(TaskId) -> S::Intent,
    ) -> Result<Settlement<P>, CallFault>
    where
        S: CallFeature,
    {
        let Completion { id, work, value } = end;
        if let Some(error) = self.fault() {
            return Err(error);
        }
        let Some(job) = self.jobs.get_mut(&id) else {
            return Ok(Settlement::Stale);
        };
        if !job.work.upgrade().is_some_and(|active| active.ptr_eq(work)) {
            return Ok(Settlement::Stale);
        }
        job.waiters -= 1;
        if value.is_none() && job.waiters > 0 {
            return Ok(Settlement::Waiting);
        }
        let input = match value {
            Some(value) => Input::Receive {
                id,
                reply: reply(value),
            },
            None => {
                let intent = withdraw(id);
                if self.hub.state().withdrawal(&intent) != Some(id) {
                    return Err(self.stop(CallFault::Terminal));
                }
                Input::Send(intent)
            }
        };
        let tx = self.dispatch(input);
        let step = tx.step;
        let terminal = match (value, step.effects.as_slice()) {
            (Some(_), []) => true,
            (None, [Effect::Cancel { id: retired }]) => *retired == id,
            _ => false,
        };
        if !terminal
            || step.admission != Admission::Applied
            || self.hub.pending().contains(&id)
            || self.hub.draining().contains(&id)
        {
            return Err(self.stop(CallFault::Terminal));
        }
        self.metrics.extend(tx.metrics);
        Ok(Settlement::Retired(
            self.jobs.remove(&id).and_then(|j| j.private),
        ))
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
