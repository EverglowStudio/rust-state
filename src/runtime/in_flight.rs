use super::{Clock, MonotonicClock, RuntimeFeature};
#[cfg(feature = "runtime-core-recording")]
use crate::recording::{
    DispatchMeta, EndReason, FlightCapture, FlightConfig, FlightError, FlightRecordable,
    FrozenExport, MetadataEvent, RecordingProfile, RecordingStats, StrictRecordable, TapeMeta,
    WireTape,
};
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
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};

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
    Revoked,
    ScopeMismatch,
}

/// Identifies the source, generation, and optional capability bitmask of an
/// in-flight call or cached subscription so scoped revocation can invalidate
/// affected entries without retiring unaffected scopes or closing [`Calls`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CallScope {
    pub source: u64,
    pub generation: u64,
    pub capability: u64,
}

impl CallScope {
    pub const fn new(source: u64, generation: u64) -> Self {
        Self {
            source,
            generation,
            capability: 0,
        }
    }

    pub const fn with_capability(source: u64, generation: u64, capability: u64) -> Self {
        Self {
            source,
            generation,
            capability,
        }
    }

    /// True when a caller presenting `self` is authorized to join or recheck an
    /// in-flight job running under `job_scope`: source and generation must match
    /// and the caller must hold every capability bit required by the job.
    pub const fn can_join(self, job_scope: Self) -> bool {
        self.source == job_scope.source
            && self.generation == job_scope.generation
            && (self.capability & job_scope.capability) == job_scope.capability
    }
}

/// Detached handles and cancellation tokens produced by scoped revocation on [`Calls`].
/// Drop or call [`Self::finish`] strictly **outside** the mutex guarding [`Calls`] so
/// resource destructors and waking waiters can safely re-acquire the lock without deadlocking.
#[must_use = "drop outside the Calls lock so resource destructors cannot deadlock"]
pub struct RevokedResources<P> {
    pub revoked_tasks: Vec<TaskId>,
    pub revoked_subscriptions: Vec<u64>,
    pub revoked_waiters: usize,
    pub attachments: Vec<P>,
    tokens: Vec<CancellationToken>,
}

impl<P> RevokedResources<P> {
    pub fn is_empty(&self) -> bool {
        self.revoked_tasks.is_empty()
            && self.revoked_subscriptions.is_empty()
            && self.revoked_waiters == 0
            && self.attachments.is_empty()
    }

    /// Cancel all revoked in-flight waiters and take ownership of the detached handles.
    pub fn into_attachments(mut self) -> Vec<P> {
        for token in std::mem::take(&mut self.tokens) {
            token.cancel();
        }
        std::mem::take(&mut self.attachments)
    }

    /// Cancel all revoked in-flight waiters and drop all detached handles.
    pub fn finish(self) {
        drop(self);
    }
}

impl<P> Drop for RevokedResources<P> {
    fn drop(&mut self) {
        for token in std::mem::take(&mut self.tokens) {
            token.cancel();
        }
    }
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

struct WaiterGuard {
    scope: CallScope,
    revoked: Arc<AtomicBool>,
    cancel: CancellationToken,
}

struct Job<T, P> {
    scope: CallScope,
    revoked: Arc<AtomicBool>,
    cancel: CancellationToken,
    private: Option<P>,
    work: WeakShared<BoxFuture<'static, T>>,
    waiters: usize,
    next_waiter_id: u64,
    waiter_guards: BTreeMap<u64, WaiterGuard>,
}

struct CachedSubscription<P> {
    scope: CallScope,
    handle: P,
}

/// Serialize admission and settlement under the owner's lock. Each intent must
/// either run one task or emit one fact deciding whether the caller can join.
/// Only the returned futures own the work. Poll and drop them outside the lock.
pub struct Calls<S: RuntimeFeature, T, P = ()> {
    hub: Hub<S>,
    #[cfg(feature = "qa")]
    qa: Option<Capture<S>>,
    #[cfg(feature = "runtime-core-recording")]
    flight: Option<FlightCapture<S>>,
    clock: Box<dyn Clock>,
    jobs: BTreeMap<TaskId, Job<T, P>>,
    subscriptions: BTreeMap<u64, CachedSubscription<P>>,
    health: Arc<Health>,
    pub metrics: Metrics<S::Metric>,
}

impl<S: RuntimeFeature, T, P> Drop for Calls<S, T, P> {
    fn drop(&mut self) {
        #[cfg(feature = "runtime-core-recording")]
        if let Some(flight) = &mut self.flight {
            let now = self.clock.now_ms();
            flight.record_session_ended(self.hub.store(), EndReason::Dropped, now);
        }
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
            #[cfg(feature = "runtime-core-recording")]
            flight: None,
            clock: Box::new(MonotonicClock::default()),
            jobs: BTreeMap::new(),
            subscriptions: BTreeMap::new(),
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

    #[cfg(feature = "runtime-core-recording")]
    pub fn enable_flight_recording(
        &mut self,
        profile: RecordingProfile,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<(), FlightError>
    where
        S: FlightRecordable,
    {
        self.flight = Some(FlightCapture::new_replayable(
            self.hub.store(),
            profile,
            config,
            session_instance_id,
        )?);
        Ok(())
    }

    #[cfg(feature = "runtime-core-recording")]
    pub fn enable_strict_recording(
        &mut self,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<(), FlightError>
    where
        S: StrictRecordable,
    {
        self.flight = Some(FlightCapture::new_strict(
            self.hub.store(),
            config,
            session_instance_id,
        )?);
        Ok(())
    }

    #[cfg(feature = "runtime-core-recording")]
    pub fn enable_metadata_recording(&mut self, config: FlightConfig, session_instance_id: u64) {
        self.flight = Some(FlightCapture::new_metadata(&config, session_instance_id));
    }

    #[cfg(feature = "runtime-core-recording")]
    pub fn flight_recording_stats(&self) -> Option<RecordingStats> {
        self.flight.as_ref().map(FlightCapture::stats)
    }

    #[cfg(feature = "runtime-core-recording")]
    pub fn mark_flight_checkpoint(&mut self) -> Result<u64, FlightError> {
        match &mut self.flight {
            Some(flight) => flight.mark_checkpoint(self.hub.store()),
            None => Err(FlightError::Disabled),
        }
    }

    #[cfg(feature = "runtime-core-recording")]
    pub fn freeze_flight_recording(
        &self,
        anchor_id: Option<u64>,
        meta: TapeMeta,
    ) -> Result<FrozenExport, FlightError> {
        match &self.flight {
            Some(flight) => flight.freeze(self.hub.store(), anchor_id, meta),
            None => Err(FlightError::Disabled),
        }
    }

    #[cfg(feature = "runtime-core-recording")]
    pub fn export_flight_tape(
        &self,
        anchor_id: Option<u64>,
        meta: TapeMeta,
    ) -> Result<WireTape, FlightError> {
        self.freeze_flight_recording(anchor_id, meta)?
            .into_wire_tape()
    }

    #[cfg(feature = "runtime-core-recording")]
    pub fn clear_flight_recording(&mut self) -> Result<(), FlightError> {
        if let Some(flight) = &mut self.flight {
            flight.clear(self.hub.store())?;
        }
        Ok(())
    }

    #[cfg(feature = "runtime-core-recording")]
    pub fn revoke_flight_recording(&mut self) {
        if let Some(mut flight) = self.flight.take() {
            flight.revoke();
        }
    }

    #[cfg(feature = "runtime-core-recording")]
    pub fn export_metadata_events(&self) -> Vec<MetadataEvent> {
        self.flight
            .as_ref()
            .map(FlightCapture::export_metadata)
            .unwrap_or_default()
    }

    fn dispatch(&mut self, input: Input<S::Intent, S::Reply>) -> DispatchBatch<S>
    where
        S: CallFeature,
    {
        let now = self.clock.now_ms();
        #[cfg(feature = "runtime-core-recording")]
        let pre_step_time = self.hub.store().time_ms();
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
        #[cfg(feature = "runtime-core-recording")]
        if let Some(flight) = &mut self.flight {
            let meta = match &tx.input {
                Input::Send(_) => DispatchMeta::default(),
                Input::Receive { .. } => DispatchMeta::driver_reply(),
            };
            flight.record_input(
                self.hub.store(),
                pre_step_time,
                now,
                now,
                &tx.input,
                &tx.step,
                &tx.view,
                tx.metrics.len(),
                &meta,
            );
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
    /// Update the [`CallScope`] associated with an active in-flight job.
    pub fn set_scope(&mut self, id: TaskId, scope: CallScope) -> bool {
        match self.jobs.get_mut(&id) {
            Some(job) => {
                job.scope = scope;
                true
            }
            None => false,
        }
    }
    pub fn scope(&self, id: TaskId) -> Option<CallScope> {
        self.jobs.get(&id).map(|job| job.scope)
    }
    /// Cache a scoped subscription handle. Returns any replaced handle so the
    /// caller can drop it strictly outside the mutex.
    pub fn cache_subscription(&mut self, key: u64, scope: CallScope, handle: P) -> Option<P> {
        self.subscriptions
            .insert(key, CachedSubscription { scope, handle })
            .map(|old| old.handle)
    }
    pub fn cached_subscription(&self, key: u64) -> Option<(&CallScope, &P)> {
        self.subscriptions
            .get(&key)
            .map(|entry| (&entry.scope, &entry.handle))
    }
    /// Remove a cached subscription handle and return it for out-of-lock drop.
    pub fn remove_subscription(&mut self, key: u64) -> Option<P> {
        self.subscriptions.remove(&key).map(|entry| entry.handle)
    }
    pub fn subscription_len(&self) -> usize {
        self.subscriptions.len()
    }
    /// Invalidate all in-flight calls and cached subscriptions matching `predicate`
    /// without retiring unaffected scopes or closing this [`Calls`] instance.
    ///
    /// Detached attachments and cancellation tokens are returned in [`RevokedResources`]
    /// and MUST be dropped outside the mutex guarding this registry.
    pub fn revoke_scope(
        &mut self,
        predicate: impl Fn(CallScope) -> bool,
        withdraw: &impl Fn(TaskId) -> S::Intent,
    ) -> Result<RevokedResources<P>, CallFault>
    where
        S: CallFeature,
    {
        if let Some(error) = self.fault() {
            return Err(error);
        }
        let matching_jobs: Vec<TaskId> = self
            .jobs
            .iter()
            .filter(|(_, job)| predicate(job.scope))
            .map(|(id, _)| *id)
            .collect();
        for &id in &matching_jobs {
            let intent = withdraw(id);
            if self.hub.state().withdrawal(&intent) != Some(id) {
                return Err(self.stop(CallFault::Terminal));
            }
            let tx = self.dispatch(Input::Send(intent));
            let step = tx.step;
            let terminal = matches!(step.effects.as_slice(), [Effect::Cancel { id: retired }] if *retired == id);
            if !terminal
                || step.admission != Admission::Applied
                || self.hub.pending().contains(&id)
                || self.hub.draining().contains(&id)
            {
                return Err(self.stop(CallFault::Terminal));
            }
            self.metrics.extend(tx.metrics);
        }

        let matching_subs: Vec<u64> = self
            .subscriptions
            .iter()
            .filter(|(_, sub)| predicate(sub.scope))
            .map(|(key, _)| *key)
            .collect();

        let mut attachments = Vec::new();
        let mut tokens = Vec::with_capacity(matching_jobs.len());
        let mut revoked_waiters = 0usize;
        for &id in &matching_jobs {
            if let Some(job) = self.jobs.remove(&id) {
                // Mark irrevocably revoked under the mutex before releasing lock so no
                // racing ready waiter can deliver a stale Ok(value) before tokens fire.
                job.revoked.store(true, Ordering::Release);
                tokens.push(job.cancel);
                for waiter in job.waiter_guards.into_values() {
                    waiter.revoked.store(true, Ordering::Release);
                    tokens.push(waiter.cancel);
                    revoked_waiters += 1;
                }
                if let Some(private) = job.private {
                    attachments.push(private);
                }
            }
        }
        // Also revoke individual joining waiters whose own scope matches `predicate`
        // without disrupting unaffected jobs or sibling waiters.
        for job in self.jobs.values_mut() {
            let matching_waiter_ids: Vec<u64> = job
                .waiter_guards
                .iter()
                .filter(|(_, waiter)| predicate(waiter.scope))
                .map(|(wid, _)| *wid)
                .collect();
            for wid in matching_waiter_ids {
                if let Some(waiter) = job.waiter_guards.remove(&wid) {
                    waiter.revoked.store(true, Ordering::Release);
                    tokens.push(waiter.cancel);
                    revoked_waiters += 1;
                }
            }
        }
        for &key in &matching_subs {
            if let Some(sub) = self.subscriptions.remove(&key) {
                attachments.push(sub.handle);
            }
        }
        Ok(RevokedResources {
            revoked_tasks: matching_jobs,
            revoked_subscriptions: matching_subs,
            revoked_waiters,
            attachments,
            tokens,
        })
    }

    /// Revoke all in-flight calls and cached subscriptions belonging to `source`.
    pub fn revoke_source(
        &mut self,
        source: u64,
        withdraw: &impl Fn(TaskId) -> S::Intent,
    ) -> Result<RevokedResources<P>, CallFault>
    where
        S: CallFeature,
    {
        self.revoke_scope(|scope| scope.source == source, withdraw)
    }

    /// Revoke all in-flight calls and cached subscriptions for `source` with
    /// `generation < min_generation`.
    pub fn revoke_stale_generation(
        &mut self,
        source: u64,
        min_generation: u64,
        withdraw: &impl Fn(TaskId) -> S::Intent,
    ) -> Result<RevokedResources<P>, CallFault>
    where
        S: CallFeature,
    {
        self.revoke_scope(
            |scope| scope.source == source && scope.generation < min_generation,
            withdraw,
        )
    }

    /// Revoke all in-flight calls and cached subscriptions intersecting `capability_mask`.
    pub fn revoke_capability(
        &mut self,
        capability_mask: u64,
        withdraw: &impl Fn(TaskId) -> S::Intent,
    ) -> Result<RevokedResources<P>, CallFault>
    where
        S: CallFeature,
    {
        self.revoke_scope(|scope| (scope.capability & capability_mask) != 0, withdraw)
    }

    /// Acquire `mutex`, perform scoped revocation, release `mutex`, and then cancel
    /// waiters and drop all revoked resources strictly outside the lock.
    pub fn revoke_with_mutex(
        mutex: &std::sync::Mutex<Self>,
        predicate: impl Fn(CallScope) -> bool,
        withdraw: &impl Fn(TaskId) -> S::Intent,
    ) -> Result<(Vec<TaskId>, Vec<u64>), CallFault>
    where
        S: CallFeature,
    {
        let revoked = {
            let mut guard = mutex.lock().unwrap_or_else(|e| e.into_inner());
            guard.revoke_scope(predicate, withdraw)?
        };
        let tasks = revoked.revoked_tasks.clone();
        let subs = revoked.revoked_subscriptions.clone();
        revoked.finish();
        Ok((tasks, subs))
    }

    /// Retire this registry permanently. Wake all waiters immediately and hand
    /// private attachments and cached subscriptions to the caller for destruction
    /// outside the account lock.
    pub fn retire(&mut self) -> Vec<P> {
        self.stop(CallFault::Closed);
        #[cfg(feature = "runtime-core-recording")]
        if let Some(flight) = &mut self.flight {
            let now = self.clock.now_ms();
            flight.record_session_ended(self.hub.store(), EndReason::GracefulClose, now);
        }
        let mut released: Vec<P> = std::mem::take(&mut self.jobs)
            .into_values()
            .filter_map(|job| job.private)
            .collect();
        released.extend(
            std::mem::take(&mut self.subscriptions)
                .into_values()
                .map(|sub| sub.handle),
        );
        released
    }
    pub fn fault(&self) -> Option<CallFault> {
        self.health.error.get().copied()
    }

    /// An invalid shape is a developer error after a committed reduction.
    /// Quarantine the whole instance, wake its waiters and keep all private
    /// attachments owned until their original registry is retired.
    fn stop(&mut self, error: CallFault) -> CallFault {
        let had_active = !self.hub.pending().is_empty();
        self.hub.retire_tasks();
        #[cfg(feature = "runtime-core-recording")]
        if had_active {
            if let Some(flight) = &mut self.flight {
                let now = self.clock.now_ms();
                flight.record_tasks_retired(self.hub.store(), now);
            }
        }
        #[cfg(not(feature = "runtime-core-recording"))]
        let _ = had_active;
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
        self.call_scoped(CallScope::default(), intent, decide, run, report)
    }

    /// Like [`Self::call`], tagging a newly started job with `scope` so it can be
    /// selectively revoked later via [`Self::revoke_scope`] without retiring unaffected calls.
    pub fn call_scoped<'a, E, Fut>(
        &mut self,
        scope: CallScope,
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
        let (kind, id, work, job_revoked, job_cancel, waiter_id, waiter_revoked, waiter_cancel) =
            match (effects.next(), effects.next(), facts.next(), facts.next()) {
                (Some(Effect::Run { id, work }), None, None, None)
                    if self.hub.pending().contains(&id) =>
                {
                    let work: BoxFuture<'static, T> = Box::pin(run(self.hub.state(), work));
                    let work = work.shared();
                    let job_revoked = Arc::new(AtomicBool::new(false));
                    let job_cancel = CancellationToken::new();
                    let waiter_revoked = Arc::new(AtomicBool::new(false));
                    let waiter_cancel = CancellationToken::new();
                    let mut waiter_guards = BTreeMap::new();
                    waiter_guards.insert(
                        1,
                        WaiterGuard {
                            scope,
                            revoked: Arc::clone(&waiter_revoked),
                            cancel: waiter_cancel.clone(),
                        },
                    );
                    self.jobs.insert(
                        id,
                        Job {
                            scope,
                            revoked: Arc::clone(&job_revoked),
                            cancel: job_cancel.clone(),
                            private: None,
                            work: work.downgrade().expect("fresh shared future"),
                            waiters: 1,
                            next_waiter_id: 1,
                            waiter_guards,
                        },
                    );
                    (
                        CallKind::Run(id),
                        id,
                        work,
                        job_revoked,
                        job_cancel,
                        1u64,
                        waiter_revoked,
                        waiter_cancel,
                    )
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
                    if !scope.can_join(job.scope) {
                        return Err(CallError::Protocol(CallFault::ScopeMismatch));
                    }
                    let Some(work) = job.work.upgrade() else {
                        return Err(CallError::Protocol(self.stop(CallFault::MissingJob)));
                    };
                    job.waiters += 1;
                    job.next_waiter_id = job
                        .next_waiter_id
                        .checked_add(1)
                        .expect("waiter ID exhausted");
                    let waiter_id = job.next_waiter_id;
                    let waiter_revoked = Arc::new(AtomicBool::new(false));
                    let waiter_cancel = CancellationToken::new();
                    job.waiter_guards.insert(
                        waiter_id,
                        WaiterGuard {
                            scope,
                            revoked: Arc::clone(&waiter_revoked),
                            cancel: waiter_cancel.clone(),
                        },
                    );
                    let job_revoked = Arc::clone(&job.revoked);
                    let job_cancel = job.cancel.clone();
                    (
                        kind,
                        id,
                        work,
                        job_revoked,
                        job_cancel,
                        waiter_id,
                        waiter_revoked,
                        waiter_cancel,
                    )
                }
                _ => return Err(CallError::Protocol(self.stop(CallFault::Admission))),
            };
        // The guard must exist before the first poll. Hold a strong handle
        // until report reacquires the admission lock, so a late join is valid.
        self.metrics.extend(tx.metrics);
        let mut guard = Wait {
            id,
            waiter_id,
            work,
            report: report.take(),
        };
        let health = self.health.clone();
        Ok(CallTicket {
            kind,
            wait: Box::pin(async move {
                if job_revoked.load(Ordering::Acquire) || waiter_revoked.load(Ordering::Acquire) {
                    guard.finish(None);
                    return Err(CallFault::Revoked);
                }
                let value = tokio::select! {biased;
                    _=health.stop.cancelled()=>return Err(health.error.get().copied().unwrap_or(CallFault::Closed)),
                    _=job_cancel.cancelled()=>return Err(CallFault::Revoked),
                    _=waiter_cancel.cancelled()=>return Err(CallFault::Revoked),
                    value=guard.work.clone()=>value,
                };
                if job_revoked.load(Ordering::Acquire) || waiter_revoked.load(Ordering::Acquire) {
                    guard.finish(None);
                    return Err(CallFault::Revoked);
                }
                guard.finish(Some(&value));
                if let Some(fault) = health.error.get() {
                    return Err(*fault);
                }
                if job_revoked.load(Ordering::Acquire)
                    || waiter_revoked.load(Ordering::Acquire)
                    || job_cancel.is_cancelled()
                    || waiter_cancel.is_cancelled()
                {
                    return Err(CallFault::Revoked);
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
        let Completion {
            id,
            waiter_id,
            work,
            value,
        } = end;
        if let Some(error) = self.fault() {
            return Err(error);
        }
        let Some(job) = self.jobs.get_mut(&id) else {
            return Ok(Settlement::Stale);
        };
        if !job.work.upgrade().is_some_and(|active| active.ptr_eq(work)) {
            return Ok(Settlement::Stale);
        }
        let active_waiter = job.waiter_guards.remove(&waiter_id).is_some();
        job.waiters -= 1;
        let effective_value = if active_waiter { value } else { None };
        if effective_value.is_none() && job.waiters > 0 {
            return Ok(Settlement::Waiting);
        }
        let input = match effective_value {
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
        let terminal = match (effective_value, step.effects.as_slice()) {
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
    waiter_id: u64,
    work: &'a Shared<BoxFuture<'static, T>>,
    value: Option<&'a T>,
}

struct Wait<T, F: FnOnce(Completion<'_, T>)> {
    id: TaskId,
    waiter_id: u64,
    work: Shared<BoxFuture<'static, T>>,
    report: Option<F>,
}

impl<T, F: FnOnce(Completion<'_, T>)> Wait<T, F> {
    fn finish(&mut self, value: Option<&T>) {
        if let Some(report) = self.report.take() {
            report(Completion {
                id: self.id,
                waiter_id: self.waiter_id,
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
