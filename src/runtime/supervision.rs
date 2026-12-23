//! Multi-session supervision, staged close barriers, and declarative cross-session routing.
use super::{CloseHandle, CloseReport, Engine, Event, Inbox, RuntimeFeature};
use futures_util::{
    StreamExt,
    future::{FutureExt, Shared, join_all},
};
use rust_runtime::{
    BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm, actor::ActorError,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

/// A managed session or runtime component whose shutdown can be orchestrated
/// by [`SessionGroup`] and [`CloseBarrier`].
pub trait ManagedSession: SendOutsideWasm + SyncOutsideWasm + 'static {
    /// Initiate graceful close and return a future resolving to the terminal
    /// [`CloseReport`]. Repeated calls on the same session must converge cleanly.
    fn close_session(&self) -> BoxFuture<'static, CloseReport>;
}

impl<S: RuntimeFeature> ManagedSession for Engine<S> {
    fn close_session(&self) -> BoxFuture<'static, CloseReport> {
        let handle = Engine::begin_close(self);
        Box::pin(async move { handle.wait().await })
    }
}

impl<T: ManagedSession> ManagedSession for Arc<T> {
    fn close_session(&self) -> BoxFuture<'static, CloseReport> {
        (**self).close_session()
    }
}

impl ManagedSession for CloseHandle {
    fn close_session(&self) -> BoxFuture<'static, CloseReport> {
        let handle = self.clone();
        Box::pin(async move { handle.wait().await })
    }
}

/// Terminal close result for one participant drained by a [`CloseBarrier`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionCloseOutcome {
    pub stage: usize,
    pub label: String,
    pub report: CloseReport,
}

/// Aggregated terminal report produced by [`CloseBarrier::drain`] or [`SessionGroup::close_all`].
/// Every participant's outcome is preserved in deterministic stage and registration order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BarrierReport {
    pub outcomes: Vec<SessionCloseOutcome>,
}

impl BarrierReport {
    pub fn is_clean(&self) -> bool {
        self.outcomes.iter().all(|entry| entry.report.is_clean())
    }

    pub fn failures(&self) -> impl Iterator<Item = &SessionCloseOutcome> {
        self.outcomes
            .iter()
            .filter(|entry| !entry.report.is_clean())
    }

    pub fn failure_count(&self) -> usize {
        self.failures().count()
    }

    pub fn total_cancelled(&self) -> usize {
        self.outcomes.iter().map(|e| e.report.cancelled).sum()
    }

    pub fn total_draining(&self) -> usize {
        self.outcomes.iter().map(|e| e.report.draining).sum()
    }

    pub fn total_outstanding(&self) -> usize {
        self.outcomes.iter().map(|e| e.report.outstanding).sum()
    }

    pub fn total_unacknowledged(&self) -> usize {
        self.outcomes.iter().map(|e| e.report.unacknowledged).sum()
    }
}

trait CloseStarter<R>: SendOutsideWasm {
    fn start(self: Box<Self>) -> BoxFuture<'static, R>;
}

impl<R, F> CloseStarter<R> for F
where
    F: FnOnce() -> BoxFuture<'static, R> + SendOutsideWasm,
{
    fn start(self: Box<Self>) -> BoxFuture<'static, R> {
        (*self)()
    }
}

trait FactMapper<F, Out>: SendOutsideWasm + SyncOutsideWasm {
    fn map(&self, fact: &F) -> Out;
}

impl<F, Out, M> FactMapper<F, Out> for M
where
    M: Fn(&F) -> Out + SendOutsideWasm + SyncOutsideWasm,
{
    fn map(&self, fact: &F) -> Out {
        self(fact)
    }
}

enum BarrierEntry {
    Single {
        label: String,
        start: Box<dyn CloseStarter<CloseReport>>,
    },
    Nested {
        prefix: String,
        start: Box<dyn CloseStarter<BarrierReport>>,
    },
}

/// Aggregates multiple [`CloseHandle`]s, [`ManagedSession`]s, and [`SessionGroup`]s,
/// draining stages in ascending deterministic order (concurrently within each stage)
/// and returning every terminal report without swallowing any failure.
#[derive(Default)]
pub struct CloseBarrier {
    stages: BTreeMap<usize, Vec<BarrierEntry>>,
    count: usize,
}

impl CloseBarrier {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Add an already-initiated [`CloseHandle`] to stage 0.
    pub fn add(&mut self, label: impl Into<String>, handle: CloseHandle) -> &mut Self {
        self.add_in_stage(0, label, handle)
    }

    /// Add an already-initiated [`CloseHandle`] to a specific topological `stage`.
    /// Lower stages finish draining completely before higher stages begin.
    pub fn add_in_stage(
        &mut self,
        stage: usize,
        label: impl Into<String>,
        handle: CloseHandle,
    ) -> &mut Self {
        self.add_deferred(stage, label, move || {
            Box::pin(async move { handle.wait().await })
        })
    }

    /// Add a [`ManagedSession`] whose `close_session` is invoked when `stage` begins.
    pub fn add_session<M: ManagedSession + Clone>(
        &mut self,
        stage: usize,
        label: impl Into<String>,
        session: M,
    ) -> &mut Self {
        self.add_deferred(stage, label, move || session.close_session())
    }

    /// Add a deferred close action invoked only once all earlier stages have drained.
    pub fn add_deferred<F>(&mut self, stage: usize, label: impl Into<String>, start: F) -> &mut Self
    where
        F: FnOnce() -> BoxFuture<'static, CloseReport> + SendOutsideWasm + 'static,
    {
        self.stages
            .entry(stage)
            .or_default()
            .push(BarrierEntry::Single {
                label: label.into(),
                start: Box::new(start),
            });
        self.count += 1;
        self
    }

    /// Add an entire [`SessionGroup`] to `stage`. All child outcomes are flattened into
    /// the returned [`BarrierReport`] with labels prefixed by `prefix`.
    pub fn add_group<K, H>(
        &mut self,
        stage: usize,
        prefix: impl Into<String>,
        group: SessionGroup<K, H>,
    ) -> &mut Self
    where
        K: Ord + Clone + fmt::Debug + SendOutsideWasm + 'static,
        H: ManagedSession + Clone,
    {
        self.stages
            .entry(stage)
            .or_default()
            .push(BarrierEntry::Nested {
                prefix: prefix.into(),
                start: Box::new(move || group.close_all()),
            });
        self.count += 1;
        self
    }

    /// Drain every stage in ascending order. Participants within one stage drain
    /// concurrently; failures never short-circuit later stages or swallow errors.
    pub async fn drain(self) -> BarrierReport {
        let mut outcomes = Vec::new();
        for (stage, entries) in self.stages {
            let mut futures: Vec<BoxFuture<'static, Vec<SessionCloseOutcome>>> =
                Vec::with_capacity(entries.len());
            for entry in entries {
                match entry {
                    BarrierEntry::Single { label, start } => {
                        let fut = start.start();
                        futures.push(Box::pin(async move {
                            let report = fut.await;
                            vec![SessionCloseOutcome {
                                stage,
                                label,
                                report,
                            }]
                        }));
                    }
                    BarrierEntry::Nested { prefix, start } => {
                        let fut = start.start();
                        futures.push(Box::pin(async move {
                            let nested = fut.await;
                            nested
                                .outcomes
                                .into_iter()
                                .map(|child| SessionCloseOutcome {
                                    stage,
                                    label: if prefix.is_empty() {
                                        child.label
                                    } else {
                                        format!("{prefix}:{}", child.label)
                                    },
                                    report: child.report,
                                })
                                .collect()
                        }));
                    }
                }
            }
            for batch in join_all(futures).await {
                outcomes.extend(batch);
            }
        }
        BarrierReport { outcomes }
    }
}

/// Returned when attempting to adopt a session into an already-closed [`SessionGroup`].
pub struct GroupClosed<H>(pub H);

impl<H> fmt::Debug for GroupClosed<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GroupClosed(..)")
    }
}

/// Returned by [`SessionGroup::adopt_if_absent`].
pub enum AdoptError<H> {
    AlreadyPresent(H),
    Closed(H),
}

impl<H> fmt::Debug for AdoptError<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyPresent(_) => f.write_str("AdoptError::AlreadyPresent(..)"),
            Self::Closed(_) => f.write_str("AdoptError::Closed(..)"),
        }
    }
}

/// Handle to one child session whose single close has been initiated by [`SessionGroup`].
#[derive(Clone)]
pub struct ClosingSession<K> {
    id: u64,
    key: K,
    wait: Shared<BoxFuture<'static, CloseReport>>,
}

impl<K> ClosingSession<K> {
    pub fn key(&self) -> &K {
        &self.key
    }

    pub fn instance_id(&self) -> u64 {
        self.id
    }

    /// Wait for this single close to complete. Subsequent waiters observe the same report.
    pub async fn wait(&self) -> CloseReport {
        self.wait.clone().await
    }
}

/// Result of one [`SessionGroup::reconcile`] call.
pub struct GroupChange<K, E> {
    pub spawned: Vec<K>,
    pub closing: Vec<ClosingSession<K>>,
    pub errors: Vec<(K, E)>,
}

impl<K: fmt::Debug, E> GroupChange<K, E> {
    /// Drain all sessions retired by this reconciliation step in parallel.
    pub async fn wait_closed(self) -> BarrierReport {
        let futures = self.closing.into_iter().map(|entry| async move {
            let label = format!("{:?}", entry.key);
            let report = entry.wait.await;
            SessionCloseOutcome {
                stage: 0,
                label,
                report,
            }
        });
        BarrierReport {
            outcomes: join_all(futures).await,
        }
    }
}

struct DrainingEntry<K> {
    id: u64,
    key: K,
    wait: Shared<BoxFuture<'static, CloseReport>>,
}

struct GroupState<K, H> {
    active: BTreeMap<K, (u64, H)>,
    draining: BTreeMap<u64, DrainingEntry<K>>,
    next_id: u64,
    in_flight_ops: usize,
    closed: bool,
    terminal_close: Option<Shared<BoxFuture<'static, BarrierReport>>>,
}

struct GroupInner<K, H> {
    state: Mutex<GroupState<K, H>>,
    ops_wake: watch::Sender<usize>,
}

struct OpGuard<K, H> {
    inner: Arc<GroupInner<K, H>>,
}

impl<K, H> Drop for OpGuard<K, H> {
    fn drop(&mut self) {
        let remaining = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.in_flight_ops -= 1;
            state.in_flight_ops
        };
        self.inner.ops_wake.send_replace(remaining);
    }
}

/// Manages a dynamic set of keyed child sessions driven by desired key sets
/// from parent state. Guarantees idempotent differential `spawn` / `adopt` / `close`,
/// single-close semantics, and race-free shutdown draining.
pub struct SessionGroup<K, H> {
    inner: Arc<GroupInner<K, H>>,
}

impl<K, H> Clone for SessionGroup<K, H> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<K, H> Default for SessionGroup<K, H> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, H> SessionGroup<K, H> {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(GroupInner {
                state: Mutex::new(GroupState {
                    active: BTreeMap::new(),
                    draining: BTreeMap::new(),
                    next_id: 0,
                    in_flight_ops: 0,
                    closed: false,
                    terminal_close: None,
                }),
                ops_wake: watch::channel(0).0,
            }),
        }
    }

    pub fn is_closed(&self) -> bool {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .closed
    }

    pub fn len(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .active
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn draining_len(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .draining
            .len()
    }
}

impl<K, H> SessionGroup<K, H>
where
    K: Ord + Clone + fmt::Debug + SendOutsideWasm + 'static,
    H: ManagedSession + Clone,
{
    pub fn contains(&self, key: &K) -> bool {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .active
            .contains_key(key)
    }

    pub fn get(&self, key: &K) -> Option<H> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .active
            .get(key)
            .map(|(_, session)| session.clone())
    }

    pub fn keys(&self) -> Vec<K> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .active
            .keys()
            .cloned()
            .collect()
    }

    pub fn entries(&self) -> Vec<(K, H)> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .active
            .iter()
            .map(|(k, (_, h))| (k.clone(), h.clone()))
            .collect()
    }

    fn alloc_id(state: &mut GroupState<K, H>) -> u64 {
        state.next_id = state
            .next_id
            .checked_add(1)
            .expect("session group instance id exhausted");
        state.next_id
    }

    fn make_closing(
        inner: &Arc<GroupInner<K, H>>,
        id: u64,
        key: K,
        session: H,
    ) -> ClosingSession<K> {
        // Initiate close outside the group lock.
        let raw = session.close_session();
        drop(session);
        let cleanup_inner = Arc::clone(inner);
        let wrapped: BoxFuture<'static, CloseReport> = Box::pin(async move {
            let report = raw.await;
            let mut state = cleanup_inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if !state.closed {
                state.draining.remove(&id);
            }
            report
        });
        let wait = wrapped.shared();
        ClosingSession { id, key, wait }
    }

    /// Adopt an externally created session under `key`.
    /// If `key` already has an active session, initiates its single close and returns it.
    /// If the group is closed, returns `Err(GroupClosed(session))` without dropping `session` under a lock.
    pub fn adopt(&self, key: K, session: H) -> Result<Option<ClosingSession<K>>, GroupClosed<H>> {
        let (displaced, _guard) = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.closed {
                return Err(GroupClosed(session));
            }
            let id = Self::alloc_id(&mut state);
            let old = state.active.insert(key.clone(), (id, session));
            if old.is_some() {
                state.in_flight_ops += 1;
                let guard = OpGuard {
                    inner: Arc::clone(&self.inner),
                };
                (old, Some(guard))
            } else {
                (None, None)
            }
        };
        let Some((old_id, old_session)) = displaced else {
            return Ok(None);
        };
        let closing = Self::make_closing(&self.inner, old_id, key.clone(), old_session);
        {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.draining.insert(
                old_id,
                DrainingEntry {
                    id: old_id,
                    key,
                    wait: closing.wait.clone(),
                },
            );
        }
        Ok(Some(closing))
    }

    /// Adopt `session` only if `key` is currently absent and the group is open.
    pub fn adopt_if_absent(&self, key: K, session: H) -> Result<(), AdoptError<H>> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if state.closed {
            return Err(AdoptError::Closed(session));
        }
        if state.active.contains_key(&key) {
            return Err(AdoptError::AlreadyPresent(session));
        }
        let id = Self::alloc_id(&mut state);
        state.active.insert(key, (id, session));
        Ok(())
    }

    /// Remove and initiate single close for `key`, if currently active.
    /// Repeated calls for the same key return `None`.
    pub fn close_key(&self, key: &K) -> Option<ClosingSession<K>> {
        let (removed, _guard) = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let removed = state.active.remove(key)?;
            state.in_flight_ops += 1;
            let guard = OpGuard {
                inner: Arc::clone(&self.inner),
            };
            (removed, guard)
        };
        let (id, session) = removed;
        let closing = Self::make_closing(&self.inner, id, key.clone(), session);
        {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.draining.insert(
                id,
                DrainingEntry {
                    id,
                    key: key.clone(),
                    wait: closing.wait.clone(),
                },
            );
        }
        Some(closing)
    }

    /// Reconcile active child sessions against the parent's `desired` key set.
    ///
    /// - Existing keys present in `desired` are kept untouched (idempotent).
    /// - Active keys absent from `desired` are removed and closed once.
    /// - Missing keys in `desired` are created via `spawn` strictly outside the
    ///   group mutex, and race-closed if `close_all` or a competing insert wins.
    pub fn reconcile<E>(
        &self,
        desired: impl IntoIterator<Item = K>,
        mut spawn: impl FnMut(&K) -> Result<H, E>,
    ) -> Result<GroupChange<K, E>, ActorError> {
        let wanted: BTreeSet<K> = desired.into_iter().collect();
        let (to_close, to_spawn, _guard) = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.closed {
                return Err(ActorError::Closed);
            }
            let remove_keys: Vec<K> = state
                .active
                .keys()
                .filter(|k| !wanted.contains(*k))
                .cloned()
                .collect();
            let mut to_close = Vec::with_capacity(remove_keys.len());
            for key in remove_keys {
                if let Some((id, session)) = state.active.remove(&key) {
                    to_close.push((id, key, session));
                }
            }
            let to_spawn: Vec<K> = wanted
                .into_iter()
                .filter(|k| !state.active.contains_key(k))
                .collect();
            state.in_flight_ops += 1;
            let guard = OpGuard {
                inner: Arc::clone(&self.inner),
            };
            (to_close, to_spawn, guard)
        };

        let mut closing = Vec::with_capacity(to_close.len());
        for (id, key, session) in to_close {
            let entry = Self::make_closing(&self.inner, id, key, session);
            closing.push(entry);
        }
        if !closing.is_empty() {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            for entry in &closing {
                state.draining.insert(
                    entry.id,
                    DrainingEntry {
                        id: entry.id,
                        key: entry.key.clone(),
                        wait: entry.wait.clone(),
                    },
                );
            }
        }

        let mut spawned = Vec::new();
        let mut errors = Vec::new();
        let mut raced_out = Vec::new();
        for key in to_spawn {
            match spawn(&key) {
                Ok(session) => {
                    let mut state = self
                        .inner
                        .state
                        .lock()
                        .unwrap_or_else(|err| err.into_inner());
                    if state.closed || state.active.contains_key(&key) {
                        let id = Self::alloc_id(&mut state);
                        raced_out.push((id, key, session));
                    } else {
                        let id = Self::alloc_id(&mut state);
                        state.active.insert(key.clone(), (id, session));
                        spawned.push(key);
                    }
                }
                Err(error) => errors.push((key, error)),
            }
        }

        if !raced_out.is_empty() {
            let mut extra = Vec::with_capacity(raced_out.len());
            for (id, key, session) in raced_out {
                extra.push(Self::make_closing(&self.inner, id, key, session));
            }
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            for entry in extra {
                state.draining.insert(
                    entry.id,
                    DrainingEntry {
                        id: entry.id,
                        key: entry.key.clone(),
                        wait: entry.wait.clone(),
                    },
                );
                closing.push(entry);
            }
        }

        Ok(GroupChange {
            spawned,
            closing,
            errors,
        })
    }

    /// Initiate permanent, idempotent close of every active and still-draining
    /// session in this group. Concurrent or repeated calls share the exact same
    /// terminal [`BarrierReport`].
    pub fn close_all(&self) -> BoxFuture<'static, BarrierReport> {
        let shared = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if let Some(existing) = &state.terminal_close {
                return Box::pin(existing.clone());
            }
            state.closed = true;
            let active: Vec<(u64, K, H)> = std::mem::take(&mut state.active)
                .into_iter()
                .map(|(k, (id, h))| (id, k, h))
                .collect();
            let inner = Arc::clone(&self.inner);
            let mut ops_rx = self.inner.ops_wake.subscribe();
            let future: BoxFuture<'static, BarrierReport> = Box::pin(async move {
                let mut initiated = Vec::with_capacity(active.len());
                for (id, key, session) in active {
                    let closing = Self::make_closing(&inner, id, key, session);
                    initiated.push((id, closing.key, closing.wait));
                }
                loop {
                    ops_rx.borrow_and_update();
                    let pending = inner
                        .state
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .in_flight_ops;
                    if pending == 0 {
                        break;
                    }
                    if ops_rx.changed().await.is_err() {
                        break;
                    }
                }
                let mut all: Vec<(u64, K, Shared<BoxFuture<'static, CloseReport>>)> = {
                    let mut state = inner.state.lock().unwrap_or_else(|err| err.into_inner());
                    std::mem::take(&mut state.draining)
                        .into_values()
                        .map(|entry| (entry.id, entry.key, entry.wait))
                        .collect()
                };
                all.extend(initiated);
                all.sort_by_key(|(id, _, _)| *id);
                let futures = all.into_iter().map(|(_, key, wait)| async move {
                    let label = format!("{key:?}");
                    let report = wait.await;
                    SessionCloseOutcome {
                        stage: 0,
                        label,
                        report,
                    }
                });
                BarrierReport {
                    outcomes: join_all(futures).await,
                }
            });
            let shared = future.shared();
            state.terminal_close = Some(shared.clone());
            shared
        };
        Box::pin(shared)
    }
}

/// One routed output produced by a named declarative [`Route`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedDelivery<I> {
    pub rule: &'static str,
    pub intent: I,
}

/// A pure, stateless rule mapping a source session fact to zero, one, or many
/// target session intents.
pub struct Route<F, I> {
    name: &'static str,
    map: Box<dyn FactMapper<F, Vec<I>>>,
}

impl<F, I> Route<F, I> {
    pub fn one(
        name: &'static str,
        map: impl Fn(&F) -> Option<I> + SendOutsideWasm + SyncOutsideWasm + 'static,
    ) -> Self {
        Self {
            name,
            map: Box::new(move |fact: &F| map(fact).into_iter().collect()),
        }
    }

    pub fn many<It>(
        name: &'static str,
        map: impl Fn(&F) -> It + SendOutsideWasm + SyncOutsideWasm + 'static,
    ) -> Self
    where
        It: IntoIterator<Item = I>,
    {
        Self {
            name,
            map: Box::new(move |fact: &F| map(fact).into_iter().collect()),
        }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn evaluate(&self, fact: &F) -> Vec<I> {
        self.map.map(fact)
    }
}

/// Ordered collection of pure declarative [`Route`] rules from one source fact
/// type to one target intent type. Deterministically testable without host callbacks.
pub struct RouteTable<F, I> {
    routes: Vec<Route<F, I>>,
}

impl<F, I> Default for RouteTable<F, I> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F, I> RouteTable<F, I> {
    pub fn new() -> Self {
        Self { routes: Vec::new() }
    }

    pub fn add(&mut self, route: Route<F, I>) -> &mut Self {
        self.routes.push(route);
        self
    }

    pub fn route(
        mut self,
        name: &'static str,
        map: impl Fn(&F) -> Option<I> + SendOutsideWasm + SyncOutsideWasm + 'static,
    ) -> Self {
        self.routes.push(Route::one(name, map));
        self
    }

    pub fn route_many<It>(
        mut self,
        name: &'static str,
        map: impl Fn(&F) -> It + SendOutsideWasm + SyncOutsideWasm + 'static,
    ) -> Self
    where
        It: IntoIterator<Item = I>,
    {
        self.routes.push(Route::many(name, map));
        self
    }

    pub fn len(&self) -> usize {
        self.routes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }

    pub fn evaluate(&self, fact: &F) -> Vec<I> {
        let mut out = Vec::new();
        for route in &self.routes {
            out.extend(route.evaluate(fact));
        }
        out
    }

    pub fn evaluate_traced(&self, fact: &F) -> Vec<RoutedDelivery<I>> {
        let mut out = Vec::new();
        for route in &self.routes {
            let rule = route.name;
            for intent in route.evaluate(fact) {
                out.push(RoutedDelivery { rule, intent });
            }
        }
        out
    }

    pub fn evaluate_all<'a>(&self, facts: impl IntoIterator<Item = &'a F>) -> Vec<I>
    where
        F: 'a,
    {
        let mut out = Vec::new();
        for fact in facts {
            out.extend(self.evaluate(fact));
        }
        out
    }
}

/// How a [`Bridge`] handles an [`Event::Gap`] from its source fact stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GapPolicy {
    /// Record the gap in [`BridgeReport`] and keep routing subsequent items.
    Continue,
    /// Stop the bridge immediately and record a [`RouteError::Gap`].
    Stop,
}

/// Delivery or stream error recorded by a runtime [`Bridge`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteError {
    TargetClosed {
        rule: &'static str,
    },
    TargetFailed {
        rule: &'static str,
        error: ActorError,
    },
    TargetMissing {
        rule: &'static str,
    },
    Gap {
        after: u64,
        through: u64,
    },
}

/// Terminal summary produced when a [`Bridge`] stops or reaches end-of-stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BridgeReport {
    pub delivered: usize,
    pub gaps: usize,
    pub errors: Vec<RouteError>,
    pub cancelled: bool,
}

impl BridgeReport {
    pub fn is_clean(&self) -> bool {
        self.errors.is_empty()
    }
}

trait FactSink<F>: SendOutsideWasm + SyncOutsideWasm {
    fn deliver(&self, fact: &F) -> BoxFuture<'static, (usize, Vec<RouteError>)>;
}

struct InboxSink<F, Dst: RuntimeFeature> {
    target: Inbox<Dst>,
    table: RouteTable<F, Dst::Intent>,
}

impl<F, Dst: RuntimeFeature> FactSink<F> for InboxSink<F, Dst> {
    fn deliver(&self, fact: &F) -> BoxFuture<'static, (usize, Vec<RouteError>)> {
        let deliveries = self.table.evaluate_traced(fact);
        let target = self.target.clone();
        Box::pin(async move {
            let mut delivered = 0;
            let mut errors = Vec::new();
            for item in deliveries {
                match target.dispatch(item.intent).await {
                    Ok(_) => delivered += 1,
                    Err(ActorError::Closed) => {
                        errors.push(RouteError::TargetClosed { rule: item.rule })
                    }
                    Err(error) => errors.push(RouteError::TargetFailed {
                        rule: item.rule,
                        error,
                    }),
                }
            }
            (delivered, errors)
        })
    }
}

struct GroupSink<F, K, Dst: RuntimeFeature> {
    rule: &'static str,
    group: SessionGroup<K, Arc<Engine<Dst>>>,
    fail_on_missing: bool,
    map: Box<dyn FactMapper<F, Vec<(K, Dst::Intent)>>>,
}

impl<F, K, Dst> FactSink<F> for GroupSink<F, K, Dst>
where
    K: Ord + Clone + fmt::Debug + SendOutsideWasm + 'static,
    Dst: RuntimeFeature,
{
    fn deliver(&self, fact: &F) -> BoxFuture<'static, (usize, Vec<RouteError>)> {
        let items = self.map.map(fact);
        let group = self.group.clone();
        let rule = self.rule;
        let fail_on_missing = self.fail_on_missing;
        Box::pin(async move {
            let mut delivered = 0;
            let mut errors = Vec::new();
            for (key, intent) in items {
                let Some(engine) = group.get(&key) else {
                    if fail_on_missing {
                        errors.push(RouteError::TargetMissing { rule });
                    }
                    continue;
                };
                match engine.inbox().dispatch(intent).await {
                    Ok(_) => delivered += 1,
                    Err(ActorError::Closed) => errors.push(RouteError::TargetClosed { rule }),
                    Err(error) => errors.push(RouteError::TargetFailed { rule, error }),
                }
            }
            (delivered, errors)
        })
    }
}

/// Entry point for connecting a source fact stream to target session inboxes
/// or [`SessionGroup`]s via declarative [`Route`] rules.
pub struct Bridge;

impl Bridge {
    /// Start building a bridge fed by `engine`'s fact stream starting strictly after `after`.
    pub fn from_engine<S: RuntimeFeature>(
        engine: &Engine<S>,
        after: u64,
    ) -> Result<BridgeBuilder<S::Fact>, ActorError> {
        let stream = engine.facts(after).ok_or(ActorError::StartFailed)?;
        Ok(Self::from_stream(stream))
    }

    /// Start building a bridge fed by an explicit fact [`Event`] stream.
    pub fn from_stream<F: SendOutsideWasm + 'static>(
        stream: BoxStream<'static, Event<F>>,
    ) -> BridgeBuilder<F> {
        BridgeBuilder {
            stream,
            sinks: Vec::new(),
            gap_policy: GapPolicy::Continue,
        }
    }
}

/// Configures declarative routes from one source fact stream to one or more
/// heterogeneous target sessions.
pub struct BridgeBuilder<F> {
    stream: BoxStream<'static, Event<F>>,
    sinks: Vec<Box<dyn FactSink<F>>>,
    gap_policy: GapPolicy,
}

impl<F: SendOutsideWasm + 'static> BridgeBuilder<F> {
    pub fn gap_policy(mut self, policy: GapPolicy) -> Self {
        self.gap_policy = policy;
        self
    }

    /// Route each matching fact to at most one intent on `target`.
    pub fn route_to<Dst: RuntimeFeature>(
        self,
        name: &'static str,
        target: Inbox<Dst>,
        map: impl Fn(&F) -> Option<Dst::Intent> + SendOutsideWasm + SyncOutsideWasm + 'static,
    ) -> Self {
        self.route_table_to(target, RouteTable::new().route(name, map))
    }

    /// Route each matching fact to zero or more intents on `target`.
    pub fn route_many_to<Dst: RuntimeFeature, It>(
        self,
        name: &'static str,
        target: Inbox<Dst>,
        map: impl Fn(&F) -> It + SendOutsideWasm + SyncOutsideWasm + 'static,
    ) -> Self
    where
        It: IntoIterator<Item = Dst::Intent>,
    {
        self.route_table_to(target, RouteTable::new().route_many(name, map))
    }

    /// Attach a pre-built, independently testable [`RouteTable`] to `target`.
    pub fn route_table_to<Dst: RuntimeFeature>(
        mut self,
        target: Inbox<Dst>,
        table: RouteTable<F, Dst::Intent>,
    ) -> Self {
        self.sinks.push(Box::new(InboxSink { target, table }));
        self
    }

    /// Route facts dynamically to keyed child sessions owned by a [`SessionGroup`].
    pub fn route_to_group<K, Dst>(
        mut self,
        name: &'static str,
        group: SessionGroup<K, Arc<Engine<Dst>>>,
        fail_on_missing: bool,
        map: impl Fn(&F) -> Vec<(K, Dst::Intent)> + SendOutsideWasm + SyncOutsideWasm + 'static,
    ) -> Self
    where
        K: Ord + Clone + fmt::Debug + SendOutsideWasm + 'static,
        Dst: RuntimeFeature,
    {
        self.sinks.push(Box::new(GroupSink {
            rule: name,
            group,
            fail_on_missing,
            map: Box::new(map),
        }));
        self
    }

    /// Spawn the bridge loop on the active executor and return a managed handle.
    pub fn start(self) -> BridgeHandle {
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let mut stream = self.stream;
        let sinks = self.sinks;
        let gap_policy = self.gap_policy;

        let task = rust_runtime::spawn(async move {
            let mut report = BridgeReport::default();
            loop {
                let next = tokio::select! {
                    biased;
                    _ = stop.cancelled() => {
                        report.cancelled = true;
                        break;
                    }
                    item = stream.next() => item,
                };
                let Some(event) = next else {
                    break;
                };
                match event {
                    Event::Gap { after, through } => {
                        report.gaps += 1;
                        if gap_policy == GapPolicy::Stop {
                            report.errors.push(RouteError::Gap { after, through });
                            break;
                        }
                    }
                    Event::Item { value, .. } => {
                        for sink in &sinks {
                            let delivery = sink.deliver(&value);
                            let outcome = tokio::select! {
                                biased;
                                _ = stop.cancelled() => {
                                    report.cancelled = true;
                                    return report;
                                }
                                result = delivery => result,
                            };
                            report.delivered += outcome.0;
                            report.errors.extend(outcome.1);
                        }
                    }
                }
            }
            report
        });

        let wait: BoxFuture<'static, BridgeReport> = Box::pin(async move {
            match task.wait().await {
                Ok(report) => report,
                Err(_) => BridgeReport {
                    cancelled: true,
                    ..BridgeReport::default()
                },
            }
        });

        BridgeHandle {
            inner: Arc::new(BridgeInner {
                cancel,
                wait: wait.shared(),
            }),
        }
    }
}

struct BridgeInner {
    cancel: CancellationToken,
    wait: Shared<BoxFuture<'static, BridgeReport>>,
}

impl Drop for BridgeInner {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Handle to a live [`Bridge`]. Dropping the last clone cancels the bridge.
/// Implements [`ManagedSession`] so bridges can be closed in Stage 0 of a [`CloseBarrier`].
#[derive(Clone)]
pub struct BridgeHandle {
    inner: Arc<BridgeInner>,
}

impl BridgeHandle {
    pub fn cancel(&self) {
        self.inner.cancel.cancel();
    }

    pub fn wait(&self) -> BoxFuture<'static, BridgeReport> {
        Box::pin(self.inner.wait.clone())
    }

    pub fn close(&self) -> BoxFuture<'static, BridgeReport> {
        self.cancel();
        self.wait()
    }
}

impl ManagedSession for BridgeHandle {
    fn close_session(&self) -> BoxFuture<'static, CloseReport> {
        let fut = self.close();
        Box::pin(async move {
            let report = fut.await;
            let outcome = if report.is_clean() {
                Ok(())
            } else {
                let first = report.errors.first().map(|err| match err {
                    RouteError::TargetFailed { error, .. } => *error,
                    RouteError::TargetClosed { .. } => ActorError::Closed,
                    RouteError::TargetMissing { .. } | RouteError::Gap { .. } => {
                        ActorError::ExecutorStopped
                    }
                });
                Err(first.unwrap_or(ActorError::ExecutorStopped))
            };
            CloseReport {
                first_failure: None,
                outcome,
                cancelled: usize::from(report.cancelled),
                draining: 0,
                outstanding: 0,
                unacknowledged: 0,
            }
        })
    }
}
