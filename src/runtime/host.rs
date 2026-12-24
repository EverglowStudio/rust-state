//! The actor is the only producer of requests. Only the designated session
//! may complete them. Retain acceptance until acknowledged by the client.
use super::*;
use std::{
    collections::BTreeMap,
    fmt,
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::sync::watch;

pub(super) const DEFAULT_PENDING_LOG_CAPACITY: usize = 256;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct TaskRef {
    pub session: u64,
    pub generation: u64,
    pub id: TaskId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Outstanding,
    Accepted,
    Duplicate,
    Conflict,
    WrongSource,
    Retired,
    Busy,
    Rejected(Admission),
}

/// Redacted lifecycle phase of a tracked host work item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum HostWorkStatus {
    /// Queued in the host book and not yet claimed by an authorized executor.
    Queued,
    /// Claimed once by an authorized executor; payload has been removed from engine memory.
    Claimed,
    /// Cancellation was requested after claim; waiting for explicit host abort acknowledgement.
    CancelRequested,
}

/// Redacted classification derived from host work when enqueued.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkClassification {
    /// Isolate payload in the private vault (omitted from `Pending::work`, snapshots,
    /// `pending_updates()`, and `Debug` output; retrievable strictly once via authorized `claim`).
    pub sensitive: bool,
    /// Optional low-cardinality safe tag for observers (never raw URLs, tokens, or request bodies).
    pub kind: Option<String>,
    /// True when claiming requires a privileged [`ClaimToken`].
    pub privileged: bool,
    /// True when cancelling after claim cannot immediately abort the external effect.
    pub irreversible_once_claimed: bool,
    /// True when this work transfers/holds a native resource lease that requires strict
    /// two-phase completion + explicit `acknowledge` (cannot be collapsed by
    /// `complete_and_acknowledge`).
    pub requires_two_phase_ack: bool,
}

/// Redacted metadata for one host work item. Never carries raw sensitive payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct PendingMeta {
    pub task: TaskRef,
    pub status: HostWorkStatus,
    pub sensitive: bool,
    pub kind: Option<String>,
    pub privileged: bool,
    pub irreversible_once_claimed: bool,
    pub requires_two_phase_ack: bool,
}

/// Atomic redacted snapshot of tracked host work paired with its stream cursor.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct PendingSnapshot {
    pub revision: u64,
    pub cursor: u64,
    pub entries: Vec<PendingMeta>,
}

/// Terminal reason a tracked host work item left the redacted pending table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PendingRemoval {
    Completed,
    CancelledUnclaimed,
    CancelledAcknowledged,
}

/// One incremental redacted lifecycle change on [`Engine::pending_updates`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub enum PendingEvent {
    Added(PendingMeta),
    Updated(PendingMeta),
    Removed {
        task: TaskRef,
        reason: PendingRemoval,
    },
}

/// One redacted incremental update batch delivered on [`Engine::pending_updates`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct PendingUpdate {
    pub revision: u64,
    pub events: Vec<PendingEvent>,
}

/// Wrapper ensuring sensitive payloads never appear in `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct Redacted<T>(T);

impl<T> Redacted<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }

    pub fn expose(&self) -> &T {
        &self.0
    }

    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> AsRef<T> for Redacted<T> {
    fn as_ref(&self) -> &T {
        &self.0
    }
}

impl<T> fmt::Debug for Redacted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

struct AuthorityState {
    revoked: AtomicBool,
    privileged_allowed: AtomicBool,
}

/// Unforgeable owner capability authorizing one-time payload claims from an [`Engine`].
#[derive(Clone)]
pub struct ClaimAuthority {
    state: Arc<AuthorityState>,
}

impl Default for ClaimAuthority {
    fn default() -> Self {
        Self::new()
    }
}

impl ClaimAuthority {
    pub fn new() -> Self {
        Self {
            state: Arc::new(AuthorityState {
                revoked: AtomicBool::new(false),
                privileged_allowed: AtomicBool::new(true),
            }),
        }
    }

    /// Mint a non-privileged claim token bound to this authority.
    pub fn token(&self) -> ClaimToken {
        ClaimToken {
            authority: Arc::clone(&self.state),
            privileged: false,
        }
    }

    /// Mint a privileged claim token bound to this authority.
    pub fn privileged_token(&self) -> ClaimToken {
        ClaimToken {
            authority: Arc::clone(&self.state),
            privileged: true,
        }
    }

    /// Permanently revoke this authority so all derived tokens immediately fail claims.
    pub fn revoke(&self) {
        self.state.revoked.store(true, Ordering::Release);
    }

    pub fn is_revoked(&self) -> bool {
        self.state.revoked.load(Ordering::Acquire)
    }

    /// Dynamically enable or disable privileged claims without revoking non-privileged reads.
    pub fn set_privileged(&self, allowed: bool) {
        self.state
            .privileged_allowed
            .store(allowed, Ordering::Release);
    }

    pub fn is_privileged(&self) -> bool {
        !self.is_revoked() && self.state.privileged_allowed.load(Ordering::Acquire)
    }

    pub(super) fn authorizes(&self, token: &ClaimToken) -> bool {
        Arc::ptr_eq(&self.state, &token.authority) && !self.is_revoked()
    }

    pub(super) fn authorizes_privileged(&self, token: &ClaimToken) -> bool {
        self.authorizes(token)
            && token.privileged
            && self.state.privileged_allowed.load(Ordering::Acquire)
    }
}

impl fmt::Debug for ClaimAuthority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaimAuthority")
            .field("revoked", &self.is_revoked())
            .field("privileged", &self.is_privileged())
            .finish()
    }
}

/// Scoped authorization credential presented to [`Engine::claim`] and [`Engine::claim_ready`].
#[derive(Clone)]
pub struct ClaimToken {
    authority: Arc<AuthorityState>,
    privileged: bool,
}

impl ClaimToken {
    pub fn allows_privileged(&self) -> bool {
        self.privileged
            && !self.authority.revoked.load(Ordering::Acquire)
            && self.authority.privileged_allowed.load(Ordering::Acquire)
    }
}

impl fmt::Debug for ClaimToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ClaimToken(<redacted>)")
    }
}

/// One host work item claimed strictly once by an authorized executor.
/// `Debug` always redacts the payload so secrets cannot leak into diagnostic logs.
pub struct ClaimedTask<W> {
    pub task: TaskRef,
    pub meta: PendingMeta,
    payload: Redacted<W>,
}

impl<W> ClaimedTask<W> {
    pub fn payload(&self) -> &W {
        self.payload.as_ref()
    }

    pub fn into_payload(self) -> W {
        self.payload.into_inner()
    }
}

impl<W> fmt::Debug for ClaimedTask<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaimedTask")
            .field("task", &self.task)
            .field("meta", &self.meta)
            .field("payload", &"<redacted>")
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimError {
    Closed,
    Unauthorized,
    AlreadyClaimed,
    NotFound,
    WrongSource,
}

#[derive(Clone, Debug)]
pub struct Pending<W> {
    pub revision: u64,
    pub work: BTreeMap<TaskId, W>,
    pub tasks: BTreeMap<TaskId, TaskRef>,
}
impl<W> Default for Pending<W> {
    fn default() -> Self {
        Self {
            revision: 0,
            work: BTreeMap::new(),
            tasks: BTreeMap::new(),
        }
    }
}

/// Tracks claimed/cancelling host tasks so [`CloseHandle::wait`] blocks until the
/// host acknowledges cancellation or completes every claimed task (or force-cancels).
///
/// Every update method is invoked strictly under the [`Book`] mutex so stale counts
/// can never overwrite newer authoritative counts.
pub(super) struct DrainGate {
    wake: watch::Sender<(usize, bool)>,
}

impl Default for DrainGate {
    fn default() -> Self {
        Self {
            wake: watch::channel((0, false)).0,
        }
    }
}

impl DrainGate {
    /// Update the authoritative in-flight claimed/cancelling count while holding the Book lock.
    pub fn sync_locked(&self, count: usize, force_cancelled: bool) {
        self.wake.send_replace((count, force_cancelled));
    }

    pub async fn wait_drained(&self) {
        let mut rx = self.wake.subscribe();
        loop {
            let (count, force_cancelled) = *rx.borrow_and_update();
            if count == 0 || force_cancelled {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Erase the Sync bound at the external boundary. An engine with only
/// internal futures still accepts private, non-Clone and non-Sync payloads.
pub(super) trait Retained<T>: SendOutsideWasm + SyncOutsideWasm {
    fn value(&self) -> &T;
}
impl<T: SendOutsideWasm + SyncOutsideWasm> Retained<T> for T {
    fn value(&self) -> &T {
        self
    }
}

type Held<T> = Arc<dyn Retained<T>>;
type Capture<T> = fn(&T) -> Held<T>;
type StagedWork<W> = (TaskId, PendingMeta, Option<Held<W>>, Option<Redacted<W>>);

pub(super) struct Policy<W, R> {
    pub session: u64,
    pub generation: fn(&W) -> Option<u64>,
    pub classify: fn(&W) -> WorkClassification,
    pub sensitive: Option<fn(&W) -> bool>,
    pub keep_work: Capture<W>,
    pub copy: fn(&W) -> W,
    pub keep_reply: Capture<R>,
    pub same: fn(&R, &R) -> bool,
    pub capacity: usize,
}

impl<W, R> Policy<W, R> {
    pub fn classify_work(&self, work: &W) -> WorkClassification {
        let mut class = (self.classify)(work);
        if let Some(is_sensitive) = self.sensitive {
            if is_sensitive(work) {
                class.sensitive = true;
            }
        }
        class
    }
}

pub(super) struct TrackedHostTask {
    pub meta: PendingMeta,
    pub retired_in_store: bool,
}

/// Values displaced during a [`Book::publish`] commit, plus optional pending-log
/// notification. Drop strictly outside BOTH `Book` and `host_transition_lock`.
pub(super) struct PublishDisposal<W, R> {
    previous_pending: Option<Pending<Held<W>>>,
    dropped_vault: Vec<Redacted<W>>,
    dropped_work: Vec<Held<W>>,
    dropped_reply: Option<Held<R>>,
    evicted_update: Option<PendingUpdate>,
    notify_log: Option<EventLog<PendingUpdate>>,
}

impl<W, R> Default for PublishDisposal<W, R> {
    fn default() -> Self {
        Self {
            previous_pending: None,
            dropped_vault: Vec::new(),
            dropped_work: Vec::new(),
            dropped_reply: None,
            evicted_update: None,
            notify_log: None,
        }
    }
}

impl<W, R> PublishDisposal<W, R> {
    pub fn finish(mut self) {
        let notify_log = self.notify_log.take();
        drop(self);
        if let Some(log) = notify_log {
            log.notify();
        }
    }
}

pub(super) struct PublishOutcome<W, R> {
    pub pending: Pending<Held<W>>,
    pub pending_changed: bool,
    pub had_sensitive: bool,
    pub pending_meta: Vec<PendingMeta>,
    pub disposal: PublishDisposal<W, R>,
}

pub(super) struct Book<W, R> {
    pub pending: Pending<Held<W>>,
    pub accepted: BTreeMap<TaskRef, Held<R>>,
    pub tracked: BTreeMap<TaskId, TrackedHostTask>,
    pub vault: BTreeMap<TaskId, Redacted<W>>,
    pub retire_in_store: Vec<TaskId>,
    pub closing: bool,
    pub force_cancelled: bool,
    pub session: Option<u64>,
    pub claim_authority: Option<ClaimAuthority>,
    pub copy_work: Option<fn(&W) -> W>,
    pub pending_log: EventLog<PendingUpdate>,
    pub drain_gate: Arc<DrainGate>,
}

impl<W, R> Default for Book<W, R> {
    fn default() -> Self {
        Self::new(
            None,
            None,
            None,
            NonZeroUsize::new(DEFAULT_PENDING_LOG_CAPACITY).unwrap(),
        )
    }
}

impl<W, R> Book<W, R> {
    pub fn new(
        session: Option<u64>,
        claim_authority: Option<ClaimAuthority>,
        copy_work: Option<fn(&W) -> W>,
        pending_log_capacity: NonZeroUsize,
    ) -> Self {
        Self {
            pending: Pending::default(),
            accepted: BTreeMap::new(),
            tracked: BTreeMap::new(),
            vault: BTreeMap::new(),
            retire_in_store: Vec::new(),
            closing: false,
            force_cancelled: false,
            session,
            claim_authority,
            copy_work,
            pending_log: EventLog::new(pending_log_capacity),
            drain_gate: Arc::default(),
        }
    }

    pub fn inflight_claimed_count(&self) -> usize {
        self.tracked
            .values()
            .filter(|entry| entry.meta.status != HostWorkStatus::Queued)
            .count()
    }

    pub fn used_slots(&self) -> usize {
        self.tracked.len() + self.accepted.len()
    }

    pub fn host_work_status(&self, task: TaskRef) -> Option<HostWorkStatus> {
        if self.session != Some(task.session) {
            return None;
        }
        self.tracked
            .get(&task.id)
            .filter(|entry| entry.meta.task == task)
            .map(|entry| entry.meta.status)
    }

    pub fn snapshot_meta(&self) -> PendingSnapshot {
        PendingSnapshot {
            revision: self.pending.revision,
            cursor: self.pending_log.cursor(),
            entries: self
                .tracked
                .values()
                .map(|entry| entry.meta.clone())
                .collect(),
        }
    }

    fn sync_drain_locked(&self) {
        self.drain_gate
            .sync_locked(self.inflight_claimed_count(), self.force_cancelled);
    }

    /// Push a redacted update in strict lock-ordered revision sequence.
    /// Returns `(should_notify, evicted)` so caller wakes & drops outside the lock.
    fn record_update_locked(&self, events: Vec<PendingEvent>) -> (bool, Option<PendingUpdate>) {
        if events.is_empty() {
            return (false, None);
        }
        let (cursor, evicted) = self.pending_log.push_deferred(PendingUpdate {
            revision: self.pending.revision,
            events,
        });
        (cursor.is_some(), evicted)
    }
}

impl<W: 'static> Pending<Held<W>> {
    pub fn materialize(self, copy: fn(&W) -> W) -> Pending<W> {
        Pending {
            revision: self.revision,
            tasks: self.tasks,
            work: self
                .work
                .into_iter()
                .map(|(id, value)| (id, copy(value.as_ref().value())))
                .collect(),
        }
    }
}

/// Acknowledgement and eviction never run a product comparison, clone or
/// destructor under the registry mutex, even for a reentrant host attachment.
impl<W: 'static, R: 'static> Book<W, R> {
    pub fn disposition(&self, task: TaskRef) -> Disposition {
        if self.session != Some(task.session) {
            return Disposition::WrongSource;
        }
        if self.accepted.contains_key(&task) {
            return Disposition::Accepted;
        }
        match self.pending.tasks.get(&task.id) {
            Some(current) if *current == task => Disposition::Outstanding,
            Some(_) => Disposition::WrongSource,
            None => Disposition::Retired,
        }
    }

    pub fn inspect(
        shared: &Mutex<Self>,
        task: TaskRef,
        reply: &R,
        policy: &Policy<W, R>,
        auto_ack: bool,
    ) -> (Disposition, u64) {
        let (mut result, accepted, revision) = {
            let book = shared.lock().unwrap();
            let mut disposition = book.disposition(task);
            let keeps_receipt = !auto_ack
                || book
                    .tracked
                    .get(&task.id)
                    .is_some_and(|entry| entry.meta.requires_two_phase_ack);
            if disposition == Disposition::Outstanding
                && keeps_receipt
                && book.accepted.len() >= policy.capacity
            {
                disposition = Disposition::Busy;
            }
            (
                disposition,
                book.accepted.get(&task).cloned(),
                book.pending.revision,
            )
        };
        if let Some(prior) = accepted {
            result = if (policy.same)(prior.as_ref().value(), reply) {
                Disposition::Duplicate
            } else {
                Disposition::Conflict
            };
        }
        (result, revision)
    }

    /// Only the actor changes pending work. Moves sensitive `Effect::Run` payloads
    /// out of `effects` directly into the private vault before returning so no
    /// downstream publication callback can ever observe them.
    #[allow(clippy::too_many_arguments)]
    pub fn publish<S: Feature<Work = W, Reply = R>>(
        shared: &Mutex<Self>,
        admission: Admission,
        input_reply: Option<&R>,
        effects: &mut Vec<Effect<W>>,
        policy: &Policy<W, R>,
        hub: &Hub<S>,
        host: Option<(TaskRef, bool)>,
        reserved: usize,
        allow_sensitive: bool,
        capture_meta: bool,
    ) -> Result<PublishOutcome<W, R>, ActorError> {
        if admission != Admission::Applied {
            let (pending, pending_meta) = {
                let book = shared.lock().unwrap();
                let meta = if capture_meta {
                    book.tracked
                        .values()
                        .map(|entry| entry.meta.clone())
                        .collect()
                } else {
                    Vec::new()
                };
                (book.pending.clone(), meta)
            };
            return Ok(PublishOutcome {
                pending,
                pending_changed: false,
                had_sensitive: false,
                pending_meta,
                disposal: PublishDisposal::default(),
            });
        }

        // Prepare cloned receipts/work strictly outside the Book mutex.
        let mut completed_task: Option<(TaskRef, bool, Option<Held<R>>)> = None;
        if let (Some((task, auto_ack)), Some(reply)) = (host, input_reply) {
            let keep_receipt = !auto_ack
                || shared
                    .lock()
                    .unwrap()
                    .tracked
                    .get(&task.id)
                    .is_some_and(|entry| entry.meta.requires_two_phase_ack);
            let held_reply = keep_receipt.then(|| (policy.keep_reply)(reply));
            completed_task = Some((task, auto_ack, held_reply));
        }

        let mut cancelled_ids: Vec<TaskId> = Vec::new();
        let mut added: Vec<StagedWork<W>> = Vec::new();
        let mut had_sensitive = false;

        let raw_effects = std::mem::take(effects);
        let mut kept_effects = Vec::with_capacity(raw_effects.len());
        for effect in raw_effects {
            match effect {
                Effect::Cancel { id } => {
                    cancelled_ids.push(id);
                    kept_effects.push(Effect::Cancel { id });
                }
                Effect::Run { id, work } => {
                    if hub.pending().contains(&id) {
                        if let Some(generation) = (policy.generation)(&work) {
                            let task = TaskRef {
                                session: policy.session,
                                generation,
                                id,
                            };
                            let class = policy.classify_work(&work);
                            let meta = PendingMeta {
                                task,
                                status: HostWorkStatus::Queued,
                                sensitive: class.sensitive,
                                kind: class.kind,
                                privileged: class.privileged,
                                irreversible_once_claimed: class.irreversible_once_claimed,
                                requires_two_phase_ack: class.requires_two_phase_ack,
                            };
                            if class.sensitive {
                                if !allow_sensitive {
                                    drop(work);
                                    drop(added);
                                    drop(completed_task);
                                    drop(kept_effects);
                                    return Err(ActorError::ExecutorStopped);
                                }
                                had_sensitive = true;
                                // Move directly into the private vault — ZERO clones,
                                // and omit from `kept_effects` so observers never see it.
                                added.push((id, meta, None, Some(Redacted::new(work))));
                                continue;
                            } else {
                                let held = (policy.keep_work)(&work);
                                added.push((id, meta, Some(held), None));
                            }
                        }
                    }
                    kept_effects.push(Effect::Run { id, work });
                }
                other => kept_effects.push(other),
            }
        }
        *effects = kept_effects;

        let mut disposal = PublishDisposal::default();
        let mut events: Vec<PendingEvent> = Vec::new();
        let mut changed = false;

        let (final_next, pending_meta) = {
            let mut book = shared.lock().unwrap();

            // Compute exact post-commit slot usage before mutating any state.
            let mut tracked_delta: isize = 0;
            if let Some((task, _, _)) = &completed_task {
                if book.tracked.contains_key(&task.id) {
                    tracked_delta -= 1;
                }
            }
            let mut cancelling_or_removed_in_batch = BTreeMap::<TaskId, bool>::new();
            for id in &cancelled_ids {
                if let Some(entry) = book.tracked.get(id) {
                    let removes_entry = entry.meta.status == HostWorkStatus::Queued;
                    if cancelling_or_removed_in_batch
                        .insert(*id, removes_entry)
                        .is_none()
                        && removes_entry
                    {
                        tracked_delta -= 1;
                    }
                }
            }
            for (id, _, _, _) in &added {
                let already_counted = book.tracked.contains_key(id)
                    && !cancelling_or_removed_in_batch
                        .get(id)
                        .copied()
                        .unwrap_or(false)
                    && completed_task.as_ref().is_none_or(|(t, _, _)| t.id != *id);
                if !already_counted {
                    tracked_delta += 1;
                }
            }
            let tracked_after = (book.tracked.len() as isize + tracked_delta).max(0) as usize;
            let receipt_added = completed_task
                .as_ref()
                .is_some_and(|(task, _, held)| held.is_some() && !book.accepted.contains_key(task));
            let accepted_after = book.accepted.len() + usize::from(receipt_added);
            let used = tracked_after + accepted_after;
            if used > policy.capacity || reserved > policy.capacity - used {
                drop(book);
                drop(completed_task);
                drop(added);
                return Err(ActorError::ExecutorStopped);
            }

            // Clone book.pending exactly once under the lock — never reassign/drop
            // an older snapshot while holding the Book mutex.
            let mut next = book.pending.clone();

            if let Some((task, _, held_reply)) = completed_task {
                let removed_task = next.tasks.remove(&task.id).is_some();
                if let Some(w) = next.work.remove(&task.id) {
                    disposal.dropped_work.push(w);
                }
                if let Some(v) = book.vault.remove(&task.id) {
                    disposal.dropped_vault.push(v);
                }
                let removed_tracked = book.tracked.remove(&task.id).is_some();
                changed |= removed_task || removed_tracked;
                if removed_tracked {
                    events.push(PendingEvent::Removed {
                        task,
                        reason: PendingRemoval::Completed,
                    });
                }
                if let Some(reply_val) = held_reply {
                    disposal.dropped_reply = book.accepted.insert(task, reply_val);
                }
            }

            for id in cancelled_ids {
                if let Some(entry) = book.tracked.get_mut(&id) {
                    if entry.meta.status == HostWorkStatus::Queued {
                        let task = entry.meta.task;
                        book.tracked.remove(&id);
                        next.tasks.remove(&id);
                        if let Some(w) = next.work.remove(&id) {
                            disposal.dropped_work.push(w);
                        }
                        if let Some(v) = book.vault.remove(&id) {
                            disposal.dropped_vault.push(v);
                        }
                        events.push(PendingEvent::Removed {
                            task,
                            reason: PendingRemoval::CancelledUnclaimed,
                        });
                        changed = true;
                    } else {
                        // Claimed or already CancelRequested: retain in tracked until
                        // host confirms abort via `acknowledge_cancelled`.
                        let was_claimed = entry.meta.status == HostWorkStatus::Claimed;
                        entry.meta.status = HostWorkStatus::CancelRequested;
                        entry.retired_in_store = true;
                        let meta = entry.meta.clone();
                        let removed_pending = next.tasks.remove(&id).is_some();
                        if let Some(w) = next.work.remove(&id) {
                            disposal.dropped_work.push(w);
                        }
                        if let Some(v) = book.vault.remove(&id) {
                            disposal.dropped_vault.push(v);
                        }
                        if was_claimed || removed_pending {
                            events.push(PendingEvent::Updated(meta));
                            changed = true;
                        }
                    }
                } else {
                    let removed = next.tasks.remove(&id).is_some();
                    if let Some(w) = next.work.remove(&id) {
                        disposal.dropped_work.push(w);
                    }
                    if let Some(v) = book.vault.remove(&id) {
                        disposal.dropped_vault.push(v);
                    }
                    changed |= removed;
                }
            }

            for (id, meta, held_work, secret_work) in added {
                next.tasks.insert(id, meta.task);
                if let Some(held) = held_work {
                    if let Some(old) = next.work.insert(id, held) {
                        disposal.dropped_work.push(old);
                    }
                }
                if let Some(secret) = secret_work {
                    if let Some(old) = book.vault.insert(id, secret) {
                        disposal.dropped_vault.push(old);
                    }
                }
                events.push(PendingEvent::Added(meta.clone()));
                book.tracked.insert(
                    id,
                    TrackedHostTask {
                        meta,
                        retired_in_store: false,
                    },
                );
                changed = true;
            }

            if changed {
                next.revision = next
                    .revision
                    .checked_add(1)
                    .expect("pending revision exhausted");
                disposal.previous_pending =
                    Some(std::mem::replace(&mut book.pending, next.clone()));
            }

            // Linearize both drain-gate accounting and ordered pending-log append
            // under the Book mutex before releasing it.
            book.sync_drain_locked();
            let (should_notify, evicted) = book.record_update_locked(events);
            disposal.evicted_update = evicted;
            if should_notify {
                disposal.notify_log = Some(book.pending_log.clone());
            }

            let meta = if capture_meta {
                book.tracked
                    .values()
                    .map(|entry| entry.meta.clone())
                    .collect()
            } else {
                Vec::new()
            };
            (next, meta)
        };

        Ok(PublishOutcome {
            pending: final_next,
            pending_changed: changed,
            had_sensitive,
            pending_meta,
            disposal,
        })
    }

    /// Linearize graceful close initiation with `claim`: sets `book.closing = true`,
    /// transitions all currently `Claimed` tasks to `CancelRequested`, updates the
    /// drain gate and appends the redacted update in strict revision order under one lock.
    pub fn begin_close(shared: &Mutex<Self>) {
        let (notify_log, evicted) = {
            let mut book = shared.lock().unwrap_or_else(|e| e.into_inner());
            book.closing = true;
            let mut events = Vec::new();
            for entry in book.tracked.values_mut() {
                if entry.meta.status == HostWorkStatus::Claimed {
                    entry.meta.status = HostWorkStatus::CancelRequested;
                    events.push(PendingEvent::Updated(entry.meta.clone()));
                }
            }
            if !events.is_empty() {
                book.pending.revision = book
                    .pending
                    .revision
                    .checked_add(1)
                    .expect("pending revision exhausted");
            }
            book.sync_drain_locked();
            let (should_notify, evicted) = book.record_update_locked(events);
            (should_notify.then(|| book.pending_log.clone()), evicted)
        };
        drop(evicted);
        if let Some(log) = notify_log {
            log.notify();
        }
    }

    /// Linearize forced cancellation with claim/close under the Book mutex.
    pub fn force_cancel(shared: &Mutex<Self>) {
        let mut book = shared.lock().unwrap_or_else(|e| e.into_inner());
        book.closing = true;
        book.force_cancelled = true;
        book.sync_drain_locked();
    }

    /// Authorize and claim one queued host work item strictly once while open,
    /// linearized with `begin_close` under the Book mutex.
    pub fn claim_one(
        shared: &Mutex<Self>,
        task: TaskRef,
        auth: &ClaimToken,
    ) -> Result<ClaimedTask<W>, ClaimError> {
        let (meta, vault_payload, held_payload, copy_fn, notify_log, evicted) = {
            let mut guard = shared.lock().unwrap();
            let book = &mut *guard;
            if book.closing {
                return Err(ClaimError::Closed);
            }
            if book.session != Some(task.session) {
                return Err(ClaimError::WrongSource);
            }
            let Some(authority) = book.claim_authority.as_ref() else {
                return Err(ClaimError::Unauthorized);
            };
            if !authority.authorizes(auth) {
                return Err(ClaimError::Unauthorized);
            }
            let allow_privileged = authority.authorizes_privileged(auth);
            let copy_fn = book.copy_work;

            let Some(entry) = book.tracked.get_mut(&task.id) else {
                return Err(ClaimError::NotFound);
            };
            if entry.meta.task != task {
                return Err(ClaimError::WrongSource);
            }
            if entry.meta.status != HostWorkStatus::Queued {
                return Err(ClaimError::AlreadyClaimed);
            }
            if entry.meta.privileged && !allow_privileged {
                return Err(ClaimError::Unauthorized);
            }

            let vault_payload = book.vault.remove(&task.id);
            let held_payload = book.pending.work.remove(&task.id);
            if vault_payload.is_none() && (held_payload.is_none() || copy_fn.is_none()) {
                return Err(ClaimError::AlreadyClaimed);
            }
            entry.meta.status = HostWorkStatus::Claimed;
            let meta = entry.meta.clone();
            book.pending.revision = book
                .pending
                .revision
                .checked_add(1)
                .expect("pending revision exhausted");
            book.sync_drain_locked();
            let (should_notify, evicted) =
                book.record_update_locked(vec![PendingEvent::Updated(meta.clone())]);
            (
                meta,
                vault_payload,
                held_payload,
                copy_fn,
                should_notify.then(|| book.pending_log.clone()),
                evicted,
            )
        };

        drop(evicted);
        if let Some(log) = notify_log {
            log.notify();
        }

        let payload = match vault_payload {
            Some(secret) => secret,
            None => {
                let held = held_payload.expect("checked present");
                let copy = copy_fn.expect("checked present");
                let cloned = copy(held.as_ref().value());
                drop(held);
                Redacted::new(cloned)
            }
        };
        Ok(ClaimedTask {
            task,
            meta,
            payload,
        })
    }

    /// Authorize and claim all currently queued host work items permitted by `auth`,
    /// linearized with `begin_close` under the Book mutex.
    pub fn claim_ready(
        shared: &Mutex<Self>,
        auth: &ClaimToken,
    ) -> Result<Vec<ClaimedTask<W>>, ClaimError> {
        let (claimed_raw, copy_fn, notify_log, evicted) = {
            let mut guard = shared.lock().unwrap();
            let book = &mut *guard;
            if book.closing {
                return Err(ClaimError::Closed);
            }
            let Some(authority) = book.claim_authority.as_ref() else {
                return Err(ClaimError::Unauthorized);
            };
            if !authority.authorizes(auth) {
                return Err(ClaimError::Unauthorized);
            }
            let allow_privileged = authority.authorizes_privileged(auth);
            let copy_fn = book.copy_work;

            let ids: Vec<TaskId> = book
                .tracked
                .iter()
                .filter(|(_, entry)| {
                    entry.meta.status == HostWorkStatus::Queued
                        && (!entry.meta.privileged || allow_privileged)
                })
                .map(|(id, _)| *id)
                .collect();

            let mut claimed_raw = Vec::with_capacity(ids.len());
            let mut events = Vec::with_capacity(ids.len());
            for id in ids {
                let vault_payload = book.vault.remove(&id);
                let held_payload = book.pending.work.remove(&id);
                if vault_payload.is_none() && (held_payload.is_none() || copy_fn.is_none()) {
                    continue;
                }
                if let Some(entry) = book.tracked.get_mut(&id) {
                    entry.meta.status = HostWorkStatus::Claimed;
                    let meta = entry.meta.clone();
                    events.push(PendingEvent::Updated(meta.clone()));
                    claimed_raw.push((meta.task, meta, vault_payload, held_payload));
                }
            }
            if !events.is_empty() {
                book.pending.revision = book
                    .pending
                    .revision
                    .checked_add(1)
                    .expect("pending revision exhausted");
            }
            book.sync_drain_locked();
            let (should_notify, evicted) = book.record_update_locked(events);
            (
                claimed_raw,
                copy_fn,
                should_notify.then(|| book.pending_log.clone()),
                evicted,
            )
        };

        drop(evicted);
        if let Some(log) = notify_log {
            log.notify();
        }

        let mut out = Vec::with_capacity(claimed_raw.len());
        for (task, meta, vault_payload, held_payload) in claimed_raw {
            let payload = match vault_payload {
                Some(secret) => secret,
                None => {
                    let held = held_payload.expect("checked present");
                    let copy = copy_fn.expect("checked present");
                    let cloned = copy(held.as_ref().value());
                    drop(held);
                    Redacted::new(cloned)
                }
            };
            out.push(ClaimedTask {
                task,
                meta,
                payload,
            });
        }
        Ok(out)
    }

    /// Acknowledge host-side abort/cancellation for a batch of `CancelRequested` tasks,
    /// serialized against host completion via `transition_lock` so Store and host book
    /// can never disagree on retirement. Rejects `Queued` and uncancelled `Claimed` tasks.
    pub fn acknowledge_cancelled_batch(
        transition_lock: &Mutex<()>,
        shared: &Mutex<Self>,
        tasks: &[TaskRef],
    ) -> usize {
        let mut dropped_work: Vec<Held<W>> = Vec::new();
        let mut dropped_vault: Vec<Redacted<W>> = Vec::new();
        let (acked, notify_log, evicted) = {
            let _transition = transition_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut book = shared.lock().unwrap();
            let mut acked = 0usize;
            let mut events = Vec::new();
            for &task in tasks {
                if book.session != Some(task.session) {
                    continue;
                }
                let can_ack = book.tracked.get(&task.id).is_some_and(|entry| {
                    entry.meta.task == task && entry.meta.status == HostWorkStatus::CancelRequested
                });
                if !can_ack {
                    continue;
                }
                let entry = book.tracked.remove(&task.id).expect("checked present");
                if !entry.retired_in_store {
                    book.retire_in_store.push(task.id);
                }
                book.pending.tasks.remove(&task.id);
                if let Some(w) = book.pending.work.remove(&task.id) {
                    dropped_work.push(w);
                }
                if let Some(v) = book.vault.remove(&task.id) {
                    dropped_vault.push(v);
                }
                events.push(PendingEvent::Removed {
                    task,
                    reason: PendingRemoval::CancelledAcknowledged,
                });
                acked += 1;
            }
            if acked > 0 {
                book.pending.revision = book
                    .pending
                    .revision
                    .checked_add(1)
                    .expect("pending revision exhausted");
            }
            book.sync_drain_locked();
            let (should_notify, evicted) = book.record_update_locked(events);
            (
                acked,
                should_notify.then(|| book.pending_log.clone()),
                evicted,
            )
        };
        drop(evicted);
        drop(dropped_work);
        drop(dropped_vault);
        if let Some(log) = notify_log {
            log.notify();
        }
        acked
    }

    /// Acknowledge a batch of accepted completion receipts in a single lock acquisition,
    /// dropping all released receipts strictly outside the mutex.
    pub fn acknowledge_batch(shared: &Mutex<Self>, tasks: &[TaskRef]) -> usize {
        let mut removed: Vec<Held<R>> = Vec::with_capacity(tasks.len());
        {
            let mut book = shared.lock().unwrap();
            for task in tasks {
                if let Some(receipt) = book.accepted.remove(task) {
                    removed.push(receipt);
                }
            }
        }
        let count = removed.len();
        drop(removed);
        count
    }
}
