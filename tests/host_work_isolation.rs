//! Tests for R3: decoupled redacted `pending_updates()`, private sensitive
//! payload isolation with one-time authorized `claim`, cancellation drain
//! acknowledgement gate, batch acknowledgement, and tiered lease acknowledgement.
#![cfg(all(feature = "runtime", not(target_arch = "wasm32")))]

use futures_util::{FutureExt, StreamExt};
use rust_runtime::actor::ActorError;
use rust_state::{
    Admission, ClaimAuthority, ClaimError, Context, Disposition, Engine, Event, Feature,
    HostWorkStatus, Input, PendingEvent, PendingRemoval, TaskId, TaskRef, WorkClassification,
};
use std::{
    num::NonZeroUsize,
    sync::{
        Arc, Barrier, OnceLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum WorkKind {
    SecretImport,
    PublicCommand,
    ResourceLease,
}

#[derive(Clone)]
struct SecretTracker {
    secret: Arc<String>,
    live: Arc<AtomicUsize>,
}

impl SecretTracker {
    fn new(secret: impl Into<String>, live: Arc<AtomicUsize>) -> Self {
        live.fetch_add(1, Ordering::SeqCst);
        Self {
            secret: Arc::new(secret.into()),
            live,
        }
    }
}

impl PartialEq for SecretTracker {
    fn eq(&self, other: &Self) -> bool {
        self.secret == other.secret
    }
}
impl Eq for SecretTracker {}

impl Drop for SecretTracker {
    fn drop(&mut self) {
        if Arc::strong_count(&self.secret) == 1 {
            self.live.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[derive(Clone)]
struct HostJob {
    kind: WorkKind,
    privileged: bool,
    payload: Option<SecretTracker>,
    code: u32,
    on_drop: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl PartialEq for HostJob {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.privileged == other.privileged
            && self.payload == other.payload
            && self.code == other.code
    }
}
impl Eq for HostJob {}

impl Drop for HostJob {
    fn drop(&mut self) {
        if let Some(hook) = self.on_drop.take() {
            if Arc::strong_count(&hook) == 1 {
                hook();
            }
        }
    }
}

fn job(kind: WorkKind, privileged: bool, payload: Option<SecretTracker>, code: u32) -> HostJob {
    HostJob {
        kind,
        privileged,
        payload,
        code,
        on_drop: None,
    }
}

#[derive(Clone)]
struct HostReply {
    code: u32,
    on_drop: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl PartialEq for HostReply {
    fn eq(&self, other: &Self) -> bool {
        self.code == other.code
    }
}
impl Eq for HostReply {}

impl Drop for HostReply {
    fn drop(&mut self) {
        if let Some(hook) = self.on_drop.take() {
            if Arc::strong_count(&hook) == 1 {
                hook();
            }
        }
    }
}

enum HostIntent {
    Enqueue(HostJob),
    Cancel(TaskId),
}

#[derive(Default)]
struct HostFeature {
    completed: Vec<u32>,
}

impl Feature for HostFeature {
    const SCHEMA: &'static str = "r3-host-work/v1";
    type Intent = HostIntent;
    type Reply = HostReply;
    type Work = HostJob;
    type ExpectedReply = u32;
    type Fact = u32;
    type View = Vec<u32>;
    type Metric = ();

    fn expected(work: &HostJob) -> u32 {
        work.code
    }
    fn accepts(&self, _: TaskId, expected: &u32, reply: &HostReply) -> bool {
        *expected == reply.code
    }
    fn view(&self) -> Vec<u32> {
        self.completed.clone()
    }
    fn reduce(&mut self, input: &Input<HostIntent, HostReply>, cx: &mut Context<HostJob, u32>) {
        match input {
            Input::Send(HostIntent::Enqueue(job)) => {
                let code = job.code;
                cx.run(job.clone());
                cx.fact(code);
            }
            Input::Send(HostIntent::Cancel(id)) => {
                cx.cancel(*id);
            }
            Input::Receive { reply, .. } => {
                self.completed.push(reply.code);
                cx.fact(reply.code);
            }
        }
    }
}

fn classify_job(job: &HostJob) -> WorkClassification {
    match job.kind {
        WorkKind::SecretImport => WorkClassification {
            sensitive: true,
            kind: Some("secret_import".into()),
            privileged: job.privileged,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        WorkKind::PublicCommand => WorkClassification {
            sensitive: false,
            kind: Some("public_command".into()),
            privileged: job.privileged,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        WorkKind::ResourceLease => WorkClassification {
            sensitive: false,
            kind: Some("resource_lease".into()),
            privileged: false,
            irreversible_once_claimed: true,
            requires_two_phase_ack: true,
        },
    }
}

fn build_engine(authority: Option<ClaimAuthority>, capacity: usize) -> Engine<HostFeature> {
    let mut builder = Engine::builder(HostFeature::default())
        .events(NonZeroUsize::new(32).unwrap())
        .external(42, |_| Some(7), NonZeroUsize::new(capacity).unwrap())
        .classify_host_work(classify_job)
        .reserve_host(|_, intent| usize::from(matches!(intent, HostIntent::Enqueue(_))));
    if let Some(auth) = authority {
        builder = builder.claim_authority(auth);
    }
    builder
        .start(|_, _, _| async { unreachable!("all jobs are host-owned") })
        .unwrap()
}

fn task_ref(id: TaskId) -> TaskRef {
    TaskRef {
        session: 42,
        generation: 7,
        id,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn sensitive_payload_is_isolated_from_pending_updates_snapshots_facts_and_debug_logs() {
    let secret = "https://vault.example/import?token=SUPER_SECRET_TOKEN_99";
    let live_secrets = Arc::new(AtomicUsize::new(0));
    let auth = ClaimAuthority::new();
    let token = auth.privileged_token();
    let engine = build_engine(Some(auth.clone()), 4);

    let mut ui_views = engine.updates();
    let _ = ui_views.next().await.unwrap().unwrap();
    let (initial_meta, mut pending_stream) = engine.observe_pending();
    assert!(initial_meta.entries.is_empty());
    let mut fact_stream = engine.facts(0).unwrap();

    engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::SecretImport,
            true,
            Some(SecretTracker::new(secret, Arc::clone(&live_secrets))),
            101,
        )))
        .await
        .unwrap();

    // Exactly one copy of the secret exists inside the engine's private vault.
    assert_eq!(live_secrets.load(Ordering::SeqCst), 1);

    // 1) Ordinary Pending::work omits sensitive work completely.
    let pending = engine.pending();
    assert!(pending.work.is_empty());
    assert_eq!(pending.tasks.len(), 1);
    assert_eq!(pending.tasks[&1], task_ref(1));

    // 2) Redacted snapshot & incremental pending_updates stream contain metadata only, NEVER the secret.
    let meta_snap = engine.pending_meta();
    assert_eq!(meta_snap.entries.len(), 1);
    assert_eq!(meta_snap.entries[0].status, HostWorkStatus::Queued);
    assert!(meta_snap.entries[0].sensitive);
    assert_eq!(meta_snap.entries[0].kind.as_deref(), Some("secret_import"));
    assert!(!format!("{meta_snap:?}").contains(secret));

    let added_event = pending_stream.next().await.unwrap();
    assert!(!format!("{added_event:?}").contains(secret));
    match added_event {
        Event::Item { value, .. } => {
            assert_eq!(
                value.events,
                vec![PendingEvent::Added(meta_snap.entries[0].clone())]
            );
        }
        other => panic!("unexpected pending event: {other:?}"),
    }

    // 3) Facts & UI updates contain zero secrets; pending stream is decoupled from UI view updates.
    let fact_event = fact_stream.next().await.unwrap();
    assert!(!format!("{fact_event:?}").contains(secret));
    assert!(ui_views.next().now_or_never().is_none());

    // 4) Authorized one-time claim moves payload out of engine memory; Debug MUST redact it!
    assert!(!format!("{auth:?}").contains(secret));
    assert!(!format!("{token:?}").contains(secret));
    let claimed = engine.claim(task_ref(1), &token).unwrap();
    let debug_claimed = format!("{claimed:?}");
    assert!(debug_claimed.contains("<redacted>"));
    assert!(!debug_claimed.contains(secret));
    assert_eq!(claimed.meta.status, HostWorkStatus::Claimed);
    assert_eq!(
        claimed.payload().payload.as_ref().unwrap().secret.as_str(),
        secret
    );

    // Claim emitted an incremental Updated event on pending_updates() WITHOUT triggering a UI view update.
    let claim_update = pending_stream.next().await.unwrap();
    assert!(ui_views.next().now_or_never().is_none());
    match claim_update {
        Event::Item { value, .. } => {
            assert_eq!(
                value.events,
                vec![PendingEvent::Updated(claimed.meta.clone())]
            );
        }
        other => panic!("unexpected claim update: {other:?}"),
    }

    // Dropping the claimed task frees the last copy of the secret — ZERO copies remain in Engine!
    drop(claimed);
    assert_eq!(live_secrets.load(Ordering::SeqCst), 0);

    // Complete cleanly and close.
    let done = engine
        .complete_and_acknowledge(
            task_ref(1),
            HostReply {
                code: 101,
                on_drop: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(done.disposition, Some(Disposition::Accepted));
    assert!(engine.unacknowledged().is_empty());
    assert!(engine.begin_close().wait().await.is_clean());
    // Stream terminates cleanly on engine close.
    let completed_ev = pending_stream.next().await.unwrap();
    match completed_ev {
        Event::Item { value, .. } => {
            assert_eq!(
                value.events,
                vec![PendingEvent::Removed {
                    task: task_ref(1),
                    reason: PendingRemoval::Completed,
                }]
            );
        }
        other => panic!("unexpected completion event: {other:?}"),
    }
    assert!(pending_stream.next().await.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn one_time_claim_exhaustion_authorization_and_closed_rejection() {
    let live_secrets = Arc::new(AtomicUsize::new(0));
    let auth = ClaimAuthority::new();
    let ro_token = auth.token();
    let rw_token = auth.privileged_token();
    let foreign_token = ClaimAuthority::new().privileged_token();

    // Unconfigured authority fails closed.
    let locked_engine = build_engine(None, 2);
    locked_engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::SecretImport,
            false,
            Some(SecretTracker::new("s0", Arc::clone(&live_secrets))),
            1,
        )))
        .await
        .unwrap();
    assert_eq!(
        locked_engine.claim(task_ref(1), &rw_token).unwrap_err(),
        ClaimError::Unauthorized
    );
    assert_eq!(
        locked_engine.claim_ready(&rw_token).unwrap_err(),
        ClaimError::Unauthorized
    );
    assert!(locked_engine.begin_close().wait().await.outstanding == 1);
    drop(locked_engine);
    assert_eq!(live_secrets.load(Ordering::SeqCst), 0);

    // Configured authority enforces foreign rejection, privilege gating, dynamic downgrade,
    // revocation, one-time exhaustion, and closed rejection.
    let engine = build_engine(Some(auth.clone()), 6);
    engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::SecretImport,
            true,
            Some(SecretTracker::new("priv-secret", Arc::clone(&live_secrets))),
            10,
        )))
        .await
        .unwrap();
    engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::SecretImport,
            false,
            Some(SecretTracker::new("read-secret", Arc::clone(&live_secrets))),
            20,
        )))
        .await
        .unwrap();
    engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::SecretImport,
            false,
            Some(SecretTracker::new(
                "cancel-unclaimed",
                Arc::clone(&live_secrets),
            )),
            30,
        )))
        .await
        .unwrap();
    assert_eq!(live_secrets.load(Ordering::SeqCst), 3);

    // Foreign authority rejected.
    assert_eq!(
        engine.claim(task_ref(1), &foreign_token).unwrap_err(),
        ClaimError::Unauthorized
    );
    // Wrong session/generation or missing task rejected.
    assert_eq!(
        engine
            .claim(
                TaskRef {
                    session: 99,
                    generation: 7,
                    id: 1,
                },
                &rw_token,
            )
            .unwrap_err(),
        ClaimError::WrongSource
    );
    assert_eq!(
        engine
            .claim(
                TaskRef {
                    session: 42,
                    generation: 8,
                    id: 1,
                },
                &rw_token,
            )
            .unwrap_err(),
        ClaimError::WrongSource
    );
    assert_eq!(
        engine.claim(task_ref(999), &rw_token).unwrap_err(),
        ClaimError::NotFound
    );

    // Unclaimed cancel drops secret payload immediately and emits CancelledUnclaimed.
    engine.dispatch(HostIntent::Cancel(3)).await.unwrap();
    assert_eq!(live_secrets.load(Ordering::SeqCst), 2);
    assert_eq!(engine.host_work_status(task_ref(3)), None);

    // Read-only token cannot claim privileged task 1, but claim_ready claims non-privileged task 2.
    assert_eq!(
        engine.claim(task_ref(1), &ro_token).unwrap_err(),
        ClaimError::Unauthorized
    );
    assert_eq!(
        engine.host_work_status(task_ref(1)),
        Some(HostWorkStatus::Queued)
    );
    let ready = engine.claim_ready(&ro_token).unwrap();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].task, task_ref(2));
    // One-time exhaustion: second claim on task 2 fails with AlreadyClaimed.
    assert_eq!(
        engine.claim(task_ref(2), &rw_token).unwrap_err(),
        ClaimError::AlreadyClaimed
    );
    drop(ready);
    assert_eq!(live_secrets.load(Ordering::SeqCst), 1);

    // Dynamic privilege downgrade blocks rw_token from claiming privileged task 1.
    auth.set_privileged(false);
    assert!(!rw_token.allows_privileged());
    assert_eq!(
        engine.claim(task_ref(1), &rw_token).unwrap_err(),
        ClaimError::Unauthorized
    );
    auth.set_privileged(true);

    // Revoking authority blocks all claims immediately.
    auth.revoke();
    assert_eq!(
        engine.claim(task_ref(1), &rw_token).unwrap_err(),
        ClaimError::Unauthorized
    );
    assert_eq!(
        engine.claim_ready(&ro_token).unwrap_err(),
        ClaimError::Unauthorized
    );

    // Begin close -> claims fail with Closed; ack task 2 so close finishes cleanly on drained tasks.
    let close = engine.begin_close();
    assert_eq!(
        engine.claim(task_ref(1), &rw_token).unwrap_err(),
        ClaimError::Closed
    );
    assert_eq!(
        engine.claim_ready(&rw_token).unwrap_err(),
        ClaimError::Closed
    );
    assert!(engine.acknowledge_cancelled(task_ref(2)));
    let report = close.wait().await;
    assert_eq!(report.draining, 0);
    assert_eq!(report.outstanding, 1); // unclaimed task 1 remained queued
    drop(engine);
    assert_eq!(live_secrets.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_drain_gate_blocks_close_until_acknowledge_cancelled() {
    let auth = ClaimAuthority::new();
    let token = auth.privileged_token();

    // Path A: reducer cancels a claimed task; task transitions to CancelRequested, holds capacity,
    // blocks close.wait() until acknowledge_cancelled(task).
    let engine = build_engine(Some(auth.clone()), 1);
    let mut updates = engine.pending_updates();
    engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::PublicCommand,
            false,
            None,
            7,
        )))
        .await
        .unwrap();
    let _ = updates.next().await.unwrap(); // Added
    let claimed = engine.claim(task_ref(1), &token).unwrap();
    drop(claimed);
    let _ = updates.next().await.unwrap(); // Updated(Claimed)

    // Reducer cancels task 1: it MUST stay tracked as CancelRequested!
    engine.dispatch(HostIntent::Cancel(1)).await.unwrap();
    assert_eq!(
        engine.host_work_status(task_ref(1)),
        Some(HostWorkStatus::CancelRequested)
    );
    assert_eq!(engine.unacknowledged_cancellations(), vec![task_ref(1)]);
    match updates.next().await.unwrap() {
        Event::Item { value, .. } => {
            assert_eq!(value.events.len(), 1);
            assert!(matches!(
                &value.events[0],
                PendingEvent::Updated(meta) if meta.status == HostWorkStatus::CancelRequested
            ));
        }
        other => panic!("expected CancelRequested update, got {other:?}"),
    }

    // Capacity of 1 is still occupied by the unacknowledged CancelRequested task!
    let busy = engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::PublicCommand,
            false,
            None,
            8,
        )))
        .await
        .unwrap();
    assert_eq!(busy.admission, Admission::Busy);

    // begin_close().wait() MUST block until host confirms abort!
    let close = engine.begin_close();
    let mut close_fut = Box::pin(close.wait());
    assert!(close_fut.as_mut().now_or_never().is_none());

    // Host confirms abort -> unblocks close cleanly!
    assert!(engine.acknowledge_cancelled(task_ref(1)));
    assert!(!engine.acknowledge_cancelled(task_ref(1)));
    assert!(engine.unacknowledged_cancellations().is_empty());
    let report = close_fut.await;
    assert!(report.is_clean(), "expected clean close report: {report:?}");

    // Path B: begin_close() directly marks two claimed tasks CancelRequested;
    // one completes, one is batch-cancel-acknowledged -> clean close!
    let engine_b = build_engine(Some(auth.clone()), 4);
    for code in [11, 22] {
        engine_b
            .dispatch(HostIntent::Enqueue(job(
                WorkKind::PublicCommand,
                false,
                None,
                code,
            )))
            .await
            .unwrap();
    }
    let claimed_b = engine_b.claim_ready(&token).unwrap();
    assert_eq!(claimed_b.len(), 2);

    let close_b = engine_b.begin_close();
    assert_eq!(
        engine_b.host_work_status(task_ref(1)),
        Some(HostWorkStatus::CancelRequested)
    );
    assert_eq!(
        engine_b.host_work_status(task_ref(2)),
        Some(HostWorkStatus::CancelRequested)
    );
    let mut close_b_fut = Box::pin(close_b.wait());
    assert!(close_b_fut.as_mut().now_or_never().is_none());

    // Task 1 finishes normally via complete_and_acknowledge; task 2 still blocks close.
    engine_b
        .complete_and_acknowledge(
            task_ref(1),
            HostReply {
                code: 11,
                on_drop: None,
            },
        )
        .await
        .unwrap();
    assert!(close_b_fut.as_mut().now_or_never().is_none());

    // Task 2 confirms abort via batch ack -> unblocks close cleanly!
    assert_eq!(
        engine_b.acknowledge_cancelled_batch(&[task_ref(2), task_ref(99)]),
        1
    );
    assert!(close_b_fut.await.is_clean());

    // Path C: force cancel() unblocks without deadlock and reports draining == 1 (!is_clean).
    let engine_c = build_engine(Some(auth), 2);
    engine_c
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::PublicCommand,
            false,
            None,
            33,
        )))
        .await
        .unwrap();
    let _ = engine_c.claim(task_ref(1), &token).unwrap();
    let close_c = engine_c.begin_close();
    let mut close_c_fut = Box::pin(close_c.wait());
    assert!(close_c_fut.as_mut().now_or_never().is_none());
    engine_c.cancel();
    let report_c = close_c_fut.await;
    assert!(!report_c.is_clean());
    assert_eq!(report_c.draining, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn batch_acknowledge_tiered_lease_enforcement_and_reentrant_drop_outside_lock() {
    let owner: Arc<OnceLock<Weak<Engine<HostFeature>>>> = Arc::default();
    let drop_checks = Arc::new(AtomicUsize::new(0));
    let engine = Arc::new(build_engine(None, 6));
    owner.set(Arc::downgrade(&engine)).ok().unwrap();

    let make_hook = |task: TaskRef| {
        let weak = Arc::clone(&owner);
        let checks = Arc::clone(&drop_checks);
        Arc::new(move || {
            let eng = weak.get().unwrap().upgrade().unwrap();
            // Re-acquiring Engine host lock inside Drop proves receipts drop strictly outside mutex!
            assert_eq!(eng.disposition(task), Disposition::Retired);
            assert!(!eng.unacknowledged().contains(&task));
            checks.fetch_add(1, Ordering::SeqCst);
        }) as Arc<dyn Fn() + Send + Sync>
    };

    // Enqueue 3 non-lease commands + 1 native resource lease command.
    for (kind, code) in [
        (WorkKind::PublicCommand, 1),
        (WorkKind::PublicCommand, 2),
        (WorkKind::PublicCommand, 3),
        (WorkKind::ResourceLease, 4),
    ] {
        engine
            .dispatch(HostIntent::Enqueue(job(kind, false, None, code)))
            .await
            .unwrap();
    }

    // Task 1: single-step complete_and_acknowledge skips two-phase receipt retention.
    let single = engine
        .complete_and_acknowledge(
            task_ref(1),
            HostReply {
                code: 1,
                on_drop: Some(make_hook(task_ref(1))),
            },
        )
        .await
        .unwrap();
    assert_eq!(single.disposition, Some(Disposition::Accepted));
    assert!(engine.unacknowledged().is_empty());

    // Task 2 & 3: standard two-phase complete retains receipts until acknowledge_batch.
    for id in [2u64, 3u64] {
        let dec = engine
            .complete(
                task_ref(id),
                HostReply {
                    code: id as u32,
                    on_drop: Some(make_hook(task_ref(id))),
                },
            )
            .await
            .unwrap();
        assert_eq!(dec.disposition, Some(Disposition::Accepted));
    }

    // Task 4 (ResourceLease): complete_and_acknowledge MUST preserve strict two-phase ack!
    let lease = engine
        .complete_and_acknowledge(
            task_ref(4),
            HostReply {
                code: 4,
                on_drop: Some(make_hook(task_ref(4))),
            },
        )
        .await
        .unwrap();
    assert_eq!(lease.disposition, Some(Disposition::Accepted));
    assert_eq!(
        engine.unacknowledged(),
        vec![task_ref(2), task_ref(3), task_ref(4)]
    );

    // Batch acknowledge all 3 receipts in one call (including duplicate & unknown refs).
    let acked = engine.acknowledge_batch(&[
        task_ref(2),
        task_ref(3),
        task_ref(2),
        task_ref(99),
        task_ref(4),
    ]);
    assert_eq!(acked, 3);
    assert!(engine.unacknowledged().is_empty());
    // All 4 reply drop hooks executed outside the host lock!
    assert_eq!(drop_checks.load(Ordering::SeqCst), 4);
    assert!(engine.begin_close().wait().await.is_clean());
}

#[tokio::test(flavor = "current_thread")]
async fn p0_1_sensitive_vault_blocks_unrestricted_observe_and_qa_and_supports_observe_redacted() {
    let auth = ClaimAuthority::new();
    let token = auth.privileged_token();

    // 1) Unrestricted `.observe(...)` is rejected at startup when sensitive or vault-authorized.
    assert!(matches!(
        Engine::builder(HostFeature::default())
            .external(42, |_| Some(7), NonZeroUsize::new(2).unwrap())
            .sensitive_host_work(|j| j.kind == WorkKind::SecretImport)
            .observe(|_| Ok(()))
            .start(|_, _, _| async { unreachable!() }),
        Err(ActorError::StartFailed)
    ));
    assert!(matches!(
        Engine::builder(HostFeature::default())
            .external(42, |_| Some(7), NonZeroUsize::new(2).unwrap())
            .claim_authority(auth.clone())
            .observe(|_| Ok(()))
            .start(|_, _, _| async { unreachable!() }),
        Err(ActorError::StartFailed)
    ));

    // 2) Dynamic `.classify_host_work(...)` + unrestricted `.observe(...)` fails closed BEFORE
    //    invoking `.observe(...)` if a sensitive job is ever emitted!
    let observer_calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&observer_calls);
    let live_secrets = Arc::new(AtomicUsize::new(0));
    let dynamic_engine = Engine::builder(HostFeature::default())
        .external(42, |_| Some(7), NonZeroUsize::new(2).unwrap())
        .classify_host_work(classify_job)
        .observe(move |_| {
            calls_ref.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .start(|_, _, _| async { unreachable!() })
        .unwrap();
    let err = dynamic_engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::SecretImport,
            true,
            Some(SecretTracker::new(
                "never-observed",
                Arc::clone(&live_secrets),
            )),
            1,
        )))
        .await;
    assert!(err.is_err());
    assert_eq!(observer_calls.load(Ordering::SeqCst), 0);
    drop(dynamic_engine);
    assert_eq!(live_secrets.load(Ordering::SeqCst), 0);

    // 3) `.observe_redacted(...)` works cleanly: raw input is dropped before the callback runs
    //    and sensitive Effect::Run is moved straight into the private vault (exactly 1 live copy).
    let seen_in_redacted = Arc::new(AtomicUsize::new(0));
    let live_in_cb = Arc::clone(&live_secrets);
    let seen_cb = Arc::clone(&seen_in_redacted);
    let redacted_engine = Engine::builder(HostFeature::default())
        .external(42, |_| Some(7), NonZeroUsize::new(4).unwrap())
        .classify_host_work(classify_job)
        .claim_authority(auth)
        .observe_redacted(move |frame| {
            let n = seen_cb.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                assert_eq!(frame.pending.len(), 1);
                assert!(frame.pending[0].sensitive);
                // Input and Effect::Run copies are already gone; ONLY the single vault copy exists!
                assert_eq!(live_in_cb.load(Ordering::SeqCst), 1);
            } else {
                assert!(frame.pending.is_empty());
                assert_eq!(live_in_cb.load(Ordering::SeqCst), 0);
            }
            Ok(())
        })
        .start(|_, _, _| async { unreachable!() })
        .unwrap();
    redacted_engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::SecretImport,
            true,
            Some(SecretTracker::new("vault-only", Arc::clone(&live_secrets))),
            77,
        )))
        .await
        .unwrap();
    assert_eq!(seen_in_redacted.load(Ordering::SeqCst), 1);
    let claimed = redacted_engine.claim(task_ref(1), &token).unwrap();
    drop(claimed);
    assert_eq!(live_secrets.load(Ordering::SeqCst), 0);
    redacted_engine
        .complete_and_acknowledge(
            task_ref(1),
            HostReply {
                code: 77,
                on_drop: None,
            },
        )
        .await
        .unwrap();
    assert!(redacted_engine.begin_close().wait().await.is_clean());
}

#[cfg(feature = "qa")]
#[test]
fn p0_1_qa_recording_rejects_sensitive_vault_in_both_full_and_compact_modes() {
    use rust_state::{QaLimits, QaMode};

    #[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
    struct QaSensitive;
    impl Feature for QaSensitive {
        const SCHEMA: &'static str = "p0-1-qa-sensitive/v1";
        type Intent = String;
        type Reply = ();
        type Work = String;
        type ExpectedReply = ();
        type Fact = ();
        type View = ();
        type Metric = ();
        fn expected(_: &String) {}
        fn accepts(&self, _: TaskId, _: &(), _: &()) -> bool {
            true
        }
        fn view(&self) {}
        fn reduce(&mut self, input: &Input<String, ()>, cx: &mut Context<String, ()>) {
            if let Input::Send(secret) = input {
                cx.run(secret.clone());
            }
        }
    }

    let limits = QaLimits::new(
        NonZeroUsize::new(8).unwrap(),
        NonZeroUsize::new(4096).unwrap(),
    );
    let auth = ClaimAuthority::new();
    for mode in [QaMode::Full, QaMode::Compact] {
        assert!(matches!(
            Engine::builder(QaSensitive)
                .external(1, |_| Some(1), NonZeroUsize::new(2).unwrap())
                .sensitive_host_work(|_| true)
                .record(mode, limits)
                .unwrap()
                .start(|_, _, _| async { unreachable!() }),
            Err(ActorError::StartFailed)
        ));
        assert!(matches!(
            Engine::builder(QaSensitive)
                .external(1, |_| Some(1), NonZeroUsize::new(2).unwrap())
                .claim_authority(auth.clone())
                .record(mode, limits)
                .unwrap()
                .start(|_, _, _| async { unreachable!() }),
            Err(ActorError::StartFailed)
        ));
        assert!(matches!(
            Engine::builder(QaSensitive)
                .external(1, |_| Some(1), NonZeroUsize::new(2).unwrap())
                .classify_host_work(|_| WorkClassification {
                    sensitive: true,
                    ..WorkClassification::default()
                })
                .record(mode, limits)
                .unwrap()
                .start(|_, _, _| async { unreachable!() }),
            Err(ActorError::StartFailed)
        ));
    }
}

#[tokio::test]
async fn p0_2_claim_and_begin_close_linearize_without_stale_drain_counts() {
    for _ in 0..32 {
        let auth = ClaimAuthority::new();
        let token = auth.privileged_token();
        let engine = Arc::new(build_engine(Some(auth), 4));
        engine
            .dispatch(HostIntent::Enqueue(job(
                WorkKind::SecretImport,
                true,
                None,
                1,
            )))
            .await
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let eng_claim = Arc::clone(&engine);
        let b_claim = Arc::clone(&barrier);
        let claim_thread = std::thread::spawn(move || {
            b_claim.wait();
            eng_claim.claim(task_ref(1), &token)
        });

        let eng_close = Arc::clone(&engine);
        let b_close = Arc::clone(&barrier);
        let close_thread = std::thread::spawn(move || {
            b_close.wait();
            eng_close.begin_close()
        });

        let claim_result = claim_thread.join().unwrap();
        let close_handle = close_thread.join().unwrap();
        match claim_result {
            Ok(_claimed) => {
                // Claim linearized BEFORE begin_close: task MUST be CancelRequested and
                // close MUST remain blocked until acknowledge_cancelled!
                assert_eq!(
                    engine.host_work_status(task_ref(1)),
                    Some(HostWorkStatus::CancelRequested)
                );
                let mut wait = Box::pin(close_handle.wait());
                assert!(wait.as_mut().now_or_never().is_none());
                assert!(engine.acknowledge_cancelled(task_ref(1)));
                assert!(wait.await.is_clean());
            }
            Err(ClaimError::Closed) => {
                // begin_close linearized BEFORE claim: no claimed task leaked, close completes.
                assert!(engine.unacknowledged_cancellations().is_empty());
                let report = close_handle.wait().await;
                assert_eq!(report.draining, 0);
                assert_eq!(report.outstanding, 1);
            }
            Err(other) => panic!("unexpected claim error: {other:?}"),
        }
    }
}

#[tokio::test]
async fn p1_1_observe_pending_and_concurrent_updates_are_atomic_and_revision_ordered() {
    let auth = ClaimAuthority::new();
    let token = auth.privileged_token();
    let engine = Arc::new(build_engine(Some(auth), 32));
    for code in 1..=16u32 {
        engine
            .dispatch(HostIntent::Enqueue(job(
                WorkKind::PublicCommand,
                false,
                None,
                code,
            )))
            .await
            .unwrap();
    }

    let barrier = Arc::new(Barrier::new(3));
    let e1 = Arc::clone(&engine);
    let t1 = token.clone();
    let b1 = Arc::clone(&barrier);
    let h1 = std::thread::spawn(move || {
        b1.wait();
        for id in 1..=8u64 {
            let _ = e1.claim(task_ref(id), &t1);
        }
    });

    let e2 = Arc::clone(&engine);
    let t2 = token.clone();
    let b2 = Arc::clone(&barrier);
    let h2 = std::thread::spawn(move || {
        b2.wait();
        for id in 9..=16u64 {
            let _ = e2.claim(task_ref(id), &t2);
        }
    });

    let e3 = Arc::clone(&engine);
    let b3 = Arc::clone(&barrier);
    let h3 = std::thread::spawn(move || {
        b3.wait();
        let mut snaps = Vec::new();
        for _ in 0..8 {
            snaps.push(e3.observe_pending());
        }
        snaps
    });

    h1.join().unwrap();
    h2.join().unwrap();
    let observed = h3.join().unwrap();

    // Every update on the full pending log has strictly ascending revision numbers!
    let mut full = engine.pending_updates_after(0);
    let close = engine.begin_close();
    assert_eq!(
        engine.acknowledge_cancelled_batch(&(1..=16u64).map(task_ref).collect::<Vec<_>>()),
        16
    );
    assert!(close.wait().await.is_clean());

    let mut prev_rev = 0u64;
    let mut prev_cursor = 0u64;
    while let Some(event) = full.next().await {
        match event {
            Event::Item { cursor, value } => {
                assert_eq!(cursor, prev_cursor + 1);
                assert!(
                    value.revision > prev_rev,
                    "out-of-order pending revision: {} after {}",
                    value.revision,
                    prev_rev
                );
                prev_rev = value.revision;
                prev_cursor = cursor;
            }
            Event::Gap { .. } => panic!("unexpected gap with ample log capacity"),
        }
    }

    // Every atomic observe_pending() snapshot's stream starts strictly after snapshot.revision & cursor!
    for (snap, mut stream) in observed {
        if let Some(Event::Item { cursor, value }) = stream.next().await {
            assert_eq!(cursor, snap.cursor + 1);
            assert!(
                value.revision > snap.revision,
                "snapshot cursor lagged revision: snap={snap:?}, next={value:?}"
            );
        }
    }
}

#[tokio::test]
async fn p1_2_acknowledge_cancelled_requires_cancel_requested_and_serializes_with_complete() {
    let auth = ClaimAuthority::new();
    let token = auth.privileged_token();

    // 1) A live uncancelled Claimed task MUST NOT be accepted by acknowledge_cancelled.
    let engine = build_engine(Some(auth.clone()), 4);
    engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::PublicCommand,
            false,
            None,
            1,
        )))
        .await
        .unwrap();
    let _ = engine.claim(task_ref(1), &token).unwrap();
    assert_eq!(
        engine.host_work_status(task_ref(1)),
        Some(HostWorkStatus::Claimed)
    );
    assert!(!engine.acknowledge_cancelled(task_ref(1)));
    assert_eq!(
        engine.host_work_status(task_ref(1)),
        Some(HostWorkStatus::Claimed)
    );
    // Task 1 can still complete normally!
    assert_eq!(
        engine
            .complete_and_acknowledge(
                task_ref(1),
                HostReply {
                    code: 1,
                    on_drop: None,
                },
            )
            .await
            .unwrap()
            .disposition,
        Some(Disposition::Accepted)
    );
    assert!(engine.begin_close().wait().await.is_clean());

    // 2) Concurrent race between complete() and acknowledge_cancelled() after begin_close():
    //    EXACTLY ONE wins; Store and host book never disagree.
    for _ in 0..24 {
        let engine = Arc::new(build_engine(Some(auth.clone()), 2));
        engine
            .dispatch(HostIntent::Enqueue(job(
                WorkKind::PublicCommand,
                false,
                None,
                5,
            )))
            .await
            .unwrap();
        let _ = engine.claim(task_ref(1), &token).unwrap();
        let close = engine.begin_close();

        let barrier = Arc::new(Barrier::new(2));
        let e_ack = Arc::clone(&engine);
        let b_ack = Arc::clone(&barrier);
        let ack_thread = std::thread::spawn(move || {
            b_ack.wait();
            e_ack.acknowledge_cancelled(task_ref(1))
        });

        let e_comp = Arc::clone(&engine);
        let b_comp = Arc::clone(&barrier);
        let comp_task = tokio::spawn(async move {
            b_comp.wait();
            e_comp
                .complete_and_acknowledge(
                    task_ref(1),
                    HostReply {
                        code: 5,
                        on_drop: None,
                    },
                )
                .await
                .unwrap()
        });

        let decision = comp_task.await.unwrap();
        let acked = ack_thread.join().unwrap();
        match (acked, decision.disposition) {
            (true, Some(Disposition::Retired)) => {
                assert!(engine.snapshot().unwrap().view.is_empty());
            }
            (false, Some(Disposition::Accepted)) => {
                assert_eq!(engine.snapshot().unwrap().view, vec![5]);
            }
            other => panic!("Store and Book disagreed on terminal transition: {other:?}"),
        }
        assert!(close.wait().await.is_clean());
    }
}

#[tokio::test]
async fn p1_3_concurrent_claim_and_publish_never_drops_reentrant_work_under_book_lock() {
    let auth = ClaimAuthority::new();
    let token = auth.privileged_token();
    let owner: Arc<OnceLock<Weak<Engine<HostFeature>>>> = Arc::default();
    let drop_calls = Arc::new(AtomicUsize::new(0));
    let engine = Arc::new(build_engine(Some(auth), 8));
    owner.set(Arc::downgrade(&engine)).ok().unwrap();

    for round in 1..=8u32 {
        let weak = Arc::clone(&owner);
        let drops = Arc::clone(&drop_calls);
        let task = task_ref(u64::from(round * 2 - 1));
        let mut first_job = job(WorkKind::PublicCommand, false, None, round);
        first_job.on_drop = Some(Arc::new(move || {
            if let Some(eng) = weak.get().and_then(Weak::upgrade) {
                let _ = eng.disposition(task);
                let _ = eng.pending_meta();
                let _ = eng.unacknowledged();
                drops.fetch_add(1, Ordering::SeqCst);
            }
        }));
        engine
            .dispatch(HostIntent::Enqueue(first_job))
            .await
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let e_claim = Arc::clone(&engine);
        let b_claim = Arc::clone(&barrier);
        let tok = token.clone();
        let claimer = std::thread::spawn(move || {
            b_claim.wait();
            let claimed = e_claim.claim(task, &tok).unwrap();
            drop(claimed);
        });

        let e_pub = Arc::clone(&engine);
        let b_pub = Arc::clone(&barrier);
        let publisher = tokio::spawn(async move {
            b_pub.wait();
            e_pub
                .dispatch(HostIntent::Enqueue(job(
                    WorkKind::PublicCommand,
                    false,
                    None,
                    round + 100,
                )))
                .await
                .unwrap();
        });

        publisher.await.unwrap();
        claimer.join().unwrap();
        // Complete both tasks so capacity resets cleanly.
        engine
            .complete_and_acknowledge(
                task,
                HostReply {
                    code: round,
                    on_drop: None,
                },
            )
            .await
            .unwrap();
        engine
            .complete_and_acknowledge(
                task_ref(u64::from(round * 2)),
                HostReply {
                    code: round + 100,
                    on_drop: None,
                },
            )
            .await
            .unwrap();
    }
    assert_eq!(drop_calls.load(Ordering::SeqCst), 8);
    assert!(engine.begin_close().wait().await.is_clean());
}

#[tokio::test(flavor = "current_thread")]
async fn p1_4_cancelling_close_handle_waiter_does_not_abandon_engine_shutdown() {
    let auth = ClaimAuthority::new();
    let token = auth.privileged_token();
    let engine = build_engine(Some(auth), 2);
    engine
        .dispatch(HostIntent::Enqueue(job(
            WorkKind::PublicCommand,
            false,
            None,
            9,
        )))
        .await
        .unwrap();
    let _ = engine.claim(task_ref(1), &token).unwrap();

    let mut updates = engine.pending_updates();
    let close = engine.begin_close();
    // Poll wait() once to initiate shutdown, then DROP both the wait future and handle!
    {
        let mut abandoned = Box::pin(close.wait());
        assert!(abandoned.as_mut().now_or_never().is_none());
    }
    drop(close);

    // Observe the CancelRequested event from begin_close.
    let _ = updates.next().await.unwrap();
    // Acknowledge cancellation with NO active CloseHandle::wait() waiter!
    assert!(engine.acknowledge_cancelled(task_ref(1)));
    // Consume the CancelledAcknowledged event, then verify the actor closed on its own (EOF)!
    let ack_ev = updates.next().await.unwrap();
    assert!(matches!(
        ack_ev,
        Event::Item { value, .. } if matches!(
            value.events.as_slice(),
            [PendingEvent::Removed { reason: PendingRemoval::CancelledAcknowledged, .. }]
        )
    ));
    assert!(updates.next().await.is_none());
    assert!(engine.begin_close().wait().await.is_clean());
}
