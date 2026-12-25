#![cfg(all(feature = "runtime-recording", feature = "qa"))]

use rust_state::{
    Admission, Bridge, BridgeCausalEvent, BridgeCausalOutcome, CallChoice, CallFeature, CallScope,
    CallStart, Calls, ClaimAuthority, Context, Engine, Feature, Input, ManualClock, Mismatch,
    Operation, OperationContext, OperationStep, QaLimits, QaMode, QaRecorder, RouteTable, Store,
    TaskId, WorkClassification,
    recording::{
        Completion, Continuity, DispatchMeta, EndReason, FlightConfig, FlightError, FlightLog,
        Integrity, OpaqueCorrelation, OperationRecorderSink, Origin, RecordedHub, RecordingPolicy,
        RecordingProfile, ReplayFrameKind, ReplayLimits, ReplayPlayer, ReplaySession, TapeMeta,
        WireTape,
        bundle::{
            AttemptRecord, BundleManifest, CausalDeliveryOutcome, CausalLink, ConsistencyMode,
            GlobalEventEntry, ReplayEnvironment, RsBundle, ScheduledExpectation,
            SessionCursorState, SessionSpan, project_a1_user_timeline, verify_causal_closure,
        },
        run_operation_recorded,
    },
    run_operation_planned,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

// ---------------------------------------------------------------------------
// 1. Cloneable counter/task feature for rich runtime & replay tests
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct CounterState {
    value: i64,
    active_job: Option<TaskId>,
    draining_job: Option<TaskId>,
    last_note: String,
    #[serde(default)]
    offset: usize,
    #[serde(default)]
    items: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum CounterIntent {
    Add(i64),
    StartJob(String),
    DrainJob,
    DrainedJob(TaskId),
    StartHostJob(String),
    Reset,
    SetNote(String),
    AppendItem(String),
    SetOffset(usize),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum CounterReply {
    JobDone(i64),
    InvalidMarker,
    HostDone(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum CounterWork {
    Private(String),
    Host { generation: u64, payload: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum CounterFact {
    Added(i64),
    Completed(i64),
    Reset,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct CounterView {
    value: i64,
    busy: bool,
    last_note: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum CounterMetric {
    ValueChanged(i64),
}

impl Feature for CounterState {
    const SCHEMA: &'static str = "test.counter.v1";
    type Intent = CounterIntent;
    type Reply = CounterReply;
    type Work = CounterWork;
    type Fact = CounterFact;
    type View = CounterView;
    type Metric = CounterMetric;
    type ExpectedReply = u8; // 1 = Private, 2 = Host

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        match work {
            CounterWork::Private(_) => 1,
            CounterWork::Host { .. } => 2,
        }
    }

    fn view(&self) -> Self::View {
        CounterView {
            value: self.value,
            busy: self.active_job.is_some(),
            last_note: self.last_note.clone(),
        }
    }

    fn metrics(
        &self,
        _input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        if step.facts.is_empty() {
            Vec::new()
        } else {
            vec![CounterMetric::ValueChanged(self.value)]
        }
    }

    fn accepts(&self, _id: TaskId, expected: &Self::ExpectedReply, reply: &Self::Reply) -> bool {
        matches!(
            (*expected, reply),
            (1, CounterReply::JobDone(_)) | (2, CounterReply::HostDone(_))
        )
    }

    fn check(&self) -> Result<(), &'static str> {
        if self.offset > self.items.len() {
            return Err("counter.offset");
        }
        Ok(())
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        match input {
            Input::Send(CounterIntent::Add(delta)) => {
                self.value += delta;
                cx.fact(CounterFact::Added(*delta));
            }
            Input::Send(CounterIntent::StartJob(label)) => {
                let id = cx.run_latest(&mut self.active_job, CounterWork::Private(label.clone()));
                self.last_note = format!("job:{id}");
            }
            Input::Send(CounterIntent::DrainJob) => {
                if let Some(id) = self.active_job.take() {
                    cx.drain(id);
                    self.draining_job = Some(id);
                }
            }
            Input::Send(CounterIntent::DrainedJob(id)) => {
                if cx.drained(*id) && self.draining_job == Some(*id) {
                    self.draining_job = None;
                }
            }
            Input::Send(CounterIntent::StartHostJob(secret)) => {
                let id = cx.run(CounterWork::Host {
                    generation: 1,
                    payload: secret.clone(),
                });
                self.active_job = Some(id);
            }
            Input::Send(CounterIntent::Reset) => {
                self.value = 0;
                self.last_note.clear();
                cx.fact(CounterFact::Reset);
            }
            Input::Send(CounterIntent::SetNote(note)) => {
                self.last_note = note.clone();
            }
            Input::Send(CounterIntent::AppendItem(s)) => {
                self.items.push(s.clone());
            }
            Input::Send(CounterIntent::SetOffset(off)) => {
                self.offset = *off;
            }
            Input::Receive {
                id,
                reply: CounterReply::JobDone(v),
            } => {
                if self.active_job == Some(*id) {
                    self.active_job = None;
                }
                self.value += v;
                cx.fact(CounterFact::Completed(*v));
            }
            Input::Receive {
                id,
                reply: CounterReply::HostDone(s),
            } => {
                if self.active_job == Some(*id) {
                    self.active_job = None;
                }
                self.last_note = s.clone();
                cx.fact(CounterFact::Completed(1));
            }
            Input::Receive {
                reply: CounterReply::InvalidMarker,
                ..
            } => {}
        }
    }
}

// ---------------------------------------------------------------------------
// 2. Non-Clone feature for V12 (Intent, Reply, Work, State all non-Clone!)
// ---------------------------------------------------------------------------

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct NonCloneState {
    sum: u64,
    tags: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
enum NonCloneIntent {
    Push(u64, String),
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
enum NonCloneReply {
    Done(u64),
}

#[derive(Debug, PartialEq, Eq)]
struct NonCloneWork(u64);

impl Feature for NonCloneState {
    const SCHEMA: &'static str = "test.non_clone.v1";
    type Intent = NonCloneIntent;
    type Reply = NonCloneReply;
    type Work = NonCloneWork;
    type Fact = u64;
    type View = u64;
    type Metric = u64;
    type ExpectedReply = ();

    fn expected(_: &Self::Work) -> Self::ExpectedReply {}
    fn view(&self) -> Self::View {
        self.sum
    }
    fn accepts(&self, _: TaskId, _: &(), _: &Self::Reply) -> bool {
        true
    }
    fn metrics(
        &self,
        _: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        step.facts.clone()
    }
    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        match input {
            Input::Send(NonCloneIntent::Push(n, tag)) => {
                self.sum += n;
                self.tags.push(tag.clone());
                cx.run(NonCloneWork(*n));
                cx.fact(*n);
            }
            Input::Receive {
                reply: NonCloneReply::Done(n),
                ..
            } => {
                self.sum += n;
                cx.fact(*n);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 3. CallFeature for R04 (Calls retire / revoke / join / recheck)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct FetchCalls {
    in_flight: BTreeMap<String, TaskId>,
    completed: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum FetchIntent {
    Get(String),
    Withdraw(TaskId),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum FetchReply {
    Ok(String, u64),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum FetchFact {
    Join(TaskId),
    Cached(u64),
}

impl Feature for FetchCalls {
    const SCHEMA: &'static str = "test.fetch_calls.v1";
    type Intent = FetchIntent;
    type Reply = FetchReply;
    type Work = String;
    type Fact = FetchFact;
    type View = usize;
    type Metric = ();
    type ExpectedReply = String;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        work.clone()
    }
    fn view(&self) -> Self::View {
        self.completed.len()
    }
    fn accepts(&self, _: TaskId, expected: &String, reply: &FetchReply) -> bool {
        let FetchReply::Ok(key, _) = reply;
        key == expected
    }
    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        rust_state::reduce_call(self, input, cx);
    }
}

impl CallFeature for FetchCalls {
    fn withdrawal(&self, intent: &Self::Intent) -> Option<TaskId> {
        match intent {
            FetchIntent::Withdraw(id) => Some(*id),
            FetchIntent::Get(_) => None,
        }
    }

    fn start(
        &mut self,
        intent: &Self::Intent,
        next: TaskId,
        _at_ms: u64,
    ) -> CallStart<Self::Work, Self::Fact> {
        let FetchIntent::Get(key) = intent else {
            return CallStart::Invalid;
        };
        if let Some(&val) = self.completed.get(key) {
            return CallStart::Decide(FetchFact::Cached(val));
        }
        if let Some(&id) = self.in_flight.get(key) {
            return CallStart::Decide(FetchFact::Join(id));
        }
        self.in_flight.insert(key.clone(), next);
        CallStart::Run(key.clone())
    }

    fn end(&mut self, input: &Input<Self::Intent, Self::Reply>, _at_ms: u64) -> Option<Self::Fact> {
        match input {
            Input::Send(FetchIntent::Withdraw(id)) => {
                self.in_flight.retain(|_, v| *v != *id);
                None
            }
            Input::Receive {
                id,
                reply: FetchReply::Ok(key, val),
            } => {
                self.in_flight.retain(|_, v| *v != *id);
                self.completed.insert(key.clone(), *val);
                None
            }
            Input::Send(FetchIntent::Get(_)) => None,
        }
    }
}

// ---------------------------------------------------------------------------
// 4. Operation for run_operation_planned & run_operation_recorded
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct TwoStepOp {
    version: u64,
    written: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum OpIntent {
    Save(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum OpReply {
    Persisted(u64),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum OpWork {
    Write(String),
}

impl Operation for TwoStepOp {
    const SCHEMA: &'static str = "test.two_step_op.v1";
    type Intent = OpIntent;
    type Reply = OpReply;
    type Work = OpWork;
    type Fact = u64;
    type Metric = ();
    type Output = u64;
    type ExpectedReply = ();

    fn expected(_: &Self::Work) -> Self::ExpectedReply {}
    fn accepts(&self, _: TaskId, _: &(), _: &Self::Reply) -> bool {
        true
    }
    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut OperationContext<Self::Fact>,
    ) -> OperationStep<Self::Work, Self::Output> {
        match input {
            Input::Send(OpIntent::Save(text)) => {
                self.written = Some(text.clone());
                OperationStep::Continue(OpWork::Write(text.clone()))
            }
            Input::Receive {
                reply: OpReply::Persisted(v),
                ..
            } => {
                self.version = *v;
                cx.fact(*v);
                OperationStep::Finish(*v)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests covering R01, R03, R04, R05, R06, R07, R09, R10, R14, R16, R17,
// V03, V05, V06, V11, V12, V14, V15, Bridge causal delivery, and QA v3 parity
// ---------------------------------------------------------------------------

#[test]
fn r01_r3_sensitive_session_rejects_replayable_and_allows_zero_leak_metadata_only() {
    futures_executor::block_on(async {
        let authority = ClaimAuthority::new();
        let secret_token = "SUPER_SECRET_ROUTE_TOKEN_999888";

        // 1. Replayable MUST be hard-rejected when sensitive_host_work / claim_authority is set.
        let rejected = Engine::builder(CounterState::default())
            .external(
                1,
                |w| match w {
                    CounterWork::Host { generation, .. } => Some(*generation),
                    CounterWork::Private(_) => None,
                },
                NonZeroUsize::new(4).unwrap(),
            )
            .sensitive_host_work(|w| matches!(w, CounterWork::Host { .. }))
            .claim_authority(authority.clone())
            .flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::default(),
                10,
            )
            .unwrap()
            .start(|_, _, _| async { Ok(CounterReply::JobDone(0)) });
        assert!(rejected.is_err(), "Replayable must fail on R3 vault engine");

        // 2. Also reject when custom classifier is set (even without vault).
        let rejected_classifier = Engine::builder(CounterState::default())
            .external(
                1,
                |w| match w {
                    CounterWork::Host { generation, .. } => Some(*generation),
                    CounterWork::Private(_) => None,
                },
                NonZeroUsize::new(4).unwrap(),
            )
            .classify_host_work(|_| WorkClassification::default())
            .flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::default(),
                11,
            )
            .unwrap()
            .start(|_, _, _| async { Ok(CounterReply::JobDone(0)) });
        assert!(
            rejected_classifier.is_err(),
            "Replayable must fail with custom classifier"
        );

        // 3. MetadataOnly succeeds and never leaks the secret in any exported metadata or error.
        let engine = Engine::builder(CounterState::default())
            .external(
                1,
                |w| match w {
                    CounterWork::Host { generation, .. } => Some(*generation),
                    CounterWork::Private(_) => None,
                },
                NonZeroUsize::new(4).unwrap(),
            )
            .sensitive_host_work(|w| matches!(w, CounterWork::Host { .. }))
            .claim_authority(authority)
            .metadata_recording(FlightConfig::default(), 12)
            .start(|_, _, _| async { Ok(CounterReply::JobDone(0)) })
            .unwrap();

        let _ = engine
            .dispatch_with_meta(
                CounterIntent::StartHostJob(secret_token.to_owned()),
                DispatchMeta::user().with_action("import_route_feed"),
            )
            .await
            .unwrap();

        // Attempting wire export in MetadataOnly fails cleanly.
        assert!(matches!(
            engine.export_flight_tape(None, TapeMeta::default()).await,
            Err(FlightError::PolicyRejected(_))
        ));

        let meta_events = engine.export_metadata_events().await.unwrap();
        assert_eq!(meta_events.len(), 1);
        assert_eq!(meta_events[0].origin, Origin::User);
        assert_eq!(meta_events[0].action_name, Some("import_route_feed"));
        let serialized = format!("{meta_events:?}");
        assert!(
            !serialized.contains(secret_token),
            "secret leaked into metadata events"
        );
        engine.shutdown().await.unwrap();
    });
}

#[test]
fn r03_r3_host_acknowledge_cancelled_records_task_retired_and_replays_identically() {
    // Part A: Live Engine with ClaimAuthority + MetadataOnly triggers `task_retired` on
    // `acknowledge_cancelled` followed by subsequent dispatch.
    futures_executor::block_on(async {
        let clock = ManualClock::new(10);
        let authority = ClaimAuthority::new();
        let engine = Engine::builder(CounterState::default())
            .clock(clock.clone())
            .external(
                1,
                |w| match w {
                    CounterWork::Host { generation, .. } => Some(*generation),
                    CounterWork::Private(_) => None,
                },
                NonZeroUsize::new(4).unwrap(),
            )
            .claim_authority(authority.clone())
            .metadata_recording(FlightConfig::default(), 21)
            .start(|_, _, _| async { Ok(CounterReply::JobDone(0)) })
            .unwrap();

        let _ = engine
            .dispatch(CounterIntent::StartHostJob("req-1".into()))
            .await
            .unwrap();
        let pending = engine.pending_meta();
        assert_eq!(pending.entries.len(), 1);
        let task_ref = pending.entries[0].task;

        // Claim the host task, initiate graceful close -> CancelRequested, ack cancel.
        let claimed = engine.claim(task_ref, &authority.token()).unwrap();
        assert_eq!(claimed.meta.task, task_ref);
        let close = engine.begin_close();
        assert!(engine.acknowledge_cancelled(task_ref));

        // Cleanup intent drains `retire_in_store` -> records `task_retired` before applying Add(42).
        clock.advance_to(15);
        let _ = engine.cleanup(CounterIntent::Add(42)).await.unwrap();
        let meta_events = engine.export_metadata_events().await.unwrap();
        assert!(
            meta_events.iter().any(|e| e.input_kind == "task_retired"),
            "expected task_retired lifecycle event after acknowledge_cancelled"
        );
        let _report = close.wait().await;
    });

    // Part B: Multiple non-Input TaskRetired events sharing the SAME store_seq addressed by
    // strictly increasing event_index, followed by Stale Receive & valid Send -> replays identically!
    let mut hub = RecordedHub::new(CounterState::default());
    hub.enable_recording(RecordingProfile::Flight, FlightConfig::default(), 22)
        .unwrap();

    let _ = hub.apply(
        Input::Send(CounterIntent::StartHostJob("h1".into())),
        10,
        10,
        &DispatchMeta::user(),
    );
    let _ = hub.apply(
        Input::Send(CounterIntent::StartHostJob("h2".into())),
        12,
        12,
        &DispatchMeta::user(),
    );
    assert_eq!(hub.store().pending().len(), 2);

    // Two consecutive TaskRetired events share store_seq == 2!
    let e3 = hub.retire_task(1, 13).unwrap();
    let e4 = hub.retire_task(2, 14).unwrap();
    assert_eq!(e3, 3);
    assert_eq!(e4, 4);
    assert!(hub.store().pending().is_empty());

    // Subsequent late completion of retired task 1 must be Stale!
    let (late_batch, _) = hub.apply(
        Input::Receive {
            id: 1,
            reply: CounterReply::HostDone("late".into()),
        },
        15,
        15,
        &DispatchMeta::driver_reply(),
    );
    assert_eq!(late_batch.step.admission, Admission::Stale);

    let _ = hub.apply(
        Input::Send(CounterIntent::Add(42)),
        16,
        16,
        &DispatchMeta::user(),
    );

    let bytes = hub
        .export_tape(None, TapeMeta::default())
        .unwrap()
        .to_bytes()
        .unwrap();

    let mut player =
        ReplayPlayer::<CounterState>::from_cloneable(&bytes, ReplayLimits::default()).unwrap();
    assert_eq!(player.summary().integrity, Integrity::Verified);
    assert_eq!(player.summary().continuity, Continuity::Complete);
    assert_eq!(player.len(), 6);
    assert_eq!(
        player.seek(3).unwrap().kind,
        ReplayFrameKind::TaskRetired { task_id: 1 }
    );
    assert_eq!(player.seek(3).unwrap().store_seq, 2);
    assert_eq!(player.seek(3).unwrap().admission, None);
    assert_eq!(
        player.seek(4).unwrap().kind,
        ReplayFrameKind::TaskRetired { task_id: 2 }
    );
    assert_eq!(player.seek(4).unwrap().store_seq, 2);
    assert_eq!(player.seek(4).unwrap().pending_count, 0);
    assert_eq!(player.seek(5).unwrap().admission, Some(Admission::Stale));
    assert_eq!(player.seek(6).unwrap().view.value, 42);
    assert!(player.current_store().pending().is_empty());
}

#[test]
fn r04_calls_lifecycle_records_and_replays_retire_and_revoke() {
    futures_executor::block_on(async {
        let mut calls: Calls<FetchCalls, u64> = Calls::new(FetchCalls::default());
        calls
            .enable_flight_recording(RecordingProfile::Flight, FlightConfig::default(), 40)
            .unwrap();

        let mut run = |_: &FetchCalls, _: String| async { 99u64 };
        let mut report = Some(|_: rust_state::Completion<'_, u64>| {});
        let ticket1 = calls
            .call_scoped(
                CallScope::new(1, 1),
                FetchIntent::Get("k1".into()),
                |fact| match fact {
                    FetchFact::Join(id) => CallChoice::<u64, ()>::Join(id),
                    FetchFact::Cached(v) => CallChoice::Skip(v),
                },
                &mut run,
                &mut report,
            )
            .unwrap();
        let id1 = ticket1.id().unwrap();

        // Start a second job in scope (2, 1), then revoke scope 1.
        let mut run2 = |_: &FetchCalls, _: String| async { 77u64 };
        let mut report2 = Some(|_: rust_state::Completion<'_, u64>| {});
        let ticket2 = calls
            .call_scoped(
                CallScope::new(2, 1),
                FetchIntent::Get("k2".into()),
                |fact| match fact {
                    FetchFact::Join(id) => CallChoice::<u64, ()>::Join(id),
                    FetchFact::Cached(v) => CallChoice::Skip(v),
                },
                &mut run2,
                &mut report2,
            )
            .unwrap();
        let _id2 = ticket2.id().unwrap();

        let revoked = calls.revoke_source(1, &FetchIntent::Withdraw).unwrap();
        assert_eq!(revoked.revoked_tasks, vec![id1]);
        revoked.finish();

        // Retire permanently -> records TasksRetired + SessionEnded.
        let _ = calls.retire();
        drop(ticket1);
        drop(ticket2);

        let tape = calls.export_flight_tape(None, TapeMeta::default()).unwrap();
        let bytes = tape.to_bytes().unwrap();

        let player =
            ReplayPlayer::<FetchCalls>::from_cloneable(&bytes, ReplayLimits::default()).unwrap();
        assert_eq!(player.summary().integrity, Integrity::Verified);
        assert!(
            player
                .timeline_markers()
                .iter()
                .any(|m| matches!(m.kind, ReplayFrameKind::TasksRetired))
        );
        assert!(
            player
                .timeline_markers()
                .iter()
                .any(|m| matches!(m.kind, ReplayFrameKind::SessionEnded { .. }))
        );
        assert!(player.current_store().pending().is_empty());
    });
}

#[test]
fn r05_v06_backward_clock_and_all_rejections_preserved_in_flight_replay() {
    let mut hub = RecordedHub::new(CounterState::default());
    hub.enable_recording(RecordingProfile::Flight, FlightConfig::default(), 50)
        .unwrap();

    // Step 1: t=100 Applied (StartJob -> task 1)
    let (b1, _) = hub.apply(
        Input::Send(CounterIntent::StartJob("a".into())),
        100,
        100,
        &DispatchMeta::user().with_action("start"),
    );
    assert_eq!(b1.step.admission, Admission::Applied);

    // Step 2: t=90 -> TimeWentBack!
    let (b2, _) = hub.apply(
        Input::Send(CounterIntent::Add(10)),
        90,
        101,
        &DispatchMeta::user(),
    );
    assert_eq!(b2.step.admission, Admission::TimeWentBack);

    // Step 3: t=105 UnknownTask (task 99)
    let (b3, _) = hub.apply(
        Input::Receive {
            id: 99,
            reply: CounterReply::JobDone(1),
        },
        105,
        105,
        &DispatchMeta::driver_reply(),
    );
    assert_eq!(b3.step.admission, Admission::UnknownTask);

    // Step 4: t=105 InvalidReply on active task 1
    let (b4, _) = hub.apply(
        Input::Receive {
            id: 1,
            reply: CounterReply::InvalidMarker,
        },
        105,
        106,
        &DispatchMeta::driver_reply(),
    );
    assert_eq!(b4.step.admission, Admission::InvalidReply);

    // Step 5: t=105 Valid completion of task 1
    let (b5, _) = hub.apply(
        Input::Receive {
            id: 1,
            reply: CounterReply::JobDone(7),
        },
        105,
        107,
        &DispatchMeta::driver_reply(),
    );
    assert_eq!(b5.step.admission, Admission::Applied);

    // Step 6: t=110 Stale duplicate completion of task 1
    let (b6, _) = hub.apply(
        Input::Receive {
            id: 1,
            reply: CounterReply::JobDone(99),
        },
        110,
        110,
        &DispatchMeta::driver_reply(),
    );
    assert_eq!(b6.step.admission, Admission::Stale);

    let bytes = hub
        .export_tape(None, TapeMeta::default())
        .unwrap()
        .to_bytes()
        .unwrap();

    let mut player =
        ReplayPlayer::<CounterState>::from_cloneable(&bytes, ReplayLimits::default()).unwrap();
    assert_eq!(player.summary().integrity, Integrity::Verified);
    assert_eq!(player.len(), 6);

    let f2 = player.seek(2).unwrap();
    assert_eq!(f2.admission, Some(Admission::TimeWentBack));
    assert_eq!(f2.input_time_ms, Some(90));
    assert_eq!(f2.store_time_ms, 100);

    assert_eq!(
        player.seek(3).unwrap().admission,
        Some(Admission::UnknownTask)
    );
    assert_eq!(
        player.seek(4).unwrap().admission,
        Some(Admission::InvalidReply)
    );
    assert_eq!(player.seek(5).unwrap().admission, Some(Admission::Applied));
    assert_eq!(player.seek(5).unwrap().view.value, 7);
    assert_eq!(player.seek(6).unwrap().admission, Some(Admission::Stale));
}

#[test]
fn r06_qa_strict_pinpoints_intermediate_view_and_fact_divergence_even_when_terminal_matches() {
    // Record a 3-step sequence where step 2 adds 10 and step 3 resets to 0 (so final state is 0).
    let mut hub = RecordedHub::new(CounterState::default());
    hub.enable_metrics(true);
    hub.enable_strict_recording(FlightConfig::default(), 60)
        .unwrap();

    let _ = hub.apply(
        Input::Send(CounterIntent::Add(5)),
        1,
        1,
        &DispatchMeta::user(),
    );
    let _ = hub.apply(
        Input::Send(CounterIntent::Add(10)),
        2,
        2,
        &DispatchMeta::user(),
    );
    let _ = hub.apply(
        Input::Send(CounterIntent::Reset),
        3,
        3,
        &DispatchMeta::user(),
    );

    let mut tape = hub.export_tape(None, TapeMeta::default()).unwrap();
    let ok = ReplaySession::<CounterState>::verify_strict(&tape, &ReplayLimits::default(), None)
        .unwrap();
    assert_eq!(ok.summary.integrity, Integrity::Verified);

    // Corrupt ONLY step 2's view_hash in the compressed witness block -> must catch Mismatch::View(2)!
    let raw_w =
        miniz_oxide::inflate::decompress_to_vec_with_limit(&tape.witnesses_compressed, 1024 * 1024)
            .unwrap();
    let mut witnesses: Vec<rust_state::recording::StepWitness> =
        ciborium::de::from_reader(raw_w.as_slice()).unwrap();
    assert_eq!(witnesses.len(), 3);
    witnesses[1].view_hash[0] ^= 0xff;
    let mut reencoded = Vec::new();
    ciborium::ser::into_writer(&witnesses, &mut reencoded).unwrap();
    let compressed = miniz_oxide::deflate::compress_to_vec(&reencoded, 1);
    tape.header.witnesses_uncompressed_len = reencoded.len() as u32;
    tape.header.witnesses_compressed_len = compressed.len() as u32;
    tape.witnesses_compressed = Arc::from(compressed);

    let res = ReplaySession::<CounterState>::verify_strict(&tape, &ReplayLimits::default(), None)
        .unwrap();
    match res.summary.integrity {
        Integrity::Mismatch(div) => {
            assert_eq!(div.mismatch, Mismatch::View(2));
        }
        other => panic!("expected Mismatch::View(2), got {other:?}"),
    }

    // Now corrupt step 1's facts_hash -> must catch Mismatch::Facts(1)!
    witnesses[1].view_hash[0] ^= 0xff;
    witnesses[0].facts_hash[0] ^= 0xaa;
    reencoded.clear();
    ciborium::ser::into_writer(&witnesses, &mut reencoded).unwrap();
    let compressed = miniz_oxide::deflate::compress_to_vec(&reencoded, 1);
    tape.header.witnesses_uncompressed_len = reencoded.len() as u32;
    tape.header.witnesses_compressed_len = compressed.len() as u32;
    tape.witnesses_compressed = Arc::from(compressed);

    let res2 = ReplaySession::<CounterState>::verify_strict(&tape, &ReplayLimits::default(), None)
        .unwrap();
    match res2.summary.integrity {
        Integrity::Mismatch(div) => {
            assert_eq!(div.mismatch, Mismatch::Facts(1));
        }
        other => panic!("expected Mismatch::Facts(1), got {other:?}"),
    }
}

#[test]
fn r07_v05_non_empty_active_and_draining_anchor_plus_empty_window() {
    let mut hub = RecordedHub::new(CounterState::default());
    hub.enable_recording(RecordingProfile::Flight, FlightConfig::default(), 70)
        .unwrap();

    // Start job 1 -> drain it (draining = {1}), then start job 2 (active = {2}, draining = {1}).
    let _ = hub.apply(
        Input::Send(CounterIntent::StartJob("j1".into())),
        1,
        1,
        &DispatchMeta::user(),
    );
    let _ = hub.apply(
        Input::Send(CounterIntent::DrainJob),
        2,
        2,
        &DispatchMeta::user(),
    );
    let _ = hub.apply(
        Input::Send(CounterIntent::StartJob("j2".into())),
        3,
        3,
        &DispatchMeta::user(),
    );
    assert_eq!(hub.store().pending().len(), 1);
    assert_eq!(hub.store().draining().len(), 1);

    // Mark checkpoint anchor right here while BOTH active and draining are non-empty!
    let anchor = hub.mark_checkpoint().unwrap();

    // Empty export immediately at anchor (N == 0) is valid!
    let empty_bytes = hub
        .export_tape(Some(anchor), TapeMeta::default())
        .unwrap()
        .to_bytes()
        .unwrap();
    let empty_player =
        ReplayPlayer::<CounterState>::from_cloneable(&empty_bytes, ReplayLimits::default())
            .unwrap();
    assert_eq!(empty_player.len(), 0);
    assert_eq!(empty_player.summary().integrity, Integrity::Verified);
    assert_eq!(empty_player.current_frame().cursor, 0);
    assert_eq!(empty_player.current_frame().pending_count, 1);
    assert_eq!(empty_player.current_frame().draining_count, 1);

    // Continue executing from anchor: finish job 2 and ack drain of job 1.
    let _ = hub.apply(
        Input::Receive {
            id: 2,
            reply: CounterReply::JobDone(55),
        },
        4,
        4,
        &DispatchMeta::driver_reply(),
    );
    let _ = hub.apply(
        Input::Send(CounterIntent::DrainedJob(1)),
        5,
        5,
        &DispatchMeta::lifecycle(),
    );

    let anchored_bytes = hub
        .export_tape(Some(anchor), TapeMeta::default())
        .unwrap()
        .to_bytes()
        .unwrap();
    let mut player =
        ReplayPlayer::<CounterState>::from_cloneable(&anchored_bytes, ReplayLimits::default())
            .unwrap();
    assert_eq!(player.summary().integrity, Integrity::Verified);
    assert_eq!(player.summary().completion, Completion::Idle);
    assert_eq!(player.len(), 2);
    assert_eq!(player.seek(2).unwrap().view.value, 55);
    assert_eq!(player.current_store().pending().len(), 0);
    assert_eq!(player.current_store().draining().len(), 0);
}

#[test]
fn r09_r10_v14_budget_rollover_truncation_and_untrusted_wire_defenses() {
    // Part A: Rolling window eviction advances start_checkpoint & preserves Verified integrity!
    let cfg = FlightConfig {
        page_bytes: 256,
        max_frame_bytes: 2048,
        max_session_bytes: 1200,
        max_retained_uncompressed_bytes: 64 * 1024,
        max_retained_events: 1000,
        max_anchors: 4,
        compression_level: 1,
        global_sequence: None,
    };
    let mut hub = RecordedHub::new(CounterState::default());
    hub.enable_recording(RecordingProfile::Flight, cfg, 90)
        .unwrap();
    let early_anchor = hub.mark_checkpoint().unwrap();

    for i in 1..=80 {
        let _ = hub.apply(
            Input::Send(CounterIntent::SetNote(format!("payload-{i:04}-abcdefghij"))),
            i,
            i,
            &DispatchMeta::user(),
        );
    }
    let stats = hub.recording_stats().unwrap();
    assert!(stats.evicted_prefix_events > 0, "expected rolling eviction");
    // Early anchor must report AnchorEvicted!
    assert!(matches!(
        hub.export_tape(Some(early_anchor), TapeMeta::default()),
        Err(FlightError::AnchorEvicted(_))
    ));

    let rolled_bytes = hub
        .export_tape(None, TapeMeta::default())
        .unwrap()
        .to_bytes()
        .unwrap();
    let rolled_player =
        ReplayPlayer::<CounterState>::from_cloneable(&rolled_bytes, ReplayLimits::default())
            .unwrap();
    assert_eq!(rolled_player.summary().integrity, Integrity::Verified);
    assert!(matches!(
        rolled_player.summary().continuity,
        Continuity::PrefixEvicted { evicted_events } if evicted_events > 0
    ));
    assert_eq!(
        rolled_player.into_final_state().unwrap().last_note,
        "payload-0080-abcdefghij"
    );

    // Part B: Oversized frame triggers rollback -> Continuity::Truncated & no end_state_hash!
    let tight_cfg = FlightConfig {
        page_bytes: 4096,
        max_frame_bytes: 128,
        max_session_bytes: 64 * 1024,
        max_retained_uncompressed_bytes: 256 * 1024,
        max_retained_events: 1000,
        max_anchors: 4,
        compression_level: 1,
        global_sequence: None,
    };
    let mut trunc_hub = RecordedHub::new(CounterState::default());
    trunc_hub
        .enable_recording(RecordingProfile::Flight, tight_cfg, 91)
        .unwrap();
    let _ = trunc_hub.apply(
        Input::Send(CounterIntent::Add(1)),
        1,
        1,
        &DispatchMeta::user(),
    );
    let _ = trunc_hub.apply(
        Input::Send(CounterIntent::SetNote("x".repeat(500))),
        2,
        2,
        &DispatchMeta::user(),
    );
    // Subsequent events MUST NOT forge continuity across the gap!
    let _ = trunc_hub.apply(
        Input::Send(CounterIntent::Add(2)),
        3,
        3,
        &DispatchMeta::user(),
    );

    let trunc_tape = trunc_hub.export_tape(None, TapeMeta::default()).unwrap();
    assert_eq!(trunc_tape.header.continuity, Continuity::Truncated);
    assert!(trunc_tape.header.end_state_hash.is_none());
    assert_eq!(trunc_tape.header.event_count, 1);

    let trunc_bytes = trunc_tape.to_bytes().unwrap();
    let trunc_player =
        ReplayPlayer::<CounterState>::from_cloneable(&trunc_bytes, ReplayLimits::default())
            .unwrap();
    assert_eq!(trunc_player.summary().continuity, Continuity::Truncated);
    assert_eq!(trunc_player.summary().integrity, Integrity::MissingWitness);

    // Part C: Untrusted wire tampering defenses (bad header CRC, payload CRC, trailing bytes, truncated, zip bomb).
    let mut bad_header = rolled_bytes.clone();
    bad_header[20] ^= 0x01;
    assert!(matches!(
        WireTape::from_bytes(&bad_header, &ReplayLimits::default()),
        Err(FlightError::ChecksumMismatch("header_crc32"))
    ));

    let mut bad_payload = rolled_bytes.clone();
    let len = bad_payload.len();
    bad_payload[len - 10] ^= 0x01;
    assert!(matches!(
        WireTape::from_bytes(&bad_payload, &ReplayLimits::default()),
        Err(FlightError::ChecksumMismatch("payload_crc32"))
    ));

    let mut trailing = rolled_bytes.clone();
    trailing.push(0xAA);
    assert!(WireTape::from_bytes(&trailing, &ReplayLimits::default()).is_err());

    let truncated = &rolled_bytes[..rolled_bytes.len() / 2];
    assert!(WireTape::from_bytes(truncated, &ReplayLimits::default()).is_err());

    let tiny_limits = ReplayLimits {
        max_uncompressed_bytes: 32,
        ..ReplayLimits::default()
    };
    assert!(matches!(
        WireTape::from_bytes(&rolled_bytes, &tiny_limits),
        Err(FlightError::BudgetExceeded(_))
    ));

    // Part D: Custom state executability validator fails closed IMMEDIATELY (before projections/player creation).
    let mut bad_offset_hub = RecordedHub::new(CounterState::default());
    bad_offset_hub
        .enable_recording(RecordingProfile::Flight, FlightConfig::default(), 92)
        .unwrap();
    let _ = bad_offset_hub.apply(
        Input::Send(CounterIntent::SetOffset(5)),
        1,
        1,
        &DispatchMeta::user(),
    );
    let bad_off_bytes = bad_offset_hub
        .export_tape(None, TapeMeta::default())
        .unwrap()
        .to_bytes()
        .unwrap();
    let bad_off_res = ReplayPlayer::<CounterState>::from_cloneable_with_validator(
        &bad_off_bytes,
        ReplayLimits::default(),
        Some(|s| {
            if s.offset > s.items.len() {
                Err("custom.offset_oob")
            } else {
                Ok(())
            }
        }),
    );
    assert!(matches!(bad_off_res, Err(FlightError::Divergence(_))));
}

#[test]
fn r14_invalid_reply_followed_by_driver_failure_recovery_replays_both_attempts() {
    futures_executor::block_on(async {
        let engine = Engine::builder(CounterState::default())
            .on_driver_failure(|_fault, _expected| CounterReply::JobDone(77))
            .flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::default(),
                140,
            )
            .unwrap()
            .start(|_id, _work, _cancel| async { Ok(CounterReply::InvalidMarker) })
            .unwrap();

        let _ = engine
            .dispatch(CounterIntent::StartJob("recover".into()))
            .await
            .unwrap();

        // Wait until recovery settles value == 77.
        let mut updates = engine.updates();
        use futures_util::StreamExt;
        while let Some(Ok(pub_view)) = updates.next().await {
            if pub_view.view.value == 77 {
                break;
            }
        }

        let bytes = engine
            .export_flight_tape(None, TapeMeta::default())
            .await
            .unwrap()
            .to_bytes()
            .unwrap();
        engine.shutdown().await.unwrap();

        let mut player =
            ReplayPlayer::<CounterState>::from_cloneable(&bytes, ReplayLimits::default()).unwrap();
        assert_eq!(player.summary().integrity, Integrity::Verified);
        assert_eq!(player.len(), 3); // Send(StartJob), Receive(InvalidMarker -> InvalidReply), Receive(JobDone(77) -> Applied)
        assert_eq!(
            player.seek(2).unwrap().admission,
            Some(Admission::InvalidReply)
        );
        assert_eq!(player.seek(3).unwrap().admission, Some(Admission::Applied));
        assert_eq!(player.seek(3).unwrap().view.value, 77);
    });
}

#[test]
fn v03_v11_random_seek_and_exact_checkpoint_hit_100_percent_identical_to_uncached_reference() {
    let mut hub = RecordedHub::new(CounterState::default());
    hub.enable_metrics(true);
    hub.enable_recording(RecordingProfile::Flight, FlightConfig::default(), 300)
        .unwrap();

    for i in 1u64..=45 {
        let intent = match i % 5 {
            0 => CounterIntent::Reset,
            1 => CounterIntent::StartJob(format!("job-{i}")),
            2 => CounterIntent::Add(i as i64),
            3 => CounterIntent::SetNote(format!("note-{i}")),
            _ => CounterIntent::AppendItem(format!("item-{i}")),
        };
        let _ = hub.apply(
            Input::Send(intent),
            i * 10,
            i * 10,
            &DispatchMeta::user().with_action("step"),
        );
        if i % 5 == 1 {
            // Complete active job if any
            if let Some(&tid) = hub.store().pending().iter().next() {
                let _ = hub.apply(
                    Input::Receive {
                        id: tid,
                        reply: CounterReply::JobDone(3),
                    },
                    i * 10 + 5,
                    i * 10 + 5,
                    &DispatchMeta::driver_reply(),
                );
            }
        }
    }

    let bytes = hub
        .export_tape(None, TapeMeta::default())
        .unwrap()
        .to_bytes()
        .unwrap();

    let limits = ReplayLimits {
        checkpoint_stride: 4,
        max_cached_checkpoints: 8,
        ..ReplayLimits::default()
    };
    let mut reference = ReplayPlayer::<CounterState>::from_encoded(&bytes, limits).unwrap();
    let mut cached = ReplayPlayer::<CounterState>::from_cloneable(&bytes, limits).unwrap();
    assert!(cached.cached_checkpoints() > 1);
    assert_eq!(reference.summary(), cached.summary());
    assert_eq!(reference.current_frame(), cached.current_frame());

    // Deterministic LCG covering 0, N, every cached checkpoint k, k-1, k+1, plus random jumps.
    let n = reference.len();
    let mut targets: Vec<usize> = vec![0, n, 4, 3, 5, 8, 7, 9, 12, 16, 0, n, 1];
    let mut seed: u64 = 0xDEAD_BEEF_CAFE_BABE;
    for _ in 0..140 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        targets.push((seed as usize) % (n + 1));
    }

    for target in targets {
        let f_ref = reference.seek(target).unwrap().clone();
        let f_cached = cached.seek(target).unwrap().clone();
        assert_eq!(
            f_ref, f_cached,
            "ReplayFrame mismatch at target cursor {target}"
        );
        assert_eq!(
            reference.current_store().state(),
            cached.current_store().state()
        );
    }

    // Verify step_forward and step_backward parity.
    for _ in 0..10 {
        assert_eq!(
            reference.step_forward().unwrap(),
            cached.step_forward().unwrap()
        );
    }
    for _ in 0..10 {
        assert_eq!(
            reference.step_backward().unwrap(),
            cached.step_backward().unwrap()
        );
    }
}

#[test]
fn v12_non_clone_feature_records_and_replays_via_from_encoded() {
    let mut store = Store::new(NonCloneState::default());
    let mut log = FlightLog::new_flight(&store, FlightConfig::default(), 1200).unwrap();

    let pre1 = store.time_ms();
    let input1 = Input::Send(NonCloneIntent::Push(10, "alpha".into()));
    let step1 = store.step_at(10, &input1);
    let view1 = store.state().view();
    log.record_input(
        &store,
        pre1,
        10,
        10,
        &input1,
        &step1,
        &view1,
        &DispatchMeta::user(),
    );

    let pre2 = store.time_ms();
    let input2 = Input::Receive {
        id: 1,
        reply: NonCloneReply::Done(5),
    };
    let step2 = store.step_at(20, &input2);
    let view2 = store.state().view();
    log.record_input(
        &store,
        pre2,
        20,
        20,
        &input2,
        &step2,
        &view2,
        &DispatchMeta::driver_reply(),
    );

    let bytes = log
        .export_tape(&store, None, TapeMeta::default())
        .unwrap()
        .to_bytes()
        .unwrap();

    let mut player =
        ReplayPlayer::<NonCloneState>::from_encoded(&bytes, ReplayLimits::default()).unwrap();
    assert_eq!(player.summary().integrity, Integrity::Verified);
    assert_eq!(player.seek(2).unwrap().view, 15);
    assert_eq!(player.step_backward().unwrap().view, 10);
    assert_eq!(player.step_backward().unwrap().view, 0);
    assert_eq!(player.seek(2).unwrap().projected_metrics, vec![5]);
}

#[test]
fn run_operation_planned_and_recorded_archive_on_completion_and_drop() {
    futures_executor::block_on(async {
        // 1. Direct run_operation_planned returns terminal domain state & io.
        let (out, op_state, io) = run_operation_planned(
            TwoStepOp::default(),
            OpIntent::Save("hello".into()),
            "io-handle",
            |op, work| (op.written.clone().unwrap(), work),
            |io, (planned_text, _work)| async move {
                assert_eq!(planned_text, "hello");
                Ok::<_, &'static str>((io, OpReply::Persisted(42)))
            },
            |_, _| Ok((100, None::<()>)),
            |_, _| Ok(()),
            |_, _, _| Ok(()),
        )
        .await
        .unwrap();
        assert_eq!(out, 42);
        assert_eq!(op_state.version, 42);
        assert_eq!(io, "io-handle");

        // 2. run_operation_recorded archives verified RST4 on completion.
        let sink = OperationRecorderSink::<TwoStepOp>::new(
            RecordingProfile::Flight,
            FlightConfig::default(),
            801,
            TapeMeta::default(),
        )
        .unwrap();
        let (out2, op2, _) = run_operation_recorded(
            TwoStepOp::default(),
            OpIntent::Save("world".into()),
            (),
            sink.clone(),
            DispatchMeta::user().with_action("save_draft"),
            |_, work| work,
            |io, _| async move { Ok::<_, &'static str>((io, OpReply::Persisted(7))) },
            |_, _| Ok((200, None::<()>)),
            |_, _| Ok(()),
            |_, _, _| Ok(()),
        )
        .await
        .unwrap();
        assert_eq!(out2, 7);
        assert_eq!(op2.version, 7);

        let archived = sink.drain();
        assert_eq!(archived.len(), 1);
        let bytes = archived[0].as_ref().unwrap().to_bytes().unwrap();
        let player = ReplayPlayer::<rust_state::Serial<TwoStepOp>>::from_cloneable(
            &bytes,
            ReplayLimits::default(),
        )
        .unwrap();
        assert_eq!(player.summary().integrity, Integrity::Verified);
        assert_eq!(
            player.summary().completion,
            Completion::Ended(EndReason::GracefulClose)
        );

        // 3. Dropping an in-flight recorded operation future archives with EndReason::Cancelled.
        let cancel_sink = OperationRecorderSink::<TwoStepOp>::new(
            RecordingProfile::Flight,
            FlightConfig::default(),
            802,
            TapeMeta::default(),
        )
        .unwrap();
        {
            let fut = run_operation_recorded(
                TwoStepOp::default(),
                OpIntent::Save("will-cancel".into()),
                (),
                cancel_sink.clone(),
                DispatchMeta::user(),
                |_, work| work,
                |_, _| std::future::pending::<Result<((), OpReply), &'static str>>(),
                |_, _| Ok((300, None::<()>)),
                |_, _| Ok(()),
                |_, _, _| Ok(()),
            );
            let mut pinned = Box::pin(fut);
            let waker = futures_util::task::noop_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(pinned.as_mut().poll(&mut cx).is_pending());
            // Drop `pinned` before completion -> OpArchiveGuard archives tape!
        }
        let cancelled = cancel_sink.drain();
        assert_eq!(cancelled.len(), 1);
        let c_bytes = cancelled[0].as_ref().unwrap().to_bytes().unwrap();
        let c_player = ReplayPlayer::<rust_state::Serial<TwoStepOp>>::from_cloneable(
            &c_bytes,
            ReplayLimits::default(),
        )
        .unwrap();
        assert_eq!(c_player.summary().integrity, Integrity::Verified);
        assert_eq!(
            c_player.summary().completion,
            Completion::Ended(EndReason::Cancelled)
        );
    });
}

#[test]
fn differential_parity_with_legacy_qa_v3_and_smaller_wire_size() {
    let limits = QaLimits::new(
        NonZeroUsize::new(128).unwrap(),
        NonZeroUsize::new(1024 * 1024).unwrap(),
    );
    let mut qa_compact = QaRecorder::new(CounterState::default(), QaMode::Compact, limits).unwrap();
    let mut qa_full = QaRecorder::new(CounterState::default(), QaMode::Full, limits).unwrap();
    let mut hub_flight = RecordedHub::new(CounterState::default());
    hub_flight
        .enable_recording(RecordingProfile::Flight, FlightConfig::default(), 998)
        .unwrap();
    let mut hub_strict = RecordedHub::new(CounterState::default());
    hub_strict.enable_metrics(true);
    hub_strict
        .enable_strict_recording(FlightConfig::default(), 999)
        .unwrap();

    for i in 1..=30 {
        let input = Input::Send(CounterIntent::SetNote(format!("message-content-{i}")));
        let _ = qa_compact.dispatch_at(i * 10, input.clone()).unwrap();
        let _ = qa_full.dispatch_at(i * 10, input.clone()).unwrap();
        let _ = hub_flight.apply(input.clone(), i * 10, i * 10, &DispatchMeta::user());
        let _ = hub_strict.apply(input, i * 10, i * 10, &DispatchMeta::user());
    }

    let qa_compact_tape = qa_compact.finish().unwrap();
    let qa_full_tape = qa_full.finish().unwrap();
    let qa_compact_bytes = qa_compact_tape.to_bytes();
    let qa_full_bytes = qa_full_tape.to_bytes();
    let qa_final = qa_compact_tape.replay().unwrap();

    let v4_flight_tape = hub_flight.export_tape(None, TapeMeta::default()).unwrap();
    let v4_flight_bytes = v4_flight_tape.to_bytes().unwrap();
    let v4_flight_ver =
        ReplaySession::<CounterState>::verify(&v4_flight_tape, &ReplayLimits::default(), None)
            .unwrap();
    assert_eq!(v4_flight_ver.summary.integrity, Integrity::Verified);
    assert_eq!(v4_flight_ver.final_store.into_state(), qa_final);

    let v4_strict_tape = hub_strict.export_tape(None, TapeMeta::default()).unwrap();
    let v4_strict_bytes = v4_strict_tape.to_bytes().unwrap();
    let v4_strict_ver = ReplaySession::<CounterState>::verify_strict(
        &v4_strict_tape,
        &ReplayLimits::default(),
        None,
    )
    .unwrap();
    assert_eq!(v4_strict_ver.summary.integrity, Integrity::Verified);
    assert_eq!(v4_strict_ver.final_store.into_state(), qa_final);

    assert!(
        v4_flight_bytes.len() < qa_compact_bytes.len(),
        "expected v4 Flight ({}) smaller than qa v3 Compact ({})",
        v4_flight_bytes.len(),
        qa_compact_bytes.len()
    );
    assert!(
        v4_strict_bytes.len() < qa_full_bytes.len(),
        "expected v4 QaStrict ({}) smaller than qa v3 Full ({})",
        v4_strict_bytes.len(),
        qa_full_bytes.len()
    );
}

#[test]
fn bridge_in_situ_causal_hook_does_not_double_evaluate_and_bundle_m1_m2_a1_l2() {
    futures_executor::block_on(async {
        let global_seq = Arc::new(AtomicU64::new(0));
        let src = Engine::builder(CounterState::default())
            .events(NonZeroUsize::new(16).unwrap())
            .flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::default().with_global_sequence(Arc::clone(&global_seq)),
                1,
            )
            .unwrap()
            .start(|_, _, _| async { Ok(CounterReply::JobDone(0)) })
            .unwrap();
        let dst = Engine::builder(CounterState::default())
            .flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::default().with_global_sequence(Arc::clone(&global_seq)),
                2,
            )
            .unwrap()
            .start(|_, _, _| async { Ok(CounterReply::JobDone(0)) })
            .unwrap();

        let route_eval_count = Arc::new(AtomicU64::new(0));
        let route_eval_clone = Arc::clone(&route_eval_count);
        let causal_events: Arc<Mutex<Vec<BridgeCausalEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let causal_clone = Arc::clone(&causal_events);

        let table = RouteTable::new().route("forward_add", move |fact: &CounterFact| {
            route_eval_clone.fetch_add(1, Ordering::Relaxed);
            match fact {
                CounterFact::Added(n) => Some(CounterIntent::Add(*n)),
                _ => None,
            }
        });

        let bridge = Bridge::from_engine(&src, 0)
            .unwrap()
            .route_table_to(dst.inbox(), table)
            .on_causal_delivery(move |ev| {
                causal_clone.lock().unwrap().push(ev);
            })
            .start();

        let _ = src
            .dispatch_with_meta(
                CounterIntent::Add(11),
                DispatchMeta::user().with_action("user_add"),
            )
            .await
            .unwrap();

        let mut dst_updates = dst.updates();
        use futures_util::StreamExt;
        while let Some(Ok(v)) = dst_updates.next().await {
            if v.view.value == 11 {
                break;
            }
        }

        // Export tapes BEFORE shutting down, then close `src` so the bridge drains cleanly to EOF!
        let t1 = src
            .export_flight_tape(None, TapeMeta::default())
            .await
            .unwrap();
        let t2 = dst
            .export_flight_tape(None, TapeMeta::default())
            .await
            .unwrap();
        src.shutdown().await.unwrap();
        let report = bridge.wait().await;
        assert_eq!(report.delivered, 1);
        dst.shutdown().await.unwrap();

        // Route MUST have been evaluated strictly ONCE (never re-evaluated for causal tracing!).
        assert_eq!(route_eval_count.load(Ordering::Relaxed), 1);
        let edges = causal_events.lock().unwrap().clone();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].rule, "forward_add");
        assert_eq!(edges[0].outcome, BridgeCausalOutcome::Applied);

        let mut tapes = BTreeMap::new();
        tapes.insert(1, t1.to_bytes().unwrap());
        tapes.insert(2, t2.to_bytes().unwrap());

        let bundle = RsBundle {
            manifest: BundleManifest {
                meta: TapeMeta::default(),
                consistency: ConsistencyMode::M2CausalClosed,
                sessions: vec![
                    SessionSpan {
                        instance_id: 1,
                        kind: "src".into(),
                        schema: CounterState::SCHEMA.into(),
                        window_start_event_index: 0,
                        first_event_index: 1,
                        last_event_index: 1,
                        event_count: 1,
                        evicted_prefix_events: 0,
                        created_global_seq: 0,
                        ended_global_seq: None,
                        continuity: Continuity::Complete,
                        completion: Completion::Idle,
                        integrity_verified: true,
                    },
                    SessionSpan {
                        instance_id: 2,
                        kind: "dst".into(),
                        schema: CounterState::SCHEMA.into(),
                        window_start_event_index: 0,
                        first_event_index: 1,
                        last_event_index: 1,
                        event_count: 1,
                        evicted_prefix_events: 0,
                        created_global_seq: 2,
                        ended_global_seq: None,
                        continuity: Continuity::Complete,
                        completion: Completion::Idle,
                        integrity_verified: true,
                    },
                ],
            },
            session_tapes: tapes,
            global_event_index: vec![
                GlobalEventEntry {
                    global_event_seq: 1,
                    observed_ms: 10,
                    session_instance_id: 1,
                    event_index: 1,
                    origin: Origin::User,
                    action_name: Some("user_add".into()),
                    correlation_id: None,
                },
                GlobalEventEntry {
                    global_event_seq: 2,
                    observed_ms: 12,
                    session_instance_id: 2,
                    event_index: 1,
                    origin: Origin::BridgeRoute,
                    action_name: Some("forward_add".into()),
                    correlation_id: None,
                },
            ],
            attempts: vec![AttemptRecord {
                attempt_id: 1,
                global_event_seq: 3,
                observed_ms: 20,
                session_instance_id: 1,
                origin: Origin::User,
                action_name: "open_result".into(),
                reason_code: "stale_revision".into(),
                correlation_id: None,
                target_event: None,
                details: BTreeMap::new(),
            }],
            publication_refs: Vec::new(),
            causal_links: vec![CausalLink::BridgeEdge {
                source_instance: 1,
                source_event_index: 1,
                fact_cursor: edges[0].fact_cursor,
                rule: edges[0].rule.into(),
                delivery_index: edges[0].delivery_index,
                target_instance: 2,
                target_event_index: Some(1),
                outcome: CausalDeliveryOutcome::Applied,
            }],
            authorized_logs: Vec::new(),
        };

        // Round-trip RSB1 container.
        let rsb_bytes = bundle.to_bytes(1).unwrap();
        let decoded = RsBundle::from_bytes(&rsb_bytes, &ReplayLimits::default()).unwrap();
        assert_eq!(decoded, bundle);

        // V15: Timeline index never projects future checkpoint of session 2 at global_cursor 1!
        let idx = decoded.build_timeline_index().unwrap();
        assert_eq!(
            idx.session_state(1, 2),
            Some(SessionCursorState::NotCreated)
        );
        assert_eq!(
            idx.session_state(2, 2),
            Some(SessionCursorState::At {
                local_cursor: 1,
                event_index: 1
            })
        );

        // M2 causal closure passes, and fails with exact CausalViolation if source is truncated.
        assert!(verify_causal_closure(&decoded).is_ok());
        let mut broken = decoded.clone();
        broken.manifest.sessions[0].event_count = 0;
        broken.manifest.sessions[0].last_event_index = 0;
        let violation = verify_causal_closure(&broken).unwrap_err();
        assert_eq!(violation.source_instance, 1);
        assert_eq!(violation.required_source_event_index, 1);

        // A1 timeline strictly excludes BridgeRoute, keeps only Origin::User!
        let a1 = project_a1_user_timeline(&decoded);
        assert_eq!(a1.len(), 2);
        assert_eq!(a1[0].action_name, "user_add");
        assert_eq!(a1[1].action_name, "open_result");
        assert_eq!(a1[1].outcome, "stale_revision");

        // R17: L2 ReplayEnvironment fail-closed on first scheduling divergence.
        let mut env = ReplayEnvironment::new(vec![
            ScheduledExpectation {
                step: 1,
                session_instance_id: 1,
                task_id: None,
                label: "user_add".into(),
            },
            ScheduledExpectation {
                step: 2,
                session_instance_id: 2,
                task_id: None,
                label: "forward_add".into(),
            },
        ]);
        assert_eq!(env.observe(1, None, "user_add"), Ok(1));
        let div = env.observe(2, Some(9), "wrong_task").unwrap_err();
        assert_eq!(div.step, 2);
        assert!(env.halted().is_some());
        // Once halted, subsequent calls stay fail-closed!
        assert!(env.observe(2, None, "forward_add").is_err());
    });
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct UnitOutputOp {
    done: bool,
}

impl Operation for UnitOutputOp {
    const SCHEMA: &'static str = "test.unit_op.v1";
    type Intent = ();
    type Reply = ();
    type Work = ();
    type Fact = ();
    type Metric = ();
    type Output = ();
    type ExpectedReply = ();

    fn expected(_: &()) {}
    fn accepts(&self, _: TaskId, _: &(), _: &()) -> bool {
        true
    }
    fn reduce(&mut self, _: &Input<(), ()>, _: &mut OperationContext<()>) -> OperationStep<(), ()> {
        self.done = true;
        OperationStep::Finish(())
    }
}

#[test]
fn pi_review_p0_revocation_invalidates_frozen_export_and_stops_capture() {
    futures_executor::block_on(async {
        let engine = Engine::builder(CounterState::default())
            .flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::default(),
                501,
            )
            .unwrap()
            .start(|_, _, _| async { Ok(CounterReply::JobDone(0)) })
            .unwrap();

        let _ = engine
            .dispatch(CounterIntent::SetNote("account-A-secret".into()))
            .await
            .unwrap();
        // Phase A freeze BEFORE revocation!
        let frozen_before_revoke = engine
            .freeze_flight_recording(None, TapeMeta::default())
            .await
            .unwrap();

        // Revoke authorization (simulating logout / account switch mid-export)!
        engine.revoke_flight_recording().await.unwrap();

        // Previously frozen handle MUST fail with FlightError::Revoked!
        assert!(matches!(
            frozen_before_revoke.into_bytes(),
            Err(FlightError::Revoked)
        ));

        // Recording is permanently disabled; stats return None and subsequent dispatches are NOT recorded!
        let _ = engine
            .dispatch(CounterIntent::SetNote("account-B".into()))
            .await
            .unwrap();
        assert!(engine.flight_recording_stats().await.unwrap().is_none());
        assert!(matches!(
            engine.export_flight_tape(None, TapeMeta::default()).await,
            Err(FlightError::Disabled)
        ));
        engine.shutdown().await.unwrap();
    });
}

#[test]
fn pi_review_p0_opaque_correlation_rejects_urls_and_secrets() {
    assert!(OpaqueCorrelation::new("cmd_12345-ab.1").is_ok());
    assert!(OpaqueCorrelation::new("https://secret.example.com/feed?token=abc").is_err());
    assert!(OpaqueCorrelation::new("bearer secret token").is_err());
    assert!(OpaqueCorrelation::new("").is_err());
    assert!(OpaqueCorrelation::new("a".repeat(65)).is_err());
}

#[test]
fn pi_review_p1_qa_strict_enforces_strict_verifier_default_hub_and_no_observer_metric_leak() {
    // 1. RecordedHub with DEFAULT metrics=false still verifies QaStrict cleanly!
    let mut hub = RecordedHub::new(CounterState::default());
    // Intentionally DO NOT call hub.enable_metrics(true)!
    hub.enable_strict_recording(FlightConfig::default(), 601)
        .unwrap();
    let _ = hub.apply(
        Input::Send(CounterIntent::Add(5)),
        1,
        1,
        &DispatchMeta::user(),
    );
    let tape = hub.export_tape(None, TapeMeta::default()).unwrap();
    let bytes = tape.to_bytes().unwrap();

    // Ordinary non-strict ReplayPlayer MUST NOT return Integrity::Verified on a QaStrict tape!
    let ordinary =
        ReplayPlayer::<CounterState>::from_cloneable(&bytes, ReplayLimits::default()).unwrap();
    assert_eq!(ordinary.summary().integrity, Integrity::MissingWitness);

    // Strict verifier returns Integrity::Verified!
    let strict =
        ReplayPlayer::<CounterState>::from_strict_cloneable(&bytes, ReplayLimits::default(), None)
            .unwrap();
    assert_eq!(strict.summary().integrity, Integrity::Verified);

    // 2. Engine with QaStrict + analytics consent DISABLED must NOT leak metrics to observe()!
    futures_executor::block_on(async {
        let observed_metrics = Arc::new(AtomicU64::new(0));
        let observed_clone = Arc::clone(&observed_metrics);
        let engine = Engine::builder(CounterState::default())
            .observe(move |pub_frame| {
                observed_clone.fetch_add(pub_frame.batch.metrics.len() as u64, Ordering::Relaxed);
                Ok(())
            })
            .flight_recording_strict(FlightConfig::default(), 602)
            .unwrap()
            .start(|_, _, _| async { Ok(CounterReply::JobDone(0)) })
            .unwrap();

        let _ = engine.dispatch(CounterIntent::Add(9)).await.unwrap();
        assert_eq!(
            observed_metrics.load(Ordering::Relaxed),
            0,
            "observer received unconsented metrics under QaStrict"
        );
        let eng_tape = engine
            .export_flight_tape(None, TapeMeta::default())
            .await
            .unwrap();
        let ver =
            ReplaySession::<CounterState>::verify_strict(&eng_tape, &ReplayLimits::default(), None)
                .unwrap();
        assert_eq!(ver.summary.integrity, Integrity::Verified);
        engine.shutdown().await.unwrap();
    });
}

#[test]
fn pi_review_p1_serial_unit_output_survives_cbor_roundtrip() {
    let mut store = Store::new(rust_state::Serial::new(UnitOutputOp::default()));
    let _ = store.dispatch(Input::Send(()));
    assert_eq!(store.state().result, Some(()));

    let mut bytes = Vec::new();
    ciborium::ser::into_writer(&store, &mut bytes).unwrap();
    let decoded: Store<rust_state::Serial<UnitOutputOp>> =
        ciborium::de::from_reader(bytes.as_slice()).unwrap();
    assert_eq!(
        decoded.state().result,
        Some(()),
        "Some(()) must not collapse into None in CBOR"
    );

    let pending_store = Store::new(rust_state::Serial::new(UnitOutputOp::default()));
    let mut pending_bytes = Vec::new();
    ciborium::ser::into_writer(&pending_store, &mut pending_bytes).unwrap();
    let decoded_pending: Store<rust_state::Serial<UnitOutputOp>> =
        ciborium::de::from_reader(pending_bytes.as_slice()).unwrap();
    assert_eq!(decoded_pending.state().result, None);
}

#[test]
fn pi_review_p1_deflate_trailing_garbage_typed_validation_and_anchor_budget() {
    // 1. OperationRecorderSink rejects QaStrict cleanly at construction.
    assert!(matches!(
        OperationRecorderSink::<TwoStepOp>::new(
            RecordingProfile::QaStrict,
            FlightConfig::default(),
            701,
            TapeMeta::default(),
        ),
        Err(FlightError::PolicyRejected(_))
    ));

    // 2. max_anchors == 0 disables anchors cleanly.
    let mut no_anchor_hub = RecordedHub::new(CounterState::default());
    no_anchor_hub
        .enable_recording(
            RecordingProfile::Flight,
            FlightConfig {
                max_anchors: 0,
                ..FlightConfig::default()
            },
            702,
        )
        .unwrap();
    assert!(matches!(
        no_anchor_hub.mark_checkpoint(),
        Err(FlightError::BudgetExceeded("anchors_disabled"))
    ));

    // 3. Raw DEFLATE member with appended trailing garbage inside declared length MUST fail!
    let mut hub = RecordedHub::new(CounterState::default());
    hub.enable_recording(RecordingProfile::Flight, FlightConfig::default(), 703)
        .unwrap();
    let _ = hub.apply(
        Input::Send(CounterIntent::Add(1)),
        1,
        1,
        &DispatchMeta::user(),
    );
    let mut tape = hub.export_tape(None, TapeMeta::default()).unwrap();
    let mut poisoned_cp = tape.checkpoint_compressed.to_vec();
    poisoned_cp.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
    tape.header.checkpoint_compressed_len = poisoned_cp.len() as u32;
    tape.checkpoint_compressed = Arc::from(poisoned_cp);
    let poisoned_bytes = tape.to_bytes().unwrap();
    assert!(matches!(
        ReplayPlayer::<CounterState>::from_encoded(&poisoned_bytes, ReplayLimits::default()),
        Err(FlightError::InvalidFormat(_))
    ));

    // 4. Typed ReplaySession::verify rejects unchecked WireTape with absurd event_count / sidecar!
    let mut bogus = hub.export_tape(None, TapeMeta::default()).unwrap();
    bogus.header.event_count = u64::MAX;
    assert!(matches!(
        ReplaySession::<CounterState>::verify(&bogus, &ReplayLimits::default(), None),
        Err(FlightError::BudgetExceeded("max_events"))
    ));

    // 5. P1-03: mark_checkpoint() on a Truncated recording MUST be rejected so live state
    // newer than the recorded prefix can never be promoted under the old event_index.
    let tight_cfg = FlightConfig {
        page_bytes: 4096,
        max_frame_bytes: 128,
        max_session_bytes: 64 * 1024,
        max_retained_uncompressed_bytes: 256 * 1024,
        max_retained_events: 1000,
        max_anchors: 4,
        compression_level: 1,
        global_sequence: None,
    };
    let mut trunc_hub = RecordedHub::new(CounterState::default());
    trunc_hub
        .enable_recording(RecordingProfile::Flight, tight_cfg, 704)
        .unwrap();
    let _ = trunc_hub.apply(
        Input::Send(CounterIntent::Add(1)),
        1,
        1,
        &DispatchMeta::user(),
    );
    let _ = trunc_hub.apply(
        Input::Send(CounterIntent::SetNote("x".repeat(500))),
        2,
        2,
        &DispatchMeta::user(),
    );
    assert!(matches!(
        trunc_hub.mark_checkpoint(),
        Err(FlightError::PolicyRejected(_))
    ));
}

#[test]
fn p1_01_engine_enable_flight_recording_after_start_revoke_reenable_and_r3_rejection() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        // 1. Start an unrecorded engine, apply an initial step, then enable recording dynamically.
        let engine = Engine::start(CounterState::default(), |_work| async {
            CounterReply::JobDone(1)
        })
        .unwrap();
        engine.dispatch(CounterIntent::Add(5)).await.unwrap();
        assert!(engine.flight_recording_stats().await.unwrap().is_none());

        engine
            .enable_flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::default(),
                801,
            )
            .await
            .unwrap();
        engine
            .dispatch_with_meta(CounterIntent::Add(7), DispatchMeta::user())
            .await
            .unwrap();
        let tape1 = engine
            .export_flight_tape(None, TapeMeta::default())
            .await
            .unwrap();
        let player1 = ReplayPlayer::<CounterState>::from_cloneable(
            &tape1.to_bytes().unwrap(),
            ReplayLimits::default(),
        )
        .unwrap();
        assert_eq!(player1.summary().integrity, Integrity::Verified);
        assert_eq!(player1.into_final_state().unwrap().value, 12);

        // 2. Revoke, then re-enable with a fresh instance ID — old frozen handles stay revoked,
        // and new events record cleanly from the fresh boundary.
        let frozen_before_revoke = engine
            .freeze_flight_recording(None, TapeMeta::default())
            .await
            .unwrap();
        engine.revoke_flight_recording().await.unwrap();
        assert!(matches!(
            frozen_before_revoke.into_wire_tape(),
            Err(FlightError::Revoked)
        ));
        assert!(engine.flight_recording_stats().await.unwrap().is_none());

        engine
            .enable_flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::default(),
                802,
            )
            .await
            .unwrap();
        engine
            .dispatch_with_meta(CounterIntent::Add(3), DispatchMeta::user())
            .await
            .unwrap();
        let tape2 = engine
            .export_flight_tape(None, TapeMeta::default())
            .await
            .unwrap();
        assert_eq!(tape2.header.session_instance_id, 802);
        let player2 = ReplayPlayer::<CounterState>::from_cloneable(
            &tape2.to_bytes().unwrap(),
            ReplayLimits::default(),
        )
        .unwrap();
        assert_eq!(player2.summary().integrity, Integrity::Verified);
        assert_eq!(player2.into_final_state().unwrap().value, 15);
        engine.shutdown().await.unwrap();

        // 3. R3 sensitive engine MUST reject dynamic Replayable enablement, while allowing MetadataOnly.
        let r3_engine = Engine::builder(CounterState::default())
            .sensitive_host_work(|_| true)
            .start(|_, _, _| async { Ok(CounterReply::JobDone(1)) })
            .unwrap();
        assert!(matches!(
            r3_engine
                .enable_flight_recording(
                    RecordingPolicy::Replayable,
                    RecordingProfile::Flight,
                    FlightConfig::default(),
                    803,
                )
                .await,
            Err(FlightError::PolicyRejected(_))
        ));
        r3_engine
            .enable_flight_recording(
                RecordingPolicy::MetadataOnly,
                RecordingProfile::Flight,
                FlightConfig::default(),
                804,
            )
            .await
            .unwrap();
        r3_engine.dispatch(CounterIntent::Add(1)).await.unwrap();
        assert_eq!(r3_engine.export_metadata_events().await.unwrap().len(), 1);
        r3_engine.shutdown().await.unwrap();
    });
}
