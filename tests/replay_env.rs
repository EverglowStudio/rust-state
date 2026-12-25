#![cfg(all(feature = "runtime-core-recording", not(target_arch = "wasm32")))]

use rust_state::{
    Admission, Context, Effect, Engine, Feature, Input, ManualClock, Store, TaskId,
    recording::{
        DispatchMeta, EndReason, FlightConfig, FlightLog, Integrity, RecordingPolicy,
        RecordingProfile, ReplayEnvError, ReplayEnvironment, ReplayLimits, ReplayPlayer, TapeMeta,
        WireTape,
    },
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct DemoFlow {
    items: Vec<String>,
    pending_tags: BTreeMap<TaskId, String>,
    failures: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum FlowIntent {
    Fetch(String),
    RunThenCancel(String),
    Clear,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct FlowWork(String);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum FlowReply {
    Ok { tag: String, body: String },
    Recovered { tag: String },
    BadCredential,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ExpectedTag(String);

impl Feature for DemoFlow {
    const SCHEMA: &'static str = "rust-state.test.l2-replay-env/v1";
    type Intent = FlowIntent;
    type Work = FlowWork;
    type Reply = FlowReply;
    type ExpectedReply = ExpectedTag;
    type Fact = String;
    type View = Vec<String>;
    type Metric = ();

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        ExpectedTag(work.0.clone())
    }

    fn accepts(&self, _id: TaskId, expected: &Self::ExpectedReply, reply: &Self::Reply) -> bool {
        match reply {
            FlowReply::Ok { tag, .. } | FlowReply::Recovered { tag } => tag == &expected.0,
            FlowReply::BadCredential => false,
        }
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        ctx: &mut Context<Self::Work, Self::Fact>,
    ) {
        match input {
            Input::Send(FlowIntent::Fetch(tag)) => {
                let id = ctx.run(FlowWork(tag.clone()));
                self.pending_tags.insert(id, tag.clone());
                ctx.fact(format!("started:{tag}"));
            }
            Input::Send(FlowIntent::RunThenCancel(tag)) => {
                // Emits Effect::Run and Effect::Cancel for the same TaskId in one batch (P1-4).
                let id = ctx.run(FlowWork(tag.clone()));
                ctx.cancel(id);
                ctx.fact(format!("aborted-in-batch:{tag}"));
            }
            Input::Send(FlowIntent::Clear) => {
                for id in std::mem::take(&mut self.pending_tags).into_keys() {
                    ctx.cancel(id);
                }
                self.items.clear();
            }
            Input::Receive { id, reply } => {
                self.pending_tags.remove(id);
                match reply {
                    FlowReply::Ok { tag, body } => {
                        self.items.push(format!("{tag}={body}"));
                        ctx.fact(format!("done:{tag}"));
                    }
                    FlowReply::Recovered { tag } => {
                        self.failures += 1;
                        self.items.push(format!("recovered:{tag}"));
                    }
                    FlowReply::BadCredential => unreachable!("rejected by accepts"),
                }
            }
        }
    }

    fn view(&self) -> Self::View {
        self.items.clone()
    }
}

async fn record_two_async_fetches() -> Vec<u8> {
    let clock = ManualClock::new(0);
    let gates: Arc<Mutex<BTreeMap<String, tokio::sync::oneshot::Sender<FlowReply>>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let gates_driver = Arc::clone(&gates);

    let engine = Engine::builder(DemoFlow::default())
        .clock(clock.clone())
        .flight_recording(
            RecordingPolicy::Replayable,
            RecordingProfile::Flight,
            FlightConfig::native_default(),
            42,
        )
        .unwrap()
        .start(move |_id, work, _cancel| {
            let (tx, rx) = tokio::sync::oneshot::channel();
            gates_driver.lock().unwrap().insert(work.0, tx);
            async move { Ok(rx.await.unwrap()) }
        })
        .unwrap();

    clock.advance_to(10);
    engine
        .dispatch_with_meta(FlowIntent::Fetch("a".into()), DispatchMeta::user())
        .await
        .unwrap();
    clock.advance_to(20);
    engine
        .dispatch_with_meta(FlowIntent::Fetch("b".into()), DispatchMeta::user())
        .await
        .unwrap();

    // Deliver replies in deterministic order: b before a!
    clock.advance_to(35);
    gates
        .lock()
        .unwrap()
        .remove("b")
        .unwrap()
        .send(FlowReply::Ok {
            tag: "b".into(),
            body: "beta".into(),
        })
        .unwrap();
    while engine.snapshot().unwrap().view.is_empty() {
        tokio::task::yield_now().await;
    }

    clock.advance_to(50);
    gates
        .lock()
        .unwrap()
        .remove("a")
        .unwrap()
        .send(FlowReply::Ok {
            tag: "a".into(),
            body: "alpha".into(),
        })
        .unwrap();
    while engine.snapshot().unwrap().view.len() < 2 {
        tokio::task::yield_now().await;
    }

    let tape = engine
        .export_flight_tape(None, TapeMeta::default())
        .await
        .unwrap();
    engine.begin_close().wait().await;
    tape.to_bytes().unwrap()
}

#[tokio::test]
async fn l2_replay_environment_drives_real_engine_to_exact_terminal_hash() {
    let tape_bytes = record_two_async_fetches().await;
    let mut env =
        ReplayEnvironment::<DemoFlow>::from_tape_bytes(&tape_bytes, ReplayLimits::default())
            .unwrap();

    assert_eq!(env.ids().next_opaque("op"), "replay-op-42-1");
    assert_eq!(env.ids().next_opaque("op"), "replay-op-42-2");

    let report = env.run_to_end().await.unwrap();
    assert_eq!(report.executed_events, 4);
    assert_eq!(report.expected_end_state_hash, report.actual_end_state_hash);
    assert_eq!(
        env.snapshot().unwrap().view,
        vec!["b=beta".to_owned(), "a=alpha".to_owned()]
    );
    assert!(!env.is_aborted());
}

#[tokio::test]
async fn r17_schedule_divergence_aborts_fail_closed_on_swapped_reply_and_unexpected_intent() {
    let tape_bytes = record_two_async_fetches().await;

    // Case 1: Swapped reply order (task 1 delivered when schedule expects task 2) -> fail closed!
    let mut env =
        ReplayEnvironment::<DemoFlow>::from_tape_bytes(&tape_bytes, ReplayLimits::default())
            .unwrap();
    env.step_send(FlowIntent::Fetch("a".into())).await.unwrap();
    env.step_send(FlowIntent::Fetch("b".into())).await.unwrap();
    assert_eq!(env.pending_spawned_tasks(), vec![1, 2]);

    let err = env
        .step_reply(
            1,
            FlowReply::Ok {
                tag: "a".into(),
                body: "alpha".into(),
            },
        )
        .await
        .unwrap_err();
    match err {
        ReplayEnvError::ScheduleDivergence(div) => {
            assert_eq!(div.cursor, 3);
            assert!(div.expected.contains("task=2"));
            assert!(div.actual.contains("task=1"));
        }
        other => panic!("expected ScheduleDivergence, got {other:?}"),
    }
    assert!(env.is_aborted());
    // Subsequent steps remain permanently fail-closed returning the first divergence.
    assert!(matches!(
        env.step_next().await,
        Err(ReplayEnvError::ScheduleDivergence(d)) if d.cursor == 3
    ));

    // Case 2: Unexpected live Intent instead of recorded Fetch("a") -> fail closed immediately!
    let mut env2 =
        ReplayEnvironment::<DemoFlow>::from_tape_bytes(&tape_bytes, ReplayLimits::default())
            .unwrap();
    let err2 = env2.step_send(FlowIntent::Clear).await.unwrap_err();
    assert!(matches!(
        err2,
        ReplayEnvError::ScheduleDivergence(d) if d.cursor == 1
    ));
    assert!(env2.is_aborted());

    // Case 3: Unexpected Send when recorded schedule expects Receive -> fail closed!
    let mut env3 =
        ReplayEnvironment::<DemoFlow>::from_tape_bytes(&tape_bytes, ReplayLimits::default())
            .unwrap();
    env3.step_send(FlowIntent::Fetch("a".into())).await.unwrap();
    env3.step_send(FlowIntent::Fetch("b".into())).await.unwrap();
    let err3 = env3.step_send(FlowIntent::Clear).await.unwrap_err();
    assert!(matches!(
        err3,
        ReplayEnvError::ScheduleDivergence(d) if d.cursor == 3
    ));
}

#[tokio::test]
async fn l2_r14_invalid_reply_followed_by_failure_reply_replays_to_exact_hash() {
    let clock = ManualClock::new(0);
    let engine = Engine::builder(DemoFlow::default())
        .clock(clock.clone())
        .on_driver_failure(|_fault, expected| FlowReply::Recovered {
            tag: expected.0.clone(),
        })
        .flight_recording(
            RecordingPolicy::Replayable,
            RecordingProfile::Flight,
            FlightConfig::native_default(),
            99,
        )
        .unwrap()
        .start(move |_id, _work, _cancel| async move { Ok(FlowReply::BadCredential) })
        .unwrap();

    clock.advance_to(5);
    engine
        .dispatch(FlowIntent::Fetch("sec".into()))
        .await
        .unwrap();
    while engine.snapshot().unwrap().view.is_empty() {
        tokio::task::yield_now().await;
    }

    let tape = engine
        .export_flight_tape(None, TapeMeta::default())
        .await
        .unwrap();
    let bytes = tape.to_bytes().unwrap();
    engine.begin_close().wait().await;

    // Verify L1a recorded both InvalidReply and Recovered steps.
    let mut player =
        ReplayPlayer::<DemoFlow>::from_cloneable(&bytes, ReplayLimits::default()).unwrap();
    assert_eq!(player.len(), 3);
    assert_eq!(
        player.seek(2).unwrap().admission,
        Some(Admission::InvalidReply)
    );
    assert_eq!(player.seek(3).unwrap().admission, Some(Admission::Applied));

    // P1-3: Without failure_reply in one-shot mode, must reject upfront rather than partially running!
    let upfront_err =
        ReplayEnvironment::<DemoFlow>::from_tape_bytes(&bytes, ReplayLimits::default())
            .err()
            .expect("InvalidReply without failure_reply must fail upfront");
    assert!(matches!(
        upfront_err,
        ReplayEnvError::UnsupportedTapeSchedule(_)
    ));

    // Replay through L2 ReplayEnvironment with the same failure_reply mapper!
    let mut env = ReplayEnvironment::<DemoFlow>::from_tape_bytes_with_failure_reply(
        &bytes,
        ReplayLimits::default(),
        |_fault, expected| FlowReply::Recovered {
            tag: expected.0.clone(),
        },
    )
    .unwrap();
    let report = env.run_to_end().await.unwrap();
    assert_eq!(report.executed_events, 3);
    assert_eq!(report.expected_end_state_hash, report.actual_end_state_hash);
    assert_eq!(
        env.snapshot().unwrap().view,
        vec!["recovered:sec".to_owned()]
    );
}

#[tokio::test]
async fn p1_1_unverified_and_qa_strict_tapes_are_enforced_upfront() {
    let tape_bytes = record_two_async_fetches().await;
    // Tamper end_state_hash inside a syntactically valid WireTape container.
    let mut tampered = WireTape::from_bytes(&tape_bytes, &ReplayLimits::default()).unwrap();
    let mut bad_hash = tampered.header.end_state_hash.unwrap();
    bad_hash[0] ^= 0xff;
    tampered.header.end_state_hash = Some(bad_hash);
    let tampered_bytes = tampered.to_bytes().unwrap();

    let err =
        ReplayEnvironment::<DemoFlow>::from_tape_bytes(&tampered_bytes, ReplayLimits::default())
            .err()
            .expect("unverified end_state_hash must fail closed before starting Engine");
    assert!(matches!(
        err,
        ReplayEnvError::UnverifiedTape(Integrity::Mismatch(_))
    ));

    // QaStrict tape must be rejected by from_tape_bytes and accepted by from_strict_tape_bytes.
    let mut store = Store::new(DemoFlow::default());
    let mut log = FlightLog::new_strict(&store, FlightConfig::native_default(), 77).unwrap();
    let input = Input::Send(FlowIntent::RunThenCancel("strict".into()));
    let base = store.time_ms();
    let step = store.step_at(10, &input);
    let view = store.state().view();
    log.record_input(
        &store,
        base,
        10,
        10,
        &input,
        &step,
        &view,
        &DispatchMeta::user(),
    );
    let strict_bytes = log
        .freeze(&store, None, TapeMeta::default())
        .unwrap()
        .into_wire_tape()
        .unwrap()
        .to_bytes()
        .unwrap();

    assert_eq!(
        ReplayEnvironment::<DemoFlow>::from_tape_bytes(&strict_bytes, ReplayLimits::default())
            .err(),
        Some(ReplayEnvError::StrictWitnessRequired)
    );
    let mut strict_env = ReplayEnvironment::<DemoFlow>::from_strict_tape_bytes(
        &strict_bytes,
        ReplayLimits::default(),
        None,
    )
    .unwrap();
    let report = strict_env.run_to_end().await.unwrap();
    assert_eq!(report.executed_events, 1);
    assert_eq!(report.expected_end_state_hash, report.actual_end_state_hash);
}

#[tokio::test]
async fn p1_2_divergent_recovery_timestamp_is_caught_and_latched() {
    // Construct a verified tape with:
    //   cursor 1: Send(Fetch("x")) at t=1
    //   cursor 2: Receive(1, BadCredential) at t=2 (InvalidReply)
    //   cursor 3: Receive(1, Recovered("x")) at t=3 (different timestamp than t=2!)
    //   cursor 4: Send(Clear) at t=4
    // Live Engine::finish_driver executes failure_reply synchronously at t=2 (NOT t=3!).
    let mut store = Store::new(DemoFlow::default());
    let mut log = FlightLog::new(
        &store,
        RecordingProfile::Flight,
        FlightConfig::native_default(),
        55,
    )
    .unwrap();
    for (t, input) in [
        (1u64, Input::Send(FlowIntent::Fetch("x".into()))),
        (
            2u64,
            Input::Receive {
                id: 1,
                reply: FlowReply::BadCredential,
            },
        ),
        (
            3u64,
            Input::Receive {
                id: 1,
                reply: FlowReply::Recovered { tag: "x".into() },
            },
        ),
        (4u64, Input::Send(FlowIntent::Clear)),
    ] {
        let base = store.time_ms();
        let step = store.step_at(t, &input);
        let view = store.state().view();
        log.record_input(
            &store,
            base,
            t,
            t,
            &input,
            &step,
            &view,
            &DispatchMeta::user(),
        );
    }
    let bytes = log
        .freeze(&store, None, TapeMeta::default())
        .unwrap()
        .into_wire_tape()
        .unwrap()
        .to_bytes()
        .unwrap();

    let mut env = ReplayEnvironment::<DemoFlow>::from_tape_bytes_with_failure_reply(
        &bytes,
        ReplayLimits::default(),
        |_fault, expected| FlowReply::Recovered {
            tag: expected.0.clone(),
        },
    )
    .unwrap();
    let err = env.run_to_end().await.unwrap_err();
    match err {
        ReplayEnvError::ScheduleDivergence(div) => {
            assert_eq!(div.cursor, 3);
            assert!(div.expected.contains("input_time_ms=3"));
            assert!(div.actual.contains("input_time_ms=2"));
        }
        other => {
            panic!("expected ScheduleDivergence on recovery timestamp mismatch, got {other:?}")
        }
    }
    assert!(env.is_aborted());
}

#[tokio::test]
async fn p1_4_same_batch_run_cancel_and_clear_cancellation_bookkeeping() {
    let mut store = Store::new(DemoFlow::default());
    let mut log = FlightLog::new(
        &store,
        RecordingProfile::Flight,
        FlightConfig::native_default(),
        66,
    )
    .unwrap();
    for (t, input) in [
        (
            1u64,
            Input::Send(FlowIntent::RunThenCancel("ephemeral".into())),
        ),
        (2u64, Input::Send(FlowIntent::Fetch("active".into()))),
        (3u64, Input::Send(FlowIntent::Clear)),
    ] {
        let base = store.time_ms();
        let step = store.step_at(t, &input);
        let view = store.state().view();
        log.record_input(
            &store,
            base,
            t,
            t,
            &input,
            &step,
            &view,
            &DispatchMeta::user(),
        );
    }
    let bytes = log
        .freeze(&store, None, TapeMeta::default())
        .unwrap()
        .into_wire_tape()
        .unwrap()
        .to_bytes()
        .unwrap();

    let mut env =
        ReplayEnvironment::<DemoFlow>::from_tape_bytes(&bytes, ReplayLimits::default()).unwrap();
    // Step 1: RunThenCancel must NOT false-diverge waiting for a skipped spawn!
    env.step_next().await.unwrap();
    assert!(env.pending_spawned_tasks().is_empty());
    // Step 2: Fetch spawns task 2.
    env.step_next().await.unwrap();
    assert_eq!(env.pending_spawned_tasks(), vec![2]);
    // Step 3: Clear cancels task 2 -> pending_spawned_tasks MUST be empty immediately!
    env.step_next().await.unwrap();
    assert!(env.pending_spawned_tasks().is_empty());

    let report = env.verify_terminal_state().await.unwrap();
    assert_eq!(report.executed_events, 3);
    assert_eq!(report.expected_end_state_hash, report.actual_end_state_hash);
}

#[tokio::test]
async fn p1_5_non_terminal_and_driver_fault_session_ended_are_rejected_upfront() {
    let mut store = Store::new(DemoFlow::default());
    let mut log = FlightLog::new(
        &store,
        RecordingProfile::Flight,
        FlightConfig::native_default(),
        88,
    )
    .unwrap();
    log.record_session_ended(&store, EndReason::DriverFault, 1);
    let input = Input::Send(FlowIntent::Clear);
    let base = store.time_ms();
    let step = store.step_at(2, &input);
    let view = store.state().view();
    log.record_input(
        &store,
        base,
        2,
        2,
        &input,
        &step,
        &view,
        &DispatchMeta::user(),
    );
    let bytes = log
        .freeze(&store, None, TapeMeta::default())
        .unwrap()
        .into_wire_tape()
        .unwrap()
        .to_bytes()
        .unwrap();

    let err = ReplayEnvironment::<DemoFlow>::from_tape_bytes(&bytes, ReplayLimits::default())
        .err()
        .expect("non-terminal SessionEnded(DriverFault) must be rejected upfront");
    assert!(matches!(err, ReplayEnvError::UnsupportedTapeSchedule(_)));

    // Valid terminal SessionEnded(GracefulClose) replays cleanly and checks CloseReport.
    let mut store2 = Store::new(DemoFlow::default());
    let mut log2 = FlightLog::new(
        &store2,
        RecordingProfile::Flight,
        FlightConfig::native_default(),
        89,
    )
    .unwrap();
    let inp2 = Input::Send(FlowIntent::Clear);
    let base2 = store2.time_ms();
    let step2 = store2.step_at(5, &inp2);
    let view2 = store2.state().view();
    log2.record_input(
        &store2,
        base2,
        5,
        5,
        &inp2,
        &step2,
        &view2,
        &DispatchMeta::user(),
    );
    log2.record_session_ended(&store2, EndReason::GracefulClose, 6);
    let bytes2 = log2
        .freeze(&store2, None, TapeMeta::default())
        .unwrap()
        .into_wire_tape()
        .unwrap()
        .to_bytes()
        .unwrap();
    let mut env2 =
        ReplayEnvironment::<DemoFlow>::from_tape_bytes(&bytes2, ReplayLimits::default()).unwrap();
    let report = env2.run_to_end().await.unwrap();
    assert_eq!(report.executed_events, 2);
    assert_eq!(report.expected_end_state_hash, report.actual_end_state_hash);
}

#[test]
fn l2_rejects_non_empty_active_task_checkpoint_honestly() {
    let mut store = Store::new(DemoFlow::default());
    let step = store.step_at(10, &Input::Send(FlowIntent::Fetch("live".into())));
    assert!(matches!(step.effects.as_slice(), [Effect::Run { .. }]));
    let log = FlightLog::new(
        &store,
        RecordingProfile::Flight,
        FlightConfig::native_default(),
        7,
    )
    .unwrap();
    let bytes = log
        .freeze(&store, None, TapeMeta::default())
        .unwrap()
        .into_wire_tape()
        .unwrap()
        .to_bytes()
        .unwrap();

    let err = ReplayEnvironment::<DemoFlow>::from_tape_bytes(&bytes, ReplayLimits::default())
        .err()
        .expect("non-empty active checkpoint must fail closed");
    assert_eq!(
        err,
        ReplayEnvError::UnsupportedNonEmptyCheckpoint {
            active: 1,
            draining: 0,
        }
    );
}

#[cfg(feature = "host-bridge")]
#[tokio::test]
async fn p1_3_host_bridge_multi_attempt_invalid_reply_then_corrected_receive_replays_exact_hash() {
    use rust_state::recording::ReplayHostConfig;
    use std::num::NonZeroUsize;

    let clock = ManualClock::new(0);
    let engine = Engine::builder(DemoFlow::default())
        .clock(clock.clone())
        .external(7, |_| Some(1), NonZeroUsize::new(8).unwrap())
        .flight_recording(
            RecordingPolicy::Replayable,
            RecordingProfile::Flight,
            FlightConfig::native_default(),
            123,
        )
        .unwrap()
        .start(move |_id, _work, _cancel| async move { unreachable!("host task") })
        .unwrap();

    clock.advance_to(10);
    engine
        .dispatch(FlowIntent::Fetch("host-item".into()))
        .await
        .unwrap();
    let task_ref = engine.pending_meta().entries[0].task;

    // Attempt 1: BadCredential -> InvalidReply (host task stays outstanding on TaskRef!).
    clock.advance_to(20);
    let d1 = engine
        .complete_and_acknowledge(task_ref, FlowReply::BadCredential)
        .await
        .unwrap();
    assert_eq!(d1.admission, Admission::InvalidReply);

    // Attempt 2: Valid corrected reply on the EXACT same TaskRef -> Applied!
    clock.advance_to(30);
    let d2 = engine
        .complete_and_acknowledge(
            task_ref,
            FlowReply::Ok {
                tag: "host-item".into(),
                body: "delivered".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(d2.admission, Admission::Applied);

    let tape = engine
        .export_flight_tape(None, TapeMeta::default())
        .await
        .unwrap();
    let bytes = tape.to_bytes().unwrap();
    engine.begin_close().wait().await;

    let mut env = ReplayEnvironment::<DemoFlow>::from_host_tape_bytes(
        &bytes,
        ReplayLimits::default(),
        ReplayHostConfig {
            session: 7,
            select: |_| Some(1),
            capacity: NonZeroUsize::new(8).unwrap(),
        },
        None,
    )
    .unwrap();
    let report = env.run_to_end().await.unwrap();
    assert_eq!(report.executed_events, 3);
    assert_eq!(report.expected_end_state_hash, report.actual_end_state_hash);
    assert_eq!(
        env.snapshot().unwrap().view,
        vec!["host-item=delivered".to_owned()]
    );
    assert!(env.pending_host_tasks().is_empty());
}
