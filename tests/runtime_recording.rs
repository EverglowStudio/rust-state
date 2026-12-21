//! Exact byte and interruption contracts on real drivers, using a private
//! state and Work which cannot be cloned.
#![cfg(all(feature = "runtime", feature = "qa", not(target_arch = "wasm32")))]

use rust_state::{
    CallChoice, CallFeature, CallStart, Calls, Completion, Context, Engine, Feature, Input,
    ManualClock, Mismatch, QaLimits, QaMode, QaRecorder, QaTape, RecordingError, TaskId,
    reduce_call,
};
use serde::{Deserialize, Serialize};

#[derive(Default, PartialEq, Serialize, Deserialize)]
struct Sample {
    hidden: String,
    steps: u32,
}

#[derive(Clone, Serialize, Deserialize)]
enum Action {
    Advance,
    Padding(String),
    Grow,
}

#[derive(PartialEq, Serialize, Deserialize)]
struct PrivateWork;

impl Feature for Sample {
    type Intent = Action;
    type Work = PrivateWork;
    type ExpectedReply = ();
    type Reply = ();
    type Fact = u32;
    type View = u32;
    type Metric = ();
    const SCHEMA: &'static str = "qa.runtime-sharing/v1";

    fn view(&self) -> u32 {
        self.steps
    }
    fn expected(_: &PrivateWork) {}
    fn accepts(&self, _: TaskId, _: &(), _: &()) -> bool {
        false
    }
    fn reduce(&mut self, input: &Input<Action, ()>, cx: &mut Context<PrivateWork, u32>) {
        reduce_call(self, input, cx);
    }
}

impl CallFeature for Sample {
    fn start(&mut self, action: &Action, _: TaskId, _: u64) -> CallStart<PrivateWork, u32> {
        self.steps += 1;
        if matches!(action, Action::Grow) {
            self.hidden = secret();
        }
        CallStart::Decide(self.steps)
    }
    fn withdrawal(&self, _: &Action) -> Option<TaskId> {
        None
    }
    fn end(&mut self, _: &Input<Action, ()>, _: u64) -> Option<u32> {
        unreachable!()
    }
}

fn limits() -> QaLimits {
    QaLimits {
        frames: 2.try_into().unwrap(),
        bytes: 1024.try_into().unwrap(),
        checkpoint_every: 1.try_into().unwrap(),
    }
}

fn secret() -> String {
    "synthetic-private".repeat(256)
}

async fn call(calls: &mut Calls<Sample, u32>, action: Action) -> u32 {
    let ticket = calls
        .call(
            action,
            CallChoice::<_, ()>::Skip,
            &mut |_, _| async { panic!("a cached sample cannot start work") },
            &mut Some(|_: Completion<'_, u32>| panic!("a cache hit has no pending work")),
        )
        .unwrap();
    ticket.wait.await.unwrap()
}

#[tokio::test]
async fn drivers_encode_the_same_window_as_the_script_without_cloning_state_or_work() {
    for mode in [QaMode::Full, QaMode::Compact] {
        let limits = QaLimits {
            bytes: 4096.try_into().unwrap(),
            ..limits()
        };
        let engine = Engine::builder(Sample::default())
            .clock(ManualClock::default())
            .record(mode, limits)
            .unwrap()
            .start(|_, _, _| async { unreachable!() })
            .unwrap();
        let mut calls = Calls::new(Sample::default()).with_clock(ManualClock::default());
        calls.record(mode, limits).unwrap();
        let mut script = QaRecorder::new(Sample::default(), mode, limits).unwrap();
        for step in 1..=4 {
            let batch = script.dispatch_at(0, Input::Send(Action::Advance)).unwrap();
            assert_eq!(batch.view, step);
            assert_eq!(call(&mut calls, Action::Advance).await, step);
            assert_eq!(
                engine.dispatch(Action::Advance).await.unwrap().facts,
                [step]
            );
        }
        let expected = script.finish().unwrap().to_bytes();
        for tape in [
            calls.finish_recording().unwrap().unwrap(),
            engine.finish_recording().await.unwrap().unwrap(),
        ] {
            assert_eq!(tape.to_bytes(), expected);
            assert_eq!(
                (tape.steps(), tape.checkpoint_seq(), tape.checkpoints()),
                (2, 2, 2)
            );
            assert!(tape.byte_len() <= limits.bytes.get());
            let decoded = QaTape::<Sample>::from_bytes(&tape.to_bytes(), limits).unwrap();
            assert_eq!(decoded.replay().unwrap().steps, 4);
        }
    }
}

#[tokio::test]
async fn initial_checkpoint_is_rejected_before_admission_by_both_drivers() {
    let huge = || Sample {
        hidden: secret(),
        steps: 0,
    };
    for mode in [QaMode::Full, QaMode::Compact] {
        let err = Engine::record(huge(), |_| async {}, mode, limits())
            .err()
            .unwrap();
        let RecordingError::Interrupted(error) = err else {
            panic!("expected a recording refusal")
        };
        let mut registry = Calls::<_, u32>::new(huge());
        assert_eq!(registry.record(mode, limits()).unwrap_err(), error);
        assert_eq!(error.mismatch, Mismatch::Budget);
        assert_eq!((error.seq, error.path.as_str()), (0, "checkpoint.bytes"));
        assert!(registry.finish_recording().unwrap().is_none());
        assert_eq!(call(&mut registry, Action::Advance).await, 1);
    }
}

#[tokio::test]
async fn oversize_frame_or_rolling_checkpoint_interrupts_only_capture_and_drops_the_prefix() {
    for (mode, action, path) in [
        (QaMode::Full, Action::Padding(secret()), "frame.bytes"),
        (QaMode::Compact, Action::Padding(secret()), "frame.bytes"),
        // Compact digest fits, but the next segment needs the expanded checkpoint.
        (QaMode::Compact, Action::Grow, "checkpoint.bytes"),
    ] {
        let engine = Engine::record(Sample::default(), |_| async {}, mode, limits()).unwrap();
        let mut calls = Calls::new(Sample::default());
        calls.record(mode, limits()).unwrap();
        for (i, action) in [Action::Advance, action, Action::Advance, Action::Advance]
            .into_iter()
            .enumerate()
        {
            let expected = i as u32 + 1;
            assert_eq!(call(&mut calls, action.clone()).await, expected);
            assert_eq!(engine.dispatch(action).await.unwrap().facts, [expected]);
        }
        let error = calls.finish_recording().unwrap_err();
        assert_eq!(error.mismatch, Mismatch::Budget);
        assert_eq!(error.path, path);
        assert_eq!(error.seq, if path == "frame.bytes" { 2 } else { 3 });
        assert!(!format!("{error:?} {error}").contains("synthetic-private"));
        assert_eq!(
            engine.finish_recording().await.unwrap_err(),
            RecordingError::Interrupted(error)
        );
        assert!(engine.finish_recording().await.unwrap().is_none());
        assert!(calls.finish_recording().unwrap().is_none());
        assert_eq!(call(&mut calls, Action::Advance).await, 5);
    }
}
