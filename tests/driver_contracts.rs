//! Engine boundary contracts. All barriers are explicit commits, channel
//! handoffs or single-threaded polls. No elapsed wall time drives the model.
#![cfg(all(
    feature = "runtime",
    feature = "subscriptions",
    not(target_arch = "wasm32")
))]

#[path = "driver_contracts/host.rs"]
mod host;
#[path = "driver_contracts/live.rs"]
mod live;
#[path = "driver_contracts/timers.rs"]
mod timers;

use futures_util::StreamExt;
use rust_runtime::actor::ActorError;
use rust_state::{
    Admission, CloseReport, Context, DriverFailure, DriverFault, Engine, Feature, Inbox, Input,
    TaskId,
};
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Run(u16),
    Pair,
    Withdraw(TaskId),
    Barrier,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResultKind {
    Success,
    Denied,
    Recovery(DriverFault),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Reply(u16, ResultKind);

#[derive(Default)]
struct Requests(Vec<(TaskId, Reply)>);

impl Feature for Requests {
    const SCHEMA: &'static str = "driver-contract/v1";
    type Intent = Action;
    type Work = u16;
    type Reply = Reply;
    type ExpectedReply = u16;
    type Fact = ();
    type View = Vec<(TaskId, Reply)>;
    type Metric = ();

    fn expected(work: &u16) -> u16 {
        *work
    }
    fn accepts(&self, id: TaskId, key: &u16, reply: &Reply) -> bool {
        *key == reply.0 && !matches!(reply.1, ResultKind::Recovery(fault) if fault.id != id)
    }
    fn view(&self) -> Self::View {
        self.0.clone()
    }
    fn reduce(&mut self, input: &Input<Action, Reply>, cx: &mut Context<u16, ()>) {
        match input {
            Input::Send(Action::Run(key)) => {
                cx.run(*key);
            }
            Input::Send(Action::Pair) => {
                cx.run(1);
                cx.run(2);
            }
            Input::Send(Action::Withdraw(id)) => cx.cancel(*id),
            Input::Send(Action::Barrier) => {}
            Input::Receive { id, reply } => self.0.push((*id, *reply)),
        }
    }
}

const INVALID: DriverFailure = DriverFailure::Invalid(Admission::InvalidReply);
const INTERRUPTED: DriverFailure = DriverFailure::Interrupted(ActorError::StartFailed);

fn expected_report(
    first_failure: Option<DriverFault>,
    outcome: Result<(), ActorError>,
) -> CloseReport {
    CloseReport {
        first_failure,
        outcome,
        cancelled: 0,
        draining: 0,
        outstanding: 0,
        unacknowledged: 0,
    }
}

fn recover(fault: DriverFault, key: &u16) -> Reply {
    Reply(*key, ResultKind::Recovery(fault))
}

#[tokio::test(flavor = "current_thread")]
async fn recover_once_with_original_identity_and_keep_the_first_fault() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let commits = log.clone();
    let engine = Engine::builder(Requests::default())
        .on_driver_failure(recover)
        .observe(move |frame| {
            if let Input::Receive { id, reply } = &frame.batch.input {
                commits
                    .lock()
                    .unwrap()
                    .push((*id, *reply, frame.batch.step.admission));
            }
            Ok(())
        })
        .start(|_, key, _| async move {
            match key {
                41 => Ok(Reply(41, ResultKind::Denied)),
                42 => Err(ActorError::StartFailed),
                43 => Ok(Reply(99, ResultKind::Success)),
                44 => Ok(Reply(44, ResultKind::Success)),
                _ => unreachable!(),
            }
        })
        .unwrap();
    let mut views = engine.updates();
    assert!(views.next().await.unwrap().unwrap().view.is_empty());
    let first = DriverFault {
        id: 2,
        failure: INTERRUPTED,
    };
    let second = DriverFault {
        id: 3,
        failure: INVALID,
    };
    let results = [
        (1, Reply(41, ResultKind::Denied)),
        (2, Reply(42, ResultKind::Recovery(first))),
        (3, Reply(43, ResultKind::Recovery(second))),
        (4, Reply(44, ResultKind::Success)),
    ];
    for (id, Reply(key, _)) in results {
        let start = engine.dispatch(Action::Run(key)).await.unwrap();
        assert_eq!(start.admission, Admission::Applied);
        let snapshot = views.next().await.unwrap().unwrap();
        assert_eq!(snapshot.revision, id);
        assert_eq!(snapshot.view, results[..id as usize]);
        assert_eq!(engine.first_driver_failure(), (id >= 2).then_some(first));
    }
    let report = engine.begin_close().wait().await;
    assert_eq!(report, expected_report(Some(first), Ok(())));
    assert!(!report.is_clean());
    assert_eq!(
        *log.lock().unwrap(),
        [
            (1, results[0].1, Admission::Applied),
            (2, results[1].1, Admission::Applied),
            (3, Reply(99, ResultKind::Success), Admission::InvalidReply),
            (3, results[2].1, Admission::Applied),
            (4, results[3].1, Admission::Applied),
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn missing_or_invalid_recovery_stops_admission_and_reports_original_fault() {
    for (fault, output, error) in [
        (
            INVALID,
            Ok(Reply(8, ResultKind::Success)),
            ActorError::ExecutorStopped,
        ),
        (
            INTERRUPTED,
            Err(ActorError::StartFailed),
            ActorError::StartFailed,
        ),
    ] {
        for bad_handler in [false, true] {
            let attempts = Arc::new(Mutex::new(Vec::new()));
            let observed = attempts.clone();
            let mut builder = Engine::builder(Requests::default()).observe(move |frame| {
                if let Input::Receive { reply, .. } = &frame.batch.input {
                    observed
                        .lock()
                        .unwrap()
                        .push((*reply, frame.batch.step.admission));
                }
                Ok(())
            });
            if bad_handler {
                builder = builder
                    .on_driver_failure(|fault, key| Reply(key + 1, ResultKind::Recovery(fault)));
            }
            let engine = builder.start(move |_, _, _| async move { output }).unwrap();
            let mut views = engine.updates();
            assert!(views.next().await.unwrap().unwrap().view.is_empty());
            engine.dispatch(Action::Run(7)).await.unwrap();
            // The writer must stop itself, without a close from this owner.
            assert_eq!(views.next().await, Some(Err(error)));
            assert!(views.next().await.is_none());
            assert!(engine.dispatch(Action::Run(9)).await.is_err());
            let first = DriverFault {
                id: 1,
                failure: fault,
            };
            let report = engine.begin_close().wait().await;
            assert_eq!(report, expected_report(Some(first), Err(error)));
            assert!(!report.is_clean());
            let mut expected = Vec::new();
            if fault == INVALID {
                expected.push((Reply(8, ResultKind::Success), Admission::InvalidReply));
            }
            if bad_handler {
                expected.push((
                    Reply(8, ResultKind::Recovery(first)),
                    Admission::InvalidReply,
                ));
            }
            assert_eq!(*attempts.lock().unwrap(), expected);
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn withdrawal_queued_before_a_ready_completion_fences_even_malformed_results() {
    let good = Ok(Reply(7, ResultKind::Success));
    for (result, expected_late) in [
        (good, Some(Admission::Stale)),
        (Ok(Reply(9, ResultKind::Denied)), Some(Admission::Stale)),
        (Err(ActorError::StartFailed), None),
        // A clock fault has higher Store admission priority than Stale.
        // There is still no live task to recover and no reason to stop.
        (good, Some(Admission::TimeWentBack)),
    ] {
        let inbox = Arc::new(OnceLock::<Inbox<Requests>>::new());
        let writer = inbox.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut tx = Some(tx);
        let admissions = Arc::new(Mutex::new(Vec::new()));
        let log = admissions.clone();
        let samples = match expected_late {
            Some(Admission::TimeWentBack) => vec![10, 11, 9, 13],
            Some(_) => vec![10, 11, 12, 13],
            None => vec![10, 11, 13],
        };
        let engine = Engine::builder(Requests::default())
            .clock(timers::ScriptClock(Mutex::new(samples.into_iter())))
            .observe(move |frame| {
                log.lock().unwrap().push(frame.batch.step.admission);
                Ok(())
            })
            .on_driver_failure(|_, _| panic!("retired work cannot fail the writer"))
            .start(move |id, _, _| {
                let tx = tx.take().unwrap();
                let inbox = writer.get().unwrap().clone();
                async move {
                    // The withdrawal and the driver's ready result enter the same
                    // mailbox in that order, before this executor yields.
                    let ticket = inbox.try_dispatch(Action::Withdraw(id)).unwrap();
                    assert!(tx.send(ticket).is_ok());
                    result
                }
            })
            .unwrap();
        assert!(inbox.set(engine.inbox()).is_ok());
        engine.dispatch(Action::Run(7)).await.unwrap();
        assert_eq!(rx.await.unwrap().wait().await.unwrap().sequence, 2);
        let barrier = engine.dispatch(Action::Barrier).await.unwrap();
        assert_eq!(barrier.revision, 0);
        assert_eq!(barrier.sequence, if result.is_ok() { 4 } else { 3 });
        assert!(engine.snapshot().unwrap().view.is_empty());
        let mut expected = vec![Admission::Applied; 2];
        expected.extend(expected_late);
        expected.push(Admission::Applied);
        assert_eq!(*admissions.lock().unwrap(), expected);
        assert_eq!(
            engine.begin_close().wait().await,
            expected_report(None, Ok(()))
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn runtime_counters_share_authorization_and_reset_independently_of_business_events() {
    use rust_state::{RuntimeCounters, TryDispatchError};
    use std::num::NonZeroUsize;
    let engine = Engine::builder(Requests::default())
        .mailbox(1)
        .external(77, |_| Some(1), NonZeroUsize::new(1).unwrap())
        .reserve_host(|_, action| usize::from(matches!(action, Action::Run(_))))
        .start(|_, _, _| async { unreachable!() })
        .unwrap();
    engine.dispatch(Action::Run(1)).await.unwrap();
    assert_eq!(
        engine.dispatch(Action::Run(2)).await.unwrap().admission,
        Admission::Busy
    );
    assert_eq!(engine.drain_counters(), RuntimeCounters::default());
    engine.enable_metrics(true);
    let mut views = engine.updates();
    assert_eq!(views.next().await.unwrap().unwrap().revision, 0);
    engine.dispatch(Action::Withdraw(1)).await.unwrap();
    let first = engine.try_dispatch(Action::Run(3)).unwrap();
    assert!(matches!(
        engine.try_dispatch(Action::Run(4)),
        Err(TryDispatchError::Full(Action::Run(4)))
    ));
    first.wait().await.unwrap();
    assert_eq!(
        engine.dispatch(Action::Run(5)).await.unwrap().admission,
        Admission::Busy
    );
    let current = engine.pending().tasks[&2];
    assert_eq!(
        engine
            .complete(current, Reply(9, ResultKind::Success))
            .await
            .unwrap()
            .admission,
        Admission::InvalidReply
    );
    engine
        .complete(current, Reply(3, ResultKind::Success))
        .await
        .unwrap();
    assert!(engine.acknowledge(current));
    engine.dispatch(Action::Run(6)).await.unwrap();
    let next = engine.pending().tasks[&3];
    engine
        .complete(next, Reply(6, ResultKind::Success))
        .await
        .unwrap();
    assert!(engine.acknowledge(next));
    assert_eq!(views.next().await.unwrap().unwrap().revision, 2);
    assert_eq!(
        engine.drain_counters(),
        RuntimeCounters {
            rejected: 3,
            queue_full: 2,
            withdrawn: 1,
            gaps: 1,
            resets: 1,
            peak_draining: 0,
        }
    );
    assert_eq!(engine.drain_counters(), RuntimeCounters::default());
    engine.dispatch(Action::Run(7)).await.unwrap();
    engine.dispatch(Action::Withdraw(4)).await.unwrap();
    engine.enable_metrics(false);
    engine.enable_metrics(true);
    assert_eq!(engine.drain_counters(), RuntimeCounters::default());
    assert!(engine.begin_close().wait().await.is_clean());
}
