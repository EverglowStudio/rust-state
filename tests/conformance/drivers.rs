use super::*;
use futures_util::{FutureExt, StreamExt};
use rust_state::{
    Admission, Clock, Disposition, Effect, Engine, Hub, ManualClock, Operation, OperationContext,
    OperationError, OperationStep, Store, TaskRef, Transition, TransitionOf, run_operation,
};
use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Default)]
struct SerialRequest(u64);

impl Operation for SerialRequest {
    const SCHEMA: &'static str = "conformance/serial/v1";
    type Intent = Intent;
    type Reply = Reply;
    type ExpectedReply = u8;
    type Work = u8;
    type Output = bool;
    type Fact = Fact;
    type Metric = bool;
    fn expected(key: &u8) -> u8 {
        *key
    }
    fn accepts(&self, _: TaskId, key: &u8, reply: &Reply) -> bool {
        reply.key == *key
    }
    fn metrics(&self, input: &Input<Intent, Reply>, _: &Step<u8, Fact>) -> Vec<bool> {
        match input {
            Input::Receive { reply, .. } => vec![reply.accepted],
            _ => vec![],
        }
    }
    fn reduce(
        &mut self,
        input: &Input<Intent, Reply>,
        cx: &mut OperationContext<Fact>,
    ) -> OperationStep<u8, bool> {
        match *input {
            Input::Send(Intent::Start(key)) => {
                self.0 = cx.now_ms();
                OperationStep::Continue(key)
            }
            Input::Send(_) => OperationStep::Finish(false),
            Input::Receive { reply, .. } => {
                cx.fact(Fact::Completed(cx.now_ms() - self.0));
                OperationStep::Finish(reply.accepted)
            }
        }
    }
}

const START: Input<Intent, Reply> = Input::Send(Intent::Start(7));

fn finish(reply: Reply) -> Input<Intent, Reply> {
    Input::Receive { id: 1, reply }
}

// Explicitly specify task number, timestamps, view, metrics and fact order.
// The first work item is required even though it leaves the public view alone.
fn script(accepted: bool) -> [TransitionOf<Request>; 2] {
    [
        Transition {
            input: START,
            step: Step {
                seq: 1,
                time_ms: 10,
                admission: Admission::Applied,
                effects: vec![Effect::Run { id: 1, work: 7 }],
                facts: vec![],
            },
            view: None,
            metrics: vec![],
        },
        Transition {
            input: finish(Reply { key: 7, accepted }),
            step: Step {
                seq: 2,
                time_ms: 14,
                admission: Admission::Applied,
                effects: vec![],
                facts: vec![Fact::Completed(4)],
            },
            view: Some(accepted),
            metrics: vec![accepted],
        },
    ]
}

#[tokio::test(flavor = "current_thread")]
async fn same_two_steps_through_every_driver() {
    for accepted in [false, true] {
        let expected = script(accepted);
        let mut store = Store::new(Request::default());
        let mut hub = Hub::new(Request::default());
        hub.enable_metrics(true);
        for (i, want) in expected.iter().enumerate() {
            let input = want.input.clone();
            assert_eq!(store.dispatch_at(want.step.time_ms, input.clone()), *want);
            let batch = hub.apply(input, want.step.time_ms);
            assert_eq!(batch.changed, i == 1);
            assert_eq!(batch.revision, i as u64);
            assert_eq!(batch.into_transition(), *want);
        }
        assert!(store.pending().is_empty() && hub.pending().is_empty());

        let clock = ManualClock::new(10);
        let owner = super::calls::recording(clock.clone());
        let (sender, source) = tokio::sync::oneshot::channel();
        let mut ticket = super::calls::fetch(&owner, Some(source));
        assert_eq!(ticket.id(), Some(1));
        assert!(ticket.wait.as_mut().now_or_never().is_none());
        assert!(clock.advance_to(14));
        let result = Reply { key: 7, accepted };
        sender.send(result).unwrap();
        assert_eq!(ticket.wait.await, Ok(result));
        #[cfg(feature = "qa")]
        {
            let tape = owner.lock().unwrap().finish_recording().unwrap().unwrap();
            assert!(
                tape.full_oracle()
                    .unwrap()
                    .transitions()
                    .eq(expected.iter())
            );
            tape.replay().unwrap();
        }

        let clock = ManualClock::new(10);
        let builder = Engine::builder(Request::default()).clock(clock.clone());
        #[cfg(feature = "qa")]
        let builder = builder.record(rust_state::QaMode::Full, limits(2)).unwrap();
        let engine = builder
            .external(8, |_| Some(3), NonZeroUsize::new(1).unwrap())
            .start(|_, _, _| async { unreachable!() })
            .unwrap();
        let mut reader = engine.updates();
        assert_eq!(reader.next().await.unwrap().unwrap().view, None);
        let started = engine.dispatch(Intent::Start(7)).await.unwrap();
        assert_eq!(
            (started.sequence, started.revision, started.pending_revision),
            (1, 0, 1)
        );
        assert!(reader.next().now_or_never().is_none());
        let task = TaskRef {
            session: 8,
            generation: 3,
            id: 1,
        };
        assert_eq!(engine.pending().tasks[&1], task);
        assert!(clock.advance_to(14));
        let completed = engine.complete(task, result).await.unwrap();
        assert_eq!(
            (
                completed.sequence,
                completed.revision,
                completed.pending_revision
            ),
            (2, 1, 2)
        );
        assert_eq!(completed.facts, [Fact::Completed(4)]);
        assert_eq!(reader.next().await.unwrap().unwrap().view, Some(accepted));
        assert!(engine.acknowledge(task));
        #[cfg(feature = "qa")]
        {
            let tape = engine.finish_recording().await.unwrap().unwrap();
            assert!(
                tape.full_oracle()
                    .unwrap()
                    .transitions()
                    .eq(expected.iter())
            );
            tape.replay().unwrap();
        }
        #[cfg(not(feature = "qa"))]
        engine.shutdown().await.unwrap();

        let mut times = [10, 14].into_iter();
        let mut trace = Vec::new();
        let mut guarded = Vec::new();
        let outcome = run_operation(
            SerialRequest::default(),
            Intent::Start(7),
            (),
            |(), key| async move {
                assert_eq!(key, 7);
                Ok::<_, ()>(((), result))
            },
            || (times.next().unwrap(), Some(())),
            |_, _| Ok(()),
            |_, batch, _| {
                trace.push(Transition {
                    input: batch.input.clone(),
                    step: batch.step.clone(),
                    view: batch.view,
                    metrics: batch.metrics.clone(),
                });
                guarded.push(batch.metrics.clone());
                Ok(())
            },
        )
        .await;
        assert_eq!(outcome, Ok((accepted, ())));
        assert_eq!(trace, expected);
        assert_eq!(guarded, [vec![], vec![accepted]]);
    }
}

#[test]
fn rejected_inputs_never_advance_time_or_consume_the_slot() {
    use Admission::*;
    let mut store = Store::new(Request::default());
    let mut hub = Hub::new(Request::default());
    hub.enable_metrics(true);
    let rows = [
        (
            10,
            START,
            Applied,
            10,
            vec![Effect::Run { id: 1, work: 7 }],
            vec![],
        ),
        (9, finish(GOOD), TimeWentBack, 10, vec![], vec![]),
        (
            50,
            Input::Receive {
                id: 99,
                reply: GOOD,
            },
            UnknownTask,
            10,
            vec![],
            vec![],
        ),
        (20, finish(WRONG), InvalidReply, 10, vec![], vec![]),
        (
            11,
            Input::Send(Intent::Withdraw(1)),
            Applied,
            11,
            vec![Effect::Cancel { id: 1 }],
            vec![Fact::Withdrawn],
        ),
        (
            12,
            START,
            Applied,
            12,
            vec![Effect::Run { id: 2, work: 7 }],
            vec![],
        ),
        (13, finish(GOOD), Stale, 12, vec![], vec![]),
        (
            14,
            Input::Receive { id: 2, reply: GOOD },
            Applied,
            14,
            vec![],
            vec![Fact::Completed(2)],
        ),
        (
            15,
            Input::Receive { id: 2, reply: GOOD },
            Stale,
            14,
            vec![],
            vec![],
        ),
    ];
    for (i, (time, input, admission, clock, effects, facts)) in rows.into_iter().enumerate() {
        let step = Step {
            seq: i as u64 + 1,
            time_ms: time,
            admission,
            effects,
            facts,
        };
        let want = Transition {
            input: input.clone(),
            step,
            view: (i >= 7).then_some(true),
            metrics: if i == 7 { vec![true] } else { vec![] },
        };
        assert_eq!(store.dispatch_at(time, input.clone()), want);
        let batch = hub.apply(input, time);
        assert_eq!(batch.changed, i == 7);
        assert_eq!(batch.into_transition(), want);
        for state in [&store, hub.store()] {
            assert_eq!(state.time_ms(), clock);
            let expected = &[1, 1, 1, 1, 0, 2, 2, 0, 0][i];
            assert_eq!(
                state.pending().iter().copied().collect::<Vec<_>>(),
                if *expected == 0 {
                    vec![]
                } else {
                    vec![*expected]
                }
            );
        }
    }
}

// A faulty time source is injected separately from the strictly monotone ManualClock.
#[derive(Clone)]
struct Reversible(Arc<AtomicU64>);
impl Clock for Reversible {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
    fn sleep_until(&self, _: u64) -> rust_state::BoxFuture<'static, ()> {
        unreachable!()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn host_can_correct_a_receipt_and_retry_a_full_handoff() {
    let clock = Reversible(Arc::new(AtomicU64::new(10)));
    let engine = Engine::builder(Request::default())
        .clock(clock.clone())
        .external(5, |_| Some(6), NonZeroUsize::new(1).unwrap())
        .start(|_, _, _| async { unreachable!() })
        .unwrap();
    engine.dispatch(Intent::Start(7)).await.unwrap();
    let task = TaskRef {
        session: 5,
        generation: 6,
        id: 1,
    };
    let stale = TaskRef {
        generation: 5,
        ..task
    };
    assert_eq!(
        engine.complete(stale, GOOD).await.unwrap().disposition,
        Some(Disposition::WrongSource)
    );
    clock.0.store(8, Ordering::SeqCst);
    assert_eq!(
        engine.complete(task, GOOD).await.unwrap().admission,
        Admission::TimeWentBack
    );
    clock.0.store(14, Ordering::SeqCst);
    assert_eq!(
        engine.complete(task, WRONG).await.unwrap().admission,
        Admission::InvalidReply
    );
    assert_eq!(engine.disposition(task), Disposition::Outstanding);
    assert_eq!(
        engine.complete(task, GOOD).await.unwrap().facts,
        [Fact::Completed(4)]
    );
    assert_eq!(
        engine.complete(task, GOOD).await.unwrap().disposition,
        Some(Disposition::Duplicate)
    );
    assert_eq!(
        engine.complete(task, WRONG).await.unwrap().disposition,
        Some(Disposition::Conflict)
    );
    let busy = engine.dispatch(Intent::Start(7)).await.unwrap();
    assert_eq!(busy.admission, Admission::Busy);
    assert_eq!(busy.sequence, 4);
    assert!(engine.acknowledge(task));
    assert_eq!(engine.dispatch(Intent::Start(7)).await.unwrap().sequence, 5);
    let next = TaskRef { id: 2, ..task };
    assert_eq!(
        engine.complete(task, GOOD).await.unwrap().disposition,
        Some(Disposition::Retired)
    );
    assert_eq!(engine.disposition(next), Disposition::Outstanding);
    engine.complete(next, GOOD).await.unwrap();
    assert!(engine.acknowledge(next));
    assert!(engine.begin_close().wait().await.is_clean());
}

#[test]
fn serial_guard_blocks_io_or_result_and_mismatched_reply_never_reaches_the_guard() {
    use std::cell::Cell;
    for (revoke_after, reply, error, expected_starts, expected_guards) in [
        (1, GOOD, OperationError::Aborted("revoked"), 0, 1),
        (2, GOOD, OperationError::Aborted("revoked"), 1, 2),
        (
            0,
            WRONG,
            OperationError::Rejected(Admission::InvalidReply),
            1,
            1,
        ),
    ] {
        let starts = Cell::new(0);
        let mut guards = 0;
        let mut committed = Vec::new();
        let attempt = run_operation(
            SerialRequest::default(),
            Intent::Start(7),
            (),
            |(), key| {
                starts.set(starts.get() + 1);
                assert_eq!(key, 7);
                async move { Ok(((), reply)) }
            },
            || (0, Some(())),
            |_, _| {
                guards += 1;
                if guards == revoke_after {
                    Err("revoked")
                } else {
                    Ok(())
                }
            },
            |_, batch, _| {
                committed.push(batch.metrics.clone());
                Ok(())
            },
        );
        assert_eq!(attempt.now_or_never(), Some(Err(error)));
        assert_eq!(starts.get(), expected_starts);
        assert_eq!(guards, expected_guards);
        assert_eq!(committed, vec![Vec::<bool>::new(); expected_starts]);
    }
}

#[test]
fn serial_interruption_drops_private_io_without_fabricating_a_completion() {
    let (tx, rx) = tokio::sync::oneshot::channel::<Reply>();
    let mut commits = Vec::new();
    let mut attempt = Box::pin(run_operation(
        SerialRequest::default(),
        Intent::Start(7),
        rx,
        |mut receiver, _| async move {
            let reply = (&mut receiver).await.unwrap();
            Ok::<_, ()>((receiver, reply))
        },
        || (0, None::<()>),
        |_, _| Ok(()),
        |_, batch, _| {
            commits.push(batch.view);
            Ok(())
        },
    ));
    assert!(attempt.as_mut().now_or_never().is_none());
    assert!(!tx.is_closed());
    drop(attempt);
    assert!(tx.is_closed());
    assert_eq!(commits, [None]);
}

#[test]
fn serial_denial_finishes_without_scheduling_work() {
    let attempt = run_operation(
        SerialRequest::default(),
        Intent::Deny,
        (),
        |(), _| async { panic!("denial started I/O") },
        || (0, None::<()>),
        |_, _| Ok::<_, ()>(()),
        |_, batch, _| {
            assert!(batch.step.effects.is_empty());
            Ok(())
        },
    );
    assert_eq!(attempt.now_or_never(), Some(Ok((false, ()))));
}
