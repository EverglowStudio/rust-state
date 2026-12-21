use futures_util::FutureExt;
use rust_state::{
    Admission, Batch, Context, Effect, Feature, Input, Metrics, Mismatch, OperationError, Recorder,
    Step, Store, TaskId, TransitionOf, run_operation,
};
use std::{error::Error, num::NonZeroUsize};
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Intent {
    Start,
    Idle,
    Parallel,
    Cancel,
    Premature,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Work {
    Write,
    Read(u32),
}

#[derive(Clone, Debug, PartialEq)]
enum Reply {
    Saved(u32),
    Found(bool),
}

#[derive(Clone, Debug, PartialEq)]
enum Transfer {
    Ready,
    Writing,
    Reading,
    Done(bool),
}

impl Feature for Transfer {
    type ExpectedReply = ();
    fn expected(_: &Self::Work) {}
    const SCHEMA: &'static str = "transfer/v1";
    type Intent = Intent;
    type Work = Work;
    type Reply = Reply;
    type Fact = ();
    type View = Option<bool>;
    type Metric = &'static str;

    fn view(&self) -> Self::View {
        match self {
            Self::Done(found) => Some(*found),
            _ => None,
        }
    }

    fn accepts(&self, _: TaskId, _: &Self::ExpectedReply, reply: &Reply) -> bool {
        matches!(
            (self, reply),
            (Self::Writing, Reply::Saved(_)) | (Self::Reading, Reply::Found(_))
        )
    }

    fn reduce(&mut self, input: &Input<Intent, Reply>, cx: &mut Context<Work, ()>) {
        *self = match *input {
            Input::Send(Intent::Idle) => Self::Ready,
            Input::Send(Intent::Premature) => {
                cx.run(Work::Write);
                Self::Done(true)
            }
            Input::Send(intent) => {
                let id = cx.run(Work::Write);
                match intent {
                    Intent::Parallel => {
                        cx.run(Work::Write);
                    }
                    Intent::Cancel => cx.cancel(id),
                    _ => {}
                }
                Self::Writing
            }
            Input::Receive {
                reply: Reply::Saved(key),
                ..
            } => {
                cx.run(Work::Read(key));
                Self::Reading
            }
            Input::Receive {
                reply: Reply::Found(found),
                ..
            } => Self::Done(found),
        };
    }

    fn metrics(&self, _: &Input<Intent, Reply>, _: &Step<Work, ()>) -> Vec<Self::Metric> {
        match self {
            Self::Ready => vec![],
            Self::Writing => vec!["started"],
            Self::Reading => vec!["saved", "reading"],
            Self::Done(_) => vec!["finished"],
        }
    }
}

fn record() -> Recorder<Transfer> {
    Recorder::new(Transfer::Ready, NonZeroUsize::new(3).unwrap())
}

async fn submit(
    dispatch: impl FnMut(Input<Intent, Reply>) -> TransitionOf<Transfer> + Send,
    calls: &mut Vec<Work>,
    sink: &mut Metrics<&'static str>,
) {
    // Neither clonable nor part of the feature, its work or its replies.
    struct Payload(Vec<u8>);
    struct Driver<'a> {
        calls: &'a mut Vec<Work>,
        payload: Option<Payload>,
        stored: Option<Payload>,
        result: Option<Payload>,
    }
    let mut driver = Driver {
        calls,
        payload: Some(Payload(vec![10, 20, 30])),
        stored: None,
        result: None,
    };
    let operation = run_operation(
        Intent::Start,
        dispatch,
        &mut driver,
        |io, work| async move {
            io.calls.push(work);
            let reply = match work {
                Work::Write => {
                    io.stored = io.payload.take();
                    Reply::Saved(42)
                }
                Work::Read(42) => {
                    io.result = io.stored.take();
                    Reply::Found(io.result.is_some())
                }
                Work::Read(_) => panic!("wrong key"),
            };
            Ok((io, reply))
        },
        |events| {
            sink.extend(events);
            Ok::<_, ()>(())
        },
    );
    let (found, io) = operation.await.unwrap();
    assert!(found);
    assert_eq!(io.result.take().unwrap().0, [10, 20, 30]);
}

fn require_send(future: impl Future<Output = ()> + Send) {
    future
        .now_or_never()
        .expect("fixture completes in one poll");
}

#[test]
fn live_and_qa_drive_actual_replies_and_collect_every_step_once() {
    let mut calls = Vec::new();
    let mut sink = Metrics::new(NonZeroUsize::new(4).unwrap());
    sink.set_enabled(true);
    let mut store = Store::new(Transfer::Ready);
    require_send(submit(|input| store.dispatch(input), &mut calls, &mut sink));
    assert_eq!(calls, [Work::Write, Work::Read(42)]);
    assert!(store.pending().is_empty());
    let expected = Batch {
        events: vec!["started", "saved", "reading", "finished"],
        dropped: 0,
    };
    assert_eq!(sink.drain(), expected);

    calls.clear();
    let mut recorder = record();
    require_send(submit(
        |input| recorder.dispatch(input),
        &mut calls,
        &mut sink,
    ));
    let tape = recorder.finish();
    let steps: Vec<_> = tape.transitions().collect();
    assert_eq!(steps.len(), 3);
    assert_eq!(steps[0].input, Input::Send(Intent::Start));
    for (pair, reply) in steps.windows(2).zip([Reply::Saved(42), Reply::Found(true)]) {
        let [Effect::Run { id, .. }] = pair[0].step.effects.as_slice() else {
            panic!("expected one task");
        };
        assert_eq!(pair[1].input, Input::Receive { id: *id, reply });
    }
    assert_eq!(sink.drain(), expected);
    assert_eq!(tape.replay().unwrap(), *store.state());
    assert_eq!(calls, [Work::Write, Work::Read(42)]);
    assert!(sink.drain().events.is_empty());
}

#[test]
fn dropping_the_waiter_cancels_the_current_read_after_the_write() {
    let mut recorder = record();
    let mut events = Vec::new();
    let (release, wait) = oneshot::channel::<()>();
    let mut writes = 0;
    let operation = run_operation(
        Intent::Start,
        |input| recorder.dispatch(input),
        (wait, &mut writes),
        |(mut wait, writes), work| async move {
            let reply = match work {
                Work::Write => {
                    *writes += 1;
                    Reply::Saved(7)
                }
                Work::Read(7) => {
                    (&mut wait).await.unwrap();
                    Reply::Found(true)
                }
                Work::Read(_) => panic!("wrong key"),
            };
            Ok(((wait, writes), reply))
        },
        |batch| {
            events.extend(batch);
            Ok::<_, ()>(())
        },
    );
    // Poll once to the deterministic gate, then drop the pending future.
    assert!(operation.now_or_never().is_none());
    assert!(release.send(()).is_err());
    assert_eq!(events, ["started", "saved", "reading"]);
    let tape = recorder.finish();
    assert_eq!(tape.replay().unwrap_err().mismatch, Mismatch::Unfinished(2));
    assert_eq!(tape.replay_prefix(&[2], &[]).unwrap(), Transfer::Reading);
    assert_eq!(writes, 1);
}

#[test]
fn a_guard_can_stop_the_next_task_or_reject_an_empty_batch() {
    for intent in [Intent::Start, Intent::Idle] {
        let mut store = Store::new(Transfer::Ready);
        let mut calls = Vec::new();
        let result = run_operation(
            intent,
            |input| store.dispatch(input),
            &mut calls,
            |calls, work| async move {
                calls.push(work);
                Ok((calls, Reply::Saved(7)))
            },
            |batch| {
                if batch == ["started"] {
                    Ok(())
                } else {
                    Err("expired")
                }
            },
        )
        .now_or_never();
        assert_eq!(result, Some(Err(OperationError::Aborted("expired"))));
        assert_eq!(calls.len(), usize::from(intent == Intent::Start));
    }
}

#[test]
fn driver_errors_and_invalid_replies_are_not_successes() {
    let mut store = Store::new(Transfer::Ready);
    let result = run_operation(
        Intent::Start,
        |input| store.dispatch(input),
        (),
        |(), _| async { Err(std::io::Error::other("private detail")) },
        |_| Ok(()),
    )
    .now_or_never();
    let error = result.unwrap().unwrap_err();
    assert_eq!(error.source().unwrap().to_string(), "private detail");
    assert!(!format!("{error} {error:?}").contains("private detail"));
    let mut store = Store::new(Transfer::Ready);
    let result = run_operation(
        Intent::Start,
        |input| store.dispatch(input),
        (),
        |(), _| async { Ok(((), Reply::Found(true))) },
        |_| Ok::<_, ()>(()),
    )
    .now_or_never();
    assert_eq!(
        result,
        Some(Err(OperationError::Rejected(Admission::InvalidReply)))
    );
    assert_eq!(store.pending().len(), 1);
}

#[test]
fn malformed_serial_steps_never_start_the_driver() {
    for (intent, error) in [
        (Intent::Idle, OperationError::Unfinished),
        (Intent::Parallel, OperationError::InvalidEffects),
        (Intent::Cancel, OperationError::InvalidEffects),
        (Intent::Premature, OperationError::InvalidEffects),
    ] {
        let mut store = Store::new(Transfer::Ready);
        let result = run_operation(
            intent,
            |input| store.dispatch(input),
            (),
            |(), _| async { panic!("unexpected work") },
            |_| Ok::<_, ()>(()),
        )
        .now_or_never();
        assert_eq!(result, Some(Err(error)));
    }
}
