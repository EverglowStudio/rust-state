use futures_util::FutureExt;
use rust_state::{
    Admission, Batch, Effect, Input, Metrics, Mismatch, Operation, OperationContext,
    OperationError, OperationStep, Recorder, Serial, Step, Store, TaskId, TransitionOf,
    run_operation,
};
use std::{error::Error, num::NonZeroUsize};
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Intent {
    Start,
    Idle,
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

impl Operation for Transfer {
    type ExpectedReply = ();
    fn expected(_: &Self::Work) {}
    const SCHEMA: &'static str = "transfer/v1";
    type Intent = Intent;
    type Work = Work;
    type Reply = Reply;
    type Fact = ();
    type Output = bool;
    type Metric = &'static str;

    fn accepts(&self, _: TaskId, _: &Self::ExpectedReply, reply: &Reply) -> bool {
        matches!(
            (self, reply),
            (Self::Writing, Reply::Saved(_)) | (Self::Reading, Reply::Found(_))
        )
    }

    fn reduce(
        &mut self,
        input: &Input<Intent, Reply>,
        _: &mut OperationContext<()>,
    ) -> OperationStep<Work, bool> {
        match *input {
            Input::Send(Intent::Idle) => OperationStep::Finish(false),
            Input::Send(Intent::Start) => {
                *self = Self::Writing;
                OperationStep::Continue(Work::Write)
            }
            Input::Receive {
                reply: Reply::Saved(key),
                ..
            } => {
                *self = Self::Reading;
                OperationStep::Continue(Work::Read(key))
            }
            Input::Receive {
                reply: Reply::Found(found),
                ..
            } => {
                *self = Self::Done(found);
                OperationStep::Finish(found)
            }
        }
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

fn record() -> Recorder<Serial<Transfer>> {
    Recorder::new(Serial::new(Transfer::Ready), NonZeroUsize::new(3).unwrap())
}

async fn submit(
    mut dispatch: impl FnMut(Input<Intent, Reply>) -> TransitionOf<Serial<Transfer>> + Send,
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
        Transfer::Ready,
        Intent::Start,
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
        || (0, Some(())),
        |_, _| Ok(()),
        |_, batch, _| {
            let tx = dispatch(batch.input.clone());
            assert_eq!(tx.step, batch.step);
            assert_eq!(tx.view, batch.view);
            assert_eq!(tx.metrics, batch.metrics);
            sink.extend(batch.metrics.clone());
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
    let mut store = Store::new(Serial::new(Transfer::Ready));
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
        Transfer::Ready,
        Intent::Start,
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
        || (0, Some(())),
        |_, _| Ok(()),
        |_, batch, _| {
            let tx = recorder.dispatch(batch.input.clone());
            assert_eq!(tx.step, batch.step);
            events.extend(batch.metrics.clone());
            Ok::<_, ()>(())
        },
    );
    // Poll once to the deterministic gate, then drop the pending future.
    assert!(operation.now_or_never().is_none());
    assert!(release.send(()).is_err());
    assert_eq!(events, ["started", "saved", "reading"]);
    let tape = recorder.finish();
    assert_eq!(tape.replay().unwrap_err().mismatch, Mismatch::Unfinished(2));
    assert_eq!(
        tape.replay_prefix(&[2], &[]).unwrap().state,
        Transfer::Reading
    );
    assert_eq!(writes, 1);
}

#[test]
fn a_guard_can_stop_the_next_task_or_reject_an_empty_batch() {
    for intent in [Intent::Start, Intent::Idle] {
        let mut calls = Vec::new();
        let mut published = Vec::new();
        let result = run_operation(
            Transfer::Ready,
            intent,
            &mut calls,
            |calls, work| async move {
                calls.push(work);
                Ok((calls, Reply::Saved(7)))
            },
            || (0, Some(())),
            |state, _| {
                if *state == Transfer::Writing {
                    Ok(())
                } else {
                    Err("expired")
                }
            },
            |_, batch, _| {
                published.extend_from_slice(&batch.metrics);
                Ok(())
            },
        )
        .now_or_never();
        assert_eq!(result, Some(Err(OperationError::Aborted("expired"))));
        assert_eq!(calls.len(), usize::from(intent == Intent::Start));
        assert_eq!(
            published,
            if intent == Intent::Start {
                vec!["started"]
            } else {
                vec![]
            }
        );
    }
}

#[test]
fn driver_errors_and_invalid_replies_are_not_successes() {
    let result = run_operation(
        Transfer::Ready,
        Intent::Start,
        (),
        |(), _| async { Err(std::io::Error::other("private detail")) },
        || (0, None::<()>),
        |_, _| Ok(()),
        |_, _, _| Ok(()),
    )
    .now_or_never();
    let error = result.unwrap().unwrap_err();
    assert_eq!(error.source().unwrap().to_string(), "private detail");
    assert!(!format!("{error} {error:?}").contains("private detail"));
    let mut events = Vec::new();
    let result = run_operation(
        Transfer::Ready,
        Intent::Start,
        (),
        |(), _| async { Ok(((), Reply::Found(true))) },
        || (0, Some(())),
        |_, _| Ok::<_, ()>(()),
        |_, batch, _| {
            events.extend_from_slice(&batch.metrics);
            Ok(())
        },
    )
    .now_or_never();
    assert_eq!(
        result,
        Some(Err(OperationError::Rejected(Admission::InvalidReply)))
    );
    assert_eq!(events, ["started"]);
}

#[test]
fn pure_adapter_cannot_start_a_second_write_with_one_pending() {
    let mut store = Store::new(Serial::new(Transfer::Ready));
    let _ = store.send(Intent::Start);
    let busy = store.send(Intent::Start);
    assert!(busy.step.effects.is_empty() && busy.metrics.is_empty());
    assert_eq!(store.pending().len(), 1);
    assert_eq!(
        store.receive(1, Reply::Found(true)).step.admission,
        Admission::InvalidReply
    );
    let _ = store.receive(1, Reply::Saved(9));
    assert_eq!(store.receive(2, Reply::Found(false)).view, Some(false));
    assert!(store.pending().is_empty());
}

#[test]
fn invalid_reply_or_clock_retires_owned_evidence_before_the_caller_continues() {
    use std::{cell::Cell, rc::Rc};
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Evidence(Rc<Cell<u8>>);
    impl Drop for Evidence {
        fn drop(&mut self) {
            // Destructors may start another operation. There is no writer lock
            // or borrowed caller store around this release.
            let nested = run_operation(
                Transfer::Ready,
                Intent::Idle,
                (),
                |(), _| async { panic!("immediate refusal started I/O") },
                || (0, None::<()>),
                |_, _| Ok::<_, ()>(()),
                |_, _, _| Ok(()),
            );
            assert_eq!(nested.now_or_never(), Some(Ok((false, ()))));
            self.0.set(self.0.get() + 1);
        }
    }
    struct Lease(Rc<Cell<u8>>);
    // Neither the live work nor the owner is Clone or Sync.
    struct Live(Rc<Cell<u8>>);
    impl Operation for Lease {
        type Intent = ();
        type Reply = ();
        type Work = Live;
        type Fact = ();
        type Metric = ();
        type ExpectedReply = Evidence;
        type Output = ();
        const SCHEMA: &'static str = "reentrant/v1";
        fn expected(work: &Live) -> Evidence {
            Evidence(work.0.clone())
        }
        fn accepts(&self, _: TaskId, _: &Evidence, _: &()) -> bool {
            false
        }
        fn reduce(
            &mut self,
            input: &Input<(), ()>,
            _: &mut OperationContext<()>,
        ) -> OperationStep<Live, ()> {
            assert!(matches!(input, Input::Send(())));
            OperationStep::Continue(Live(self.0.clone()))
        }
    }
    for (reply_time, rejection) in [(9, Admission::TimeWentBack), (10, Admission::InvalidReply)] {
        let drops = Rc::new(Cell::new(0));
        let mut times = [10, reply_time].into_iter();
        let mut commits = Vec::new();
        let attempt = run_operation(
            Lease(drops.clone()),
            (),
            (),
            |(), _| async { Ok::<_, ()>(((), ())) },
            || (times.next().unwrap(), Some(())),
            |_, _| Ok(()),
            |_, batch, _| {
                commits.push(batch.step.seq);
                Ok(())
            },
        );
        assert_eq!(
            attempt.now_or_never(),
            Some(Err(OperationError::Rejected(rejection)))
        );
        assert_eq!(commits, [1]);
        assert_eq!(drops.get(), 1);
        assert_eq!(Rc::strong_count(&drops), 1);
    }
}
