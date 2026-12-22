use super::*;
use futures_util::FutureExt;
use rust_runtime::CancellationToken;
use rust_state::TryDispatchError;
use std::cell::Cell;
use tokio::sync::mpsc;

// Each private object is Send, neither Clone nor Sync. Only the receipt key
// and the public view are copyable. There is no recording or external host.
#[derive(Debug)]
struct Private(Cell<u64>);

struct Ledger(Cell<u64>);

impl Feature for Ledger {
    const SCHEMA: &'static str = "private-ledger/v1";
    type Intent = Private;
    type Work = Private;
    type Reply = Private;
    type ExpectedReply = u64;
    type Fact = TaskId;
    type View = u64;
    type Metric = ();

    fn expected(work: &Private) -> u64 {
        work.0.get()
    }
    fn accepts(&self, _: TaskId, key: &u64, reply: &Private) -> bool {
        reply.0.get() == *key
    }
    fn view(&self) -> u64 {
        self.0.get()
    }
    fn reduce(&mut self, input: &Input<Private, Private>, cx: &mut Context<Private, TaskId>) {
        match input {
            Input::Send(value) => {
                let id = cx.run(Private(Cell::new(value.0.get())));
                cx.fact(id);
            }
            Input::Receive { reply, .. } => self.0.set(self.0.get() + reply.0.get()),
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn discarded_tickets_never_withdraw_accepted_writes_and_full_returns_the_original_input() {
    let (entered, mut started) = mpsc::unbounded_channel();
    let engine = Engine::builder(Ledger(Cell::new(0)))
        .mailbox(1)
        .start(move |id, work, cancel| {
            let (release, gate) = tokio::sync::oneshot::channel::<()>();
            entered.send((id, work.0.get(), release)).unwrap();
            async move {
                gate.await.unwrap();
                assert!(!cancel.is_cancelled());
                Ok(work)
            }
        })
        .unwrap();
    let mut views = engine.updates();
    assert_eq!(views.next().await.unwrap().unwrap().view, 0);
    // There is no yield between these two enqueues. The mailbox still has
    // the first submission even after the caller discarded its ticket.
    drop(engine.try_dispatch(Private(Cell::new(11))).unwrap());
    let second = match engine.try_dispatch(Private(Cell::new(13))) {
        Err(TryDispatchError::Full(value)) => value,
        _ => panic!("the first write must still occupy the only slot"),
    };
    assert_eq!(second.0.get(), 13);
    let (id, amount, release) = started.recv().await.unwrap();
    assert_eq!((id, amount), (1, 11));
    release.send(()).unwrap();
    assert_eq!(views.next().await.unwrap().unwrap().view, 11);
    let ticket = engine.try_dispatch(second).unwrap();
    let (id, amount, release) = started.recv().await.unwrap();
    assert_eq!((id, amount), (2, 13));
    // The commit acknowledgement now exists, but the write has not returned.
    drop(ticket);
    assert_eq!(engine.snapshot().unwrap().view, 11);
    release.send(()).unwrap();
    let result = views.next().await.unwrap().unwrap();
    assert_eq!((result.revision, result.view), (2, 24));
    let close = engine.begin_close();
    assert!(
        matches!(engine.try_dispatch(Private(Cell::new(17))), Err(TryDispatchError::Closed(value)) if value.0.get() == 17)
    );
    assert_eq!(close.wait().await, expected_report(None, Ok(())));
    assert!(started.recv().await.is_none());
    assert!(views.next().await.is_none());
}

struct Release(
    TaskId,
    CancellationToken,
    mpsc::UnboundedSender<(TaskId, bool)>,
);
impl Drop for Release {
    fn drop(&mut self) {
        self.2.send((self.0, self.1.is_cancelled())).unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn abandoned_close_waiter_does_not_abandon_cleanup_or_count_a_retired_task_twice() {
    let (released, mut released_rx) = mpsc::unbounded_channel();
    let (started, mut started_rx) = mpsc::unbounded_channel();
    let (finish, gate) = tokio::sync::oneshot::channel();
    let (cleaning, begun) = tokio::sync::oneshot::channel();
    let mut deferred = Some((cleaning, gate));
    let engine = Engine::builder(Requests::default())
        .start(move |id, _, token| {
            let attachment = Release(id, token, released.clone());
            let started = started.clone();
            let cleanup = if id == 2 { deferred.take() } else { None };
            async move {
                let _guard = attachment;
                if let Some((cleaning, gate)) = cleanup {
                    rust_runtime::current_context()
                        .unwrap()
                        .defer_cleanup(async move {
                            cleaning.send(()).unwrap();
                            gate.await.unwrap();
                        })
                        .unwrap();
                }
                started.send(id).unwrap();
                std::future::pending().await
            }
        })
        .unwrap();
    for id in [1, 2] {
        engine.dispatch(Action::Run(7)).await.unwrap();
        assert_eq!(started_rx.recv().await, Some(id));
    }
    let close = engine.begin_close();
    let other = engine.begin_close();
    engine.cleanup(Action::Withdraw(1)).await.unwrap();
    assert_eq!(released_rx.recv().await, Some((1, true)));
    assert!(close.wait().now_or_never().is_none());
    // No other waiter or cancellation request until the resource is released.
    assert_eq!(released_rx.recv().await, Some((2, true)));
    begun.await.unwrap();
    // Dropping the driver future precedes the resource owner's confirmation.
    assert!(other.wait().now_or_never().is_none());
    finish.send(()).unwrap();
    let expected = CloseReport {
        cancelled: 1,
        ..expected_report(None, Ok(()))
    };
    engine.cancel();
    engine.cancel();
    assert_eq!(other.wait().await, expected);
    assert_eq!(close.wait().await, expected);
    assert_eq!(engine.shutdown().await, Ok(()));
    assert!(released_rx.recv().await.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn a_reader_and_a_sender_do_not_extend_the_last_writers_lifetime() {
    let engine = Engine::builder(Requests::default())
        .retain_terminal_view()
        .start(|_, key, _| async move { Ok(Reply(key, ResultKind::Success)) })
        .unwrap();
    let inbox = engine.inbox();
    let mut fast = engine.updates();
    let mut slow = engine.updates();
    assert_eq!(fast.next().await.unwrap().unwrap().revision, 0);
    inbox.dispatch(Action::Run(21)).await.unwrap();
    let terminal = fast.next().await.unwrap().unwrap();
    assert_eq!(terminal.view, [(1, Reply(21, ResultKind::Success))]);
    drop(engine);
    assert!(fast.next().await.is_none());
    assert_eq!(slow.next().await, Some(Ok(terminal)));
    assert!(slow.next().await.is_none());
    assert!(matches!(
        inbox.try_dispatch(Action::Barrier),
        Err(TryDispatchError::Closed(Action::Barrier))
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn ordinary_inputs_blocked_on_capacity_do_not_cross_the_close_fence() {
    let engine = Engine::builder(Requests::default())
        .mailbox(1)
        .start(|_, _, _| async { panic!("ordinary work started after closing") })
        .unwrap();
    let queued = engine.try_dispatch(Action::Run(1)).unwrap();
    let mut blocked = std::pin::pin!(engine.dispatch(Action::Run(2)));
    let mut read =
        std::pin::pin!(engine.request(rust_state::Command::Send(Action::Run(3)), |_, _| ()));
    assert!(futures_util::poll!(&mut blocked).is_pending());
    assert!(futures_util::poll!(&mut read).is_pending());
    let close = engine.begin_close();
    assert_eq!(queued.wait().await, Err(ActorError::Closed));
    let (a, b) = tokio::join!(blocked, read);
    assert_eq!(a, Err(ActorError::Closed));
    assert_eq!(b, Err(ActorError::Closed));
    assert_eq!(engine.cleanup(Action::Barrier).await.unwrap().sequence, 1);
    assert!(close.wait().await.is_clean());
}

#[tokio::test(flavor = "current_thread")]
async fn reset_pairs_an_unchanged_snapshot_with_the_last_event_of_its_commit() {
    struct Lines(u64);
    impl Feature for Lines {
        const SCHEMA: &'static str = "lines/v1";
        type Intent = u64;
        type ExpectedReply = ();
        type Reply = ();
        type Work = ();
        type Fact = u64;
        type View = u64;
        type Metric = ();
        fn expected(_: &()) {}
        fn accepts(&self, _: TaskId, _: &(), _: &()) -> bool {
            false
        }
        fn view(&self) -> u64 {
            self.0
        }
        fn reduce(&mut self, input: &Input<u64, ()>, cx: &mut Context<(), u64>) {
            if let Input::Send(value) = input {
                self.0 = *value;
                cx.fact(*value);
                cx.fact(value + 1);
            }
        }
    }
    use rust_state::Event;
    let engine = Engine::builder(Lines(0))
        .events(std::num::NonZeroUsize::new(2).unwrap())
        .start(|_, _, _| async { unreachable!() })
        .unwrap();
    let mut prior = engine.observe().await.unwrap();
    engine.dispatch(4).await.unwrap();
    engine.dispatch(4).await.unwrap();
    assert_eq!(
        prior.facts.as_mut().unwrap().next().await,
        Some(Event::Gap {
            after: 0,
            through: 2
        })
    );
    let mut reset = engine.observe().await.unwrap();
    assert_eq!(
        (
            reset.snapshot.view,
            reset.snapshot.revision,
            reset.event_cursor
        ),
        (4, 1, 4)
    );
    // Commit before the new reader first polls either stream.
    engine.dispatch(9).await.unwrap();
    assert_eq!(reset.changes.next().await.unwrap().unwrap().revision, 2);
    let mut facts = reset.facts.take().unwrap();
    assert_eq!(
        facts.next().await,
        Some(Event::Item {
            cursor: 5,
            value: 9
        })
    );
    assert_eq!(
        facts.next().await,
        Some(Event::Item {
            cursor: 6,
            value: 10
        })
    );
    assert!(engine.begin_close().wait().await.is_clean());
    assert!(facts.next().await.is_none());
}

#[tokio::test]
async fn close_during_registration_retires_even_the_unstarted_tail_of_a_batch() {
    use std::time::Duration;
    let (entered, mut started) = mpsc::unbounded_channel();
    let (release, continue_building) = std::sync::mpsc::channel();
    let engine = std::thread::spawn(move || {
        Engine::builder(Requests::default()).start(move |id, work, token| {
            entered.send((id, work, token)).unwrap();
            continue_building
                .recv_timeout(Duration::from_secs(2))
                .unwrap();
            async { panic!("a refused driver must never be polled") }
        })
    })
    .join()
    .unwrap()
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut request = std::pin::pin!(engine.dispatch(Action::Pair));
        assert!(futures_util::poll!(&mut request).is_pending());
        let (id, work, token) = started.recv().await.unwrap();
        assert_eq!((id, work), (1, 1));
        engine.cancel();
        release.send(()).unwrap();
        assert_eq!(request.await, Err(ActorError::Cancelled));
        let closed = engine.begin_close().wait().await;
        assert_eq!(
            closed,
            CloseReport {
                cancelled: 2,
                ..expected_report(None, Ok(()))
            }
        );
        assert!(token.is_cancelled());
        assert!(started.recv().await.is_none());
    })
    .await
    .unwrap();
}
