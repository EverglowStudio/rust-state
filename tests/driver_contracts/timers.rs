use super::*;
use futures_util::FutureExt;
use rust_state::{Clock, ManualClock, Store, Subscription, SubscriptionChanges, Subscriptions};

#[test]
fn manual_deadlines_survive_advance_before_first_poll_and_independent_waiter_drop() {
    let clock = ManualClock::new(3);
    let mut first = clock.sleep_until(8);
    let mut second = clock.sleep_until(8);
    let early = clock.sleep_until(5);
    let abandoned = clock.sleep_until(7);
    assert!(first.as_mut().now_or_never().is_none());
    assert!(clock.advance_to(5));
    assert_eq!(early.now_or_never(), Some(()));
    assert!(!clock.advance_to(4));
    assert!(!clock.advance_to(5));
    assert_eq!(clock.now_ms(), 5);
    assert!(clock.advance_to(7));
    drop(abandoned);
    assert!(first.as_mut().now_or_never().is_none());
    assert!(second.as_mut().now_or_never().is_none());
    assert!(clock.advance_to(8));
    assert_eq!(second.now_or_never(), Some(()));
    assert_eq!(first.now_or_never(), Some(()));
    let last = clock.sleep_until(u64::MAX);
    assert!(clock.advance_to(u64::MAX));
    drop(clock);
    assert_eq!(last.now_or_never(), Some(()));
}

#[tokio::test(flavor = "current_thread")]
async fn resumed_writer_uses_one_epoch_for_manual_scheduling_and_commit_time() {
    let mut store = Store::new(Requests::default());
    let restored = store.dispatch_at(50, Input::Send(Action::Barrier));
    assert_eq!((restored.step.seq, restored.step.time_ms), (1, 50));
    let clock = ManualClock::new(4);
    let timer = clock.clone();
    let log = Arc::new(Mutex::new(Vec::new()));
    let seen = log.clone();
    let engine = Engine::from_store(store)
        .unwrap()
        .clock(clock.clone())
        .observe(move |frame| {
            let step = &frame.batch.step;
            seen.lock().unwrap().push((step.seq, step.time_ms));
            Ok(())
        })
        .start(move |_, key, _| {
            let due = timer.sleep_until(9);
            async move {
                due.await;
                Ok(Reply(key, ResultKind::Success))
            }
        })
        .unwrap();
    let mut views = engine.updates();
    assert!(views.next().await.unwrap().unwrap().view.is_empty());
    engine.dispatch(Action::Run(17)).await.unwrap();
    assert!(clock.advance_to(8));
    engine.dispatch(Action::Barrier).await.unwrap();
    assert!(views.next().now_or_never().is_none());
    assert!(clock.advance_to(9));
    assert_eq!(
        views.next().await.unwrap().unwrap().view,
        [(1, Reply(17, ResultKind::Success))]
    );
    assert!(engine.begin_close().wait().await.is_clean());
    assert_eq!(*log.lock().unwrap(), [(2, 54), (3, 58), (4, 59)]);
}

#[test]
fn subscription_generations_fence_a_reopened_source_without_disrupting_another() {
    let mut sources = Subscriptions::default();
    let a = Subscription {
        key: "a",
        generation: 1,
    };
    let b = Subscription {
        key: "b",
        generation: 2,
    };
    let reopened = Subscription {
        key: "a",
        generation: 3,
    };
    assert_eq!(
        sources.reconcile(["b", "a", "b"]),
        SubscriptionChanges {
            stop: vec![],
            start: vec![a.clone(), b.clone()],
        }
    );
    assert_eq!(
        sources.reconcile(["a", "b"]),
        SubscriptionChanges {
            stop: vec![],
            start: vec![]
        }
    );
    assert_eq!(
        sources.reconcile(["b"]),
        SubscriptionChanges {
            stop: vec![a.clone()],
            start: vec![]
        }
    );
    assert!(!sources.is_current(&a));
    assert_eq!(sources.current(&"a"), None);
    assert_eq!(
        sources.reconcile(["a", "b"]),
        SubscriptionChanges {
            stop: vec![],
            start: vec![reopened.clone()]
        }
    );
    assert!(sources.is_current(&b));
    assert!(sources.is_current(&reopened));
    assert!(!sources.is_current(&a));
    assert!(!sources.is_current(&Subscription {
        key: "b",
        generation: 3
    }));
    assert_eq!(
        sources.reconcile([]),
        SubscriptionChanges {
            stop: vec![reopened.clone(), b.clone()],
            start: vec![]
        }
    );
    assert!(!sources.is_current(&reopened));
    assert!(!sources.is_current(&b));
    assert_eq!(
        sources.reconcile(["a"]).start,
        [Subscription {
            key: "a",
            generation: 4
        }]
    );
}

// Only this adversarial source can move backwards. A valid active result
// must still satisfy the same time fence as an ordinary input.
pub(super) struct ScriptClock(pub(super) Mutex<std::vec::IntoIter<u64>>);
impl Clock for ScriptClock {
    fn now_ms(&self) -> u64 {
        self.0.lock().unwrap().next().expect("extra writer sample")
    }

    fn sleep_until(&self, _: u64) -> rust_state::BoxFuture<'static, ()> {
        unreachable!()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_regression_during_an_active_completion_allows_only_one_recovery_sample() {
    let fault = DriverFault {
        id: 1,
        failure: DriverFailure::Invalid(Admission::TimeWentBack),
    };
    for retry in [8, 11] {
        let engine = Engine::builder(Requests::default())
            .clock(ScriptClock(Mutex::new(vec![10, 9, retry].into_iter())))
            .on_driver_failure(recover)
            .start(|_, key, _| async move { Ok(Reply(key, ResultKind::Success)) })
            .unwrap();
        let mut views = engine.updates();
        assert_eq!(views.next().await.unwrap().unwrap().revision, 0);
        engine.dispatch(Action::Run(7)).await.unwrap();
        let result = views.next().await.unwrap();
        let outcome = if retry == 11 {
            assert_eq!(
                result.unwrap().view,
                [(1, Reply(7, ResultKind::Recovery(fault)))]
            );
            Ok(())
        } else {
            assert_eq!(result, Err(ActorError::ExecutorStopped));
            Err(ActorError::ExecutorStopped)
        };
        assert_eq!(
            engine.begin_close().wait().await,
            expected_report(Some(fault), outcome)
        );
    }
}
