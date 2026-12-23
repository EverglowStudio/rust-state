//! Tests for R4: logical-clock [`DebounceSlot`] (pure + runtime `ManualClock` /
//! `MonotonicClock` adapters) and [`Calls`] scoped out-of-lock revocation with
//! deterministic Drop-reentrancy verification.

use rust_state::{
    Admission, Context, DebounceDeadline, DebounceSlot, Effect, Feature, Input, Store, TaskId,
    TestStore,
};

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
enum SearchIntent {
    Edit(String),
    Reset,
    SubmitNow,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
struct SearchState {
    debounce: DebounceSlot<String>,
    committed: Vec<String>,
}

impl Default for SearchState {
    fn default() -> Self {
        Self {
            debounce: DebounceSlot::new(250),
            committed: Vec::new(),
        }
    }
}

impl Feature for SearchState {
    const SCHEMA: &'static str = "r4-debounce/v1";
    type Intent = SearchIntent;
    type Reply = ();
    type Work = DebounceDeadline;
    type ExpectedReply = DebounceDeadline;
    type Fact = String;
    type View = Vec<String>;
    type Metric = ();

    fn expected(work: &DebounceDeadline) -> DebounceDeadline {
        *work
    }
    fn accepts(&self, id: TaskId, _: &DebounceDeadline, _: &()) -> bool {
        self.debounce.is_active(id)
    }
    fn view(&self) -> Vec<String> {
        self.committed.clone()
    }
    fn reduce(
        &mut self,
        input: &Input<SearchIntent, ()>,
        cx: &mut Context<DebounceDeadline, String>,
    ) {
        match input {
            Input::Send(SearchIntent::Edit(query)) => {
                self.debounce
                    .schedule(query.clone(), cx, |deadline| deadline);
            }
            Input::Send(SearchIntent::Reset) => {
                self.debounce.cancel(cx);
            }
            Input::Send(SearchIntent::SubmitNow) => {
                if let Some(query) = self.debounce.flush(cx) {
                    self.committed.push(query.clone());
                    cx.fact(query);
                }
            }
            Input::Receive { id, .. } => {
                if let Some(query) = self.debounce.fire(*id, cx, |deadline| deadline) {
                    self.committed.push(query.clone());
                    cx.fact(query);
                }
            }
        }
    }
}

#[test]
fn pure_debounce_slot_coalesces_cancels_flushes_and_enforces_logical_deadline() {
    let mut t = TestStore::new(SearchState::default(), Vec::new());

    // First edit at t=10 -> deadline 260.
    t.advance_ms(10);
    let first = t.send(SearchIntent::Edit("r".into()), |e| {
        let id = e.run(DebounceDeadline {
            scheduled_at_ms: 10,
            delay_ms: 250,
            deadline_ms: 260,
        });
        e.state.debounce = DebounceSlot::with_pending(250, id, 260, "r".into());
        id
    });

    // Second edit at t=110 cancels `first` and schedules deadline 360.
    t.advance_ms(100);
    let second = t.send(SearchIntent::Edit("rust".into()), |e| {
        e.cancel(first);
        let id = e.run(DebounceDeadline {
            scheduled_at_ms: 110,
            delay_ms: 250,
            deadline_ms: 360,
        });
        e.state.debounce = DebounceSlot::with_pending(250, id, 360, "rust".into());
        id
    });

    // Stale reply from `first` is ignored.
    t.late(first, ());

    // Advance to exact deadline 360 and fire `second`.
    t.advance_ms(250);
    t.receive(second, (), |e| {
        e.state.debounce = DebounceSlot::new(250);
        e.state.committed.push("rust".into());
        e.view.push("rust".into());
        e.fact("rust".into());
    });

    // Schedule another edit, then cancel via Reset; second Reset is a no-op.
    let third = t.send(SearchIntent::Edit("cancel-me".into()), |e| {
        let id = e.run(DebounceDeadline {
            scheduled_at_ms: 360,
            delay_ms: 250,
            deadline_ms: 610,
        });
        e.state.debounce = DebounceSlot::with_pending(250, id, 610, "cancel-me".into());
        id
    });
    t.send(SearchIntent::Reset, |e| {
        e.cancel(third);
        e.state.debounce = DebounceSlot::new(250);
    });
    t.send(SearchIntent::Reset, |_| {});
    t.late(third, ());
    t.finish();
}

#[test]
fn debounce_slot_store_coalescing_deadline_cancel_and_flush() {
    let mut store = Store::new(SearchState::default());

    // Rapid edits coalesce: task 1 cancelled by task 2, task 2 cancelled by task 3.
    let s1 = store.dispatch_at(10, Input::Send(SearchIntent::Edit("r".into())));
    assert_eq!(
        s1.step.effects,
        vec![Effect::Run {
            id: 1,
            work: DebounceDeadline {
                scheduled_at_ms: 10,
                delay_ms: 250,
                deadline_ms: 260,
            },
        }]
    );
    let s2 = store.dispatch_at(100, Input::Send(SearchIntent::Edit("ru".into())));
    assert_eq!(
        s2.step.effects,
        vec![
            Effect::Cancel { id: 1 },
            Effect::Run {
                id: 2,
                work: DebounceDeadline {
                    scheduled_at_ms: 100,
                    delay_ms: 250,
                    deadline_ms: 350,
                },
            },
        ]
    );
    let s3 = store.dispatch_at(200, Input::Send(SearchIntent::Edit("rust".into())));
    assert_eq!(
        s3.step.effects,
        vec![
            Effect::Cancel { id: 2 },
            Effect::Run {
                id: 3,
                work: DebounceDeadline {
                    scheduled_at_ms: 200,
                    delay_ms: 250,
                    deadline_ms: 450,
                },
            },
        ]
    );

    // Late replies from superseded timers are rejected as Stale.
    assert_eq!(
        store
            .dispatch_at(260, Input::Receive { id: 1, reply: () })
            .step
            .admission,
        Admission::Stale
    );
    assert_eq!(
        store
            .dispatch_at(350, Input::Receive { id: 2, reply: () })
            .step
            .admission,
        Admission::Stale
    );
    assert!(store.state().committed.is_empty());

    // Early reply before deadline_ms (449 < 450) does NOT fire early, AND rearms a fresh timer
    // for the remaining 1ms targeting the exact original deadline 450!
    let early = store.dispatch_at(449, Input::Receive { id: 3, reply: () });
    assert_eq!(early.step.admission, Admission::Applied);
    assert!(store.state().committed.is_empty());
    assert!(store.state().debounce.is_pending());
    assert_eq!(store.state().debounce.task(), Some(4));
    assert_eq!(
        early.step.effects,
        vec![Effect::Run {
            id: 4,
            work: DebounceDeadline {
                scheduled_at_ms: 449,
                delay_ms: 1,
                deadline_ms: 450,
            },
        }]
    );

    // Stale duplicate of retired task 3 is rejected; advancing to deadline 450 with NO other edit
    // fires task 4 and commits "rust" EXACTLY ONCE!
    assert_eq!(
        store
            .dispatch_at(450, Input::Receive { id: 3, reply: () })
            .step
            .admission,
        Admission::Stale
    );
    let fired = store.dispatch_at(450, Input::Receive { id: 4, reply: () });
    assert_eq!(fired.step.facts, vec!["rust".to_string()]);
    assert_eq!(fired.view, vec!["rust".to_string()]);
    assert!(!store.state().debounce.is_pending());
    assert!(store.pending().is_empty());

    // Cancel clears pending timer once; second cancel is a no-op.
    let s5 = store.dispatch_at(800, Input::Send(SearchIntent::Edit("draft".into())));
    assert_eq!(s5.step.effects.len(), 1);
    let c1 = store.dispatch_at(850, Input::Send(SearchIntent::Reset));
    assert_eq!(c1.step.effects, vec![Effect::Cancel { id: 5 }]);
    assert!(!store.state().debounce.is_pending());
    let c2 = store.dispatch_at(860, Input::Send(SearchIntent::Reset));
    assert!(c2.step.effects.is_empty());

    // Flush cancels timer and commits value immediately.
    let _ = store.dispatch_at(900, Input::Send(SearchIntent::Edit("instant".into())));
    let flushed = store.dispatch_at(910, Input::Send(SearchIntent::SubmitNow));
    assert_eq!(flushed.step.effects, vec![Effect::Cancel { id: 6 }]);
    assert_eq!(flushed.step.facts, vec!["instant".to_string()]);
    assert_eq!(
        flushed.view,
        vec!["rust".to_string(), "instant".to_string()]
    );
    assert!(store.pending().is_empty());
}

#[cfg(feature = "qa")]
#[test]
fn debounce_slot_replays_identically_through_qa_recorder() {
    use rust_state::{QaLimits, QaMode, QaRecorder};
    use std::num::NonZeroUsize;

    let limits = QaLimits::new(
        NonZeroUsize::new(16).unwrap(),
        NonZeroUsize::new(65536).unwrap(),
    );
    let mut rec = QaRecorder::new(SearchState::default(), QaMode::Full, limits).unwrap();
    let _ = rec
        .dispatch_at(10, Input::Send(SearchIntent::Edit("a".into())))
        .unwrap();
    let _ = rec
        .dispatch_at(50, Input::Send(SearchIntent::Edit("ab".into())))
        .unwrap();
    let _ = rec
        .dispatch_at(300, Input::Receive { id: 2, reply: () })
        .unwrap();
    let tape = rec.finish().unwrap();
    let replayed = tape.replay().unwrap();
    assert_eq!(replayed.committed, vec!["ab".to_string()]);
    assert!(!replayed.debounce.is_pending());
}

#[cfg(all(feature = "runtime", not(target_arch = "wasm32")))]
mod runtime_tests {
    use super::*;
    use futures_util::{FutureExt, StreamExt};
    use rust_runtime::{CancellationToken, actor::ActorError};
    use rust_state::{
        CallChoice, CallFault, CallFeature, CallKind, CallScope, CallStart, CallTicket, Calls,
        Completion, Engine, ManualClock, MonotonicClock, Settlement, drive_debounce,
        drive_debounce_with_epoch, reduce_call,
    };
    use std::{
        collections::BTreeMap,
        convert::Infallible,
        sync::{
            Arc, Mutex, Weak,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use tokio::sync::oneshot;

    #[tokio::test(flavor = "current_thread")]
    async fn engine_debounce_with_manual_clock_coalesces_zero_wait_and_cancels_on_close() {
        let clock = ManualClock::new(10);
        let timer_clock = clock.clone();
        let engine = Engine::builder(SearchState::default())
            .clock(clock.clone())
            .start(move |_, deadline, cancel| {
                let c = timer_clock.clone();
                async move {
                    if drive_debounce(&c, deadline, cancel).await {
                        Ok(())
                    } else {
                        Err(ActorError::Cancelled)
                    }
                }
            })
            .unwrap();
        let mut views = engine.updates();
        assert!(views.next().await.unwrap().unwrap().view.is_empty());

        engine
            .dispatch(SearchIntent::Edit("a".into()))
            .await
            .unwrap();
        assert!(clock.advance_to(100));
        engine
            .dispatch(SearchIntent::Edit("ab".into()))
            .await
            .unwrap();
        // Original deadline (260) passes without firing because it was cancelled by "ab" (deadline 350).
        assert!(clock.advance_to(349));
        assert!(views.next().now_or_never().is_none());
        assert!(clock.advance_to(350));
        assert_eq!(views.next().await.unwrap().unwrap().view, vec!["ab"]);

        // Pending debounce cancels cleanly on begin_close().
        engine
            .dispatch(SearchIntent::Edit("closing".into()))
            .await
            .unwrap();
        let report = engine.begin_close().wait().await;
        assert_eq!(report.cancelled, 1);
        assert!(report.is_clean());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn engine_debounce_resumed_from_nonzero_epoch_fires_at_exact_logical_deadline() {
        let mut store = Store::new(SearchState::default());
        let _ = store.dispatch_at(100, Input::Send(SearchIntent::Reset));
        let epoch = store.time_ms();
        assert_eq!(epoch, 100);

        let clock = ManualClock::new(5);
        let timer_clock = clock.clone();
        let engine = Engine::from_store(store)
            .unwrap()
            .clock(clock.clone())
            .start(move |_, deadline, cancel| {
                let c = timer_clock.clone();
                async move {
                    if drive_debounce_with_epoch(&c, epoch, deadline, cancel).await {
                        Ok(())
                    } else {
                        Err(ActorError::Cancelled)
                    }
                }
            })
            .unwrap();
        let mut views = engine.updates();
        assert!(views.next().await.unwrap().unwrap().view.is_empty());

        // Logical time = epoch(100) + clock(5) = 105; deadline_ms = 355 -> clock target = 255.
        engine
            .dispatch(SearchIntent::Edit("resumed".into()))
            .await
            .unwrap();
        assert!(clock.advance_to(254));
        assert!(views.next().now_or_never().is_none());
        assert!(clock.advance_to(255));
        assert_eq!(views.next().await.unwrap().unwrap().view, vec!["resumed"]);
        assert!(engine.begin_close().wait().await.is_clean());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn monotonic_clock_debounce_adapter_cancels_immediately_without_waiting() {
        let clock = MonotonicClock::default();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let fired = drive_debounce(
            &clock,
            DebounceDeadline {
                scheduled_at_ms: 0,
                delay_ms: 60_000,
                deadline_ms: 60_000,
            },
            cancel,
        )
        .await;
        assert!(!fired);
    }

    // ---- R4.2: Calls scoped revocation & deterministic Drop-reentrancy ----

    #[derive(Clone, Debug)]
    #[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
    enum ScopedIntent {
        Fetch(u32),
        Withdraw(TaskId),
    }

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    #[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
    struct ScopedCalls {
        pending: BTreeMap<u32, TaskId>,
        completed: Vec<(TaskId, u32)>,
        withdrawn: Vec<TaskId>,
    }

    impl CallFeature for ScopedCalls {
        fn start(
            &mut self,
            intent: &ScopedIntent,
            next: TaskId,
            _: u64,
        ) -> CallStart<Self::Work, Self::Fact> {
            let ScopedIntent::Fetch(key) = *intent else {
                return CallStart::Invalid;
            };
            if let Some(&id) = self.pending.get(&key) {
                CallStart::Decide(id)
            } else {
                self.pending.insert(key, next);
                CallStart::Run(key)
            }
        }
        fn withdrawal(&self, intent: &ScopedIntent) -> Option<TaskId> {
            match *intent {
                ScopedIntent::Withdraw(id) => Some(id),
                _ => None,
            }
        }
        fn end(&mut self, input: &Input<ScopedIntent, u32>, _: u64) -> Option<TaskId> {
            match *input {
                Input::Send(ScopedIntent::Withdraw(id)) => {
                    self.pending.retain(|_, active| *active != id);
                    self.withdrawn.push(id);
                }
                Input::Receive { id, reply } => {
                    self.pending.retain(|_, active| *active != id);
                    self.completed.push((id, reply));
                }
                _ => {}
            }
            None
        }
    }

    impl Feature for ScopedCalls {
        const SCHEMA: &'static str = "r4-scoped-calls/v1";
        type Intent = ScopedIntent;
        type Reply = u32;
        type Work = u32;
        type ExpectedReply = ();
        type Fact = TaskId;
        type View = ();
        type Metric = ();

        fn expected(_: &u32) {}
        fn accepts(&self, _: TaskId, _: &(), _: &u32) -> bool {
            true
        }
        fn view(&self) {}
        fn reduce(&mut self, input: &Input<ScopedIntent, u32>, cx: &mut Context<u32, TaskId>) {
            reduce_call(self, input, cx);
        }
    }

    type Registry = Calls<ScopedCalls, u32, ReentrantHandle>;
    type Owner = Arc<Mutex<Registry>>;

    struct ReentrantHandle {
        label: &'static str,
        owner: Weak<Mutex<Registry>>,
        dropped: Arc<Mutex<Vec<&'static str>>>,
        expect_live: bool,
        spawn_on_drop: Option<(u32, CallScope)>,
    }

    impl Drop for ReentrantHandle {
        fn drop(&mut self) {
            // Re-acquiring the Calls mutex inside Drop MUST succeed (never deadlock!).
            let owner = self.owner.upgrade().expect("registry still alive");
            let mut guard = owner
                .try_lock()
                .expect("revoked handle was dropped while holding Calls mutex!");
            let _ = guard.store().sequence();
            if self.expect_live {
                assert_eq!(guard.fault(), None);
            }
            if let Some((key, scope)) = self.spawn_on_drop.take() {
                // Even starting a replacement call inside Drop works cleanly!
                let reg = Arc::clone(&owner);
                let mut report = Some(move |end: Completion<'_, u32>| {
                    let _ = reg
                        .lock()
                        .unwrap()
                        .settle(end, &mut |v| *v, &ScopedIntent::Withdraw);
                });
                let ticket = guard
                    .call_scoped(
                        scope,
                        ScopedIntent::Fetch(key),
                        CallChoice::<u32, Infallible>::Join,
                        &mut |_, _| async { 999 },
                        &mut report,
                    )
                    .unwrap();
                drop(guard);
                assert_eq!(ticket.wait.now_or_never(), Some(Ok(999)));
            }
            self.dropped.lock().unwrap().push(self.label);
        }
    }

    fn start_call(
        owner: &Owner,
        key: u32,
        scope: CallScope,
        rx: Option<oneshot::Receiver<u32>>,
    ) -> CallTicket<'static, u32> {
        let reg = Arc::clone(owner);
        let mut rx = rx;
        let mut report = Some(move |end: Completion<'_, u32>| {
            let settlement = reg
                .lock()
                .unwrap()
                .settle(end, &mut |v| *v, &ScopedIntent::Withdraw)
                .unwrap();
            if let Settlement::Retired(Some(handle)) = settlement {
                drop(handle);
            }
        });
        owner
            .lock()
            .unwrap()
            .call_scoped(
                scope,
                ScopedIntent::Fetch(key),
                CallChoice::<u32, Infallible>::Join,
                &mut |_, _| {
                    let rx = rx.take().expect("run requires receiver");
                    async move { rx.await.unwrap() }
                },
                &mut report,
            )
            .unwrap()
    }

    #[test]
    fn scoped_revocation_invalidates_only_matching_scope_and_drops_handles_outside_lock() {
        const CAP_READ: u64 = 0b01;
        const CAP_WRITE: u64 = 0b10;

        let owner: Owner = Arc::new(Mutex::new(Registry::default()));
        #[cfg(feature = "qa")]
        owner
            .lock()
            .unwrap()
            .record(
                rust_state::QaMode::Full,
                rust_state::QaLimits::new(
                    std::num::NonZeroUsize::new(32).unwrap(),
                    std::num::NonZeroUsize::new(65536).unwrap(),
                ),
            )
            .unwrap();

        let dropped = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let make_handle =
            |label: &'static str, expect_live: bool, spawn_on_drop: Option<(u32, CallScope)>| {
                ReentrantHandle {
                    label,
                    owner: Arc::downgrade(&owner),
                    dropped: Arc::clone(&dropped),
                    expect_live,
                    spawn_on_drop,
                }
            };

        let s1_g1_write = CallScope::with_capability(1, 1, CAP_WRITE);
        let s1_g2_read = CallScope::with_capability(1, 2, CAP_READ);
        let s2_g1_write = CallScope::with_capability(2, 1, CAP_WRITE);
        let s2_g1_read = CallScope::with_capability(2, 1, CAP_READ);

        let (tx1, rx1) = oneshot::channel();
        let mut c1_run = start_call(&owner, 10, s1_g1_write, Some(rx1));
        let mut c1_join = start_call(&owner, 10, s1_g1_write, None);
        assert_eq!(c1_run.kind, CallKind::Run(1));
        assert_eq!(c1_join.kind, CallKind::Join(1));
        assert!(
            owner
                .lock()
                .unwrap()
                .attach(1, make_handle("call-1", true, Some((77, s1_g2_read))))
                .is_ok()
        );

        let (tx2, rx2) = oneshot::channel();
        let mut c2 = start_call(&owner, 20, s1_g2_read, Some(rx2));
        assert_eq!(c2.kind, CallKind::Run(2));
        assert!(
            owner
                .lock()
                .unwrap()
                .attach(2, make_handle("call-2", true, None))
                .is_ok()
        );

        let (tx3, rx3) = oneshot::channel();
        let mut c3 = start_call(&owner, 30, s2_g1_write, Some(rx3));
        assert_eq!(c3.kind, CallKind::Run(3));
        assert!(
            owner
                .lock()
                .unwrap()
                .attach(3, make_handle("call-3", true, None))
                .is_ok()
        );

        let (tx4, rx4) = oneshot::channel();
        let mut c4 = start_call(&owner, 40, s2_g1_read, Some(rx4));
        assert_eq!(c4.kind, CallKind::Run(4));

        // Cache subscriptions across scopes.
        {
            let mut reg = owner.lock().unwrap();
            assert!(
                reg.cache_subscription(100, s1_g1_write, make_handle("sub-100", true, None))
                    .is_none()
            );
            assert!(
                reg.cache_subscription(101, s1_g2_read, make_handle("sub-101", true, None))
                    .is_none()
            );
            assert!(
                reg.cache_subscription(200, s2_g1_write, make_handle("sub-200", true, None))
                    .is_none()
            );
            assert!(
                reg.cache_subscription(201, s2_g1_read, make_handle("sub-201", false, None))
                    .is_none()
            );
            assert_eq!(reg.subscription_len(), 4);
        }

        // 1) Revoke stale generation (< 2) on source 1 using mutex helper (drops strictly outside lock!).
        let (rev_tasks, rev_subs) = Calls::revoke_with_mutex(
            &owner,
            |scope| scope.source == 1 && scope.generation < 2,
            &ScopedIntent::Withdraw,
        )
        .unwrap();
        assert_eq!(rev_tasks, vec![1]);
        assert_eq!(rev_subs, vec![100]);
        // Both runner AND joined waiter wake immediately with CallFault::Revoked!
        assert_eq!(
            c1_run.wait.as_mut().now_or_never(),
            Some(Err(CallFault::Revoked))
        );
        assert_eq!(
            c1_join.wait.as_mut().now_or_never(),
            Some(Err(CallFault::Revoked))
        );
        drop(c1_run);
        drop(c1_join);
        assert!(tx1.is_closed());
        // Unaffected calls 2, 3, 4 and subscriptions 101, 200, 201 remain live!
        assert_eq!(owner.lock().unwrap().fault(), None);
        assert_eq!(owner.lock().unwrap().subscription_len(), 3);
        assert!(c2.wait.as_mut().now_or_never().is_none());
        assert!(c3.wait.as_mut().now_or_never().is_none());
        assert!(c4.wait.as_mut().now_or_never().is_none());
        assert_eq!(*dropped.lock().unwrap(), vec!["call-1", "sub-100"]);

        // 2) Revoke CAP_WRITE across all sources -> invalidates call 3 and sub 200 only!
        let revoked_write = {
            owner
                .lock()
                .unwrap()
                .revoke_capability(CAP_WRITE, &ScopedIntent::Withdraw)
                .unwrap()
        };
        assert_eq!(revoked_write.revoked_tasks, vec![3]);
        assert_eq!(revoked_write.revoked_subscriptions, vec![200]);
        // Dropping `revoked_write` outside lock cancels waiters and drops handles safely.
        revoked_write.finish();
        assert_eq!(
            c3.wait.as_mut().now_or_never(),
            Some(Err(CallFault::Revoked))
        );
        drop(c3);
        assert!(tx3.is_closed());
        assert_eq!(
            *dropped.lock().unwrap(),
            vec!["call-1", "sub-100", "call-3", "sub-200"]
        );

        // 3) Unaffected read calls (call 2 on source 1 gen 2, call 4 on source 2 gen 1) complete normally!
        tx2.send(222).unwrap();
        tx4.send(444).unwrap();
        assert_eq!(c2.wait.now_or_never(), Some(Ok(222)));
        assert_eq!(c4.wait.now_or_never(), Some(Ok(444)));
        assert!(owner.lock().unwrap().is_idle());
        assert_eq!(owner.lock().unwrap().subscription_len(), 2);

        // 4) Revoke remaining source 1 subscription via revoke_source.
        let revoked_s1 = {
            owner
                .lock()
                .unwrap()
                .revoke_source(1, &ScopedIntent::Withdraw)
                .unwrap()
        };
        assert!(revoked_s1.revoked_tasks.is_empty());
        assert_eq!(revoked_s1.revoked_subscriptions, vec![101]);
        let handles = revoked_s1.into_attachments();
        drop(handles);
        assert_eq!(owner.lock().unwrap().subscription_len(), 1);
        assert!(owner.lock().unwrap().cached_subscription(201).is_some());

        // Verify QA replay consistency across all scoped revocations & reentrant calls!
        #[cfg(feature = "qa")]
        {
            let tape = owner.lock().unwrap().finish_recording().unwrap().unwrap();
            let replayed = tape.replay().unwrap();
            assert_eq!(&replayed, owner.lock().unwrap().store().state());
        }

        // Finally retire remaining subscription outside lock.
        let remaining = owner.lock().unwrap().retire();
        drop(remaining);
        assert_eq!(
            *dropped.lock().unwrap(),
            vec![
                "call-1", "sub-100", "call-3", "sub-200", "call-2", "sub-101", "sub-201"
            ]
        );
    }

    #[test]
    fn replacing_or_removing_cached_subscription_returns_handle_for_out_of_lock_drop() {
        let owner: Owner = Arc::new(Mutex::new(Registry::default()));
        let drops = Arc::new(AtomicUsize::new(0));
        let mk = |label: &'static str| ReentrantHandle {
            label,
            owner: Arc::downgrade(&owner),
            dropped: Arc::new(Mutex::new(Vec::new())),
            expect_live: true,
            spawn_on_drop: None,
        };
        let scope = CallScope::new(5, 1);
        let displaced = {
            let mut reg = owner.lock().unwrap();
            assert!(reg.cache_subscription(1, scope, mk("old")).is_none());
            reg.cache_subscription(1, CallScope::new(5, 2), mk("new"))
        };
        assert!(displaced.is_some());
        drop(displaced);
        let removed = { owner.lock().unwrap().remove_subscription(1) };
        assert!(removed.is_some());
        drop(removed);
        assert_eq!(owner.lock().unwrap().subscription_len(), 0);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn p1_9_ready_waiter_cannot_return_stale_ok_before_revoked_resources_drop() {
        let owner: Owner = Arc::new(Mutex::new(Registry::default()));
        let scope = CallScope::new(9, 1);
        let (tx, rx) = oneshot::channel();
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(0);
        let (resume_tx, resume_rx) = std::sync::mpsc::sync_channel(0);

        let reg = Arc::clone(&owner);
        let mut rx_opt = Some(rx);
        let mut report = Some(move |end: Completion<'_, u32>| {
            // Pause right after the future became ready, before acquiring Calls lock to settle.
            entered_tx.send(()).unwrap();
            resume_rx.recv().unwrap();
            let _ = reg
                .lock()
                .unwrap()
                .settle(end, &mut |v| *v, &ScopedIntent::Withdraw);
        });
        let ticket = owner
            .lock()
            .unwrap()
            .call_scoped(
                scope,
                ScopedIntent::Fetch(55),
                CallChoice::<u32, Infallible>::Join,
                &mut |_, _| {
                    let rx = rx_opt.take().unwrap();
                    async move { rx.await.unwrap() }
                },
                &mut report,
            )
            .unwrap();

        tx.send(1234).unwrap();
        let worker = std::thread::spawn(move || ticket.wait.now_or_never());
        // Wait until worker finished polling `guard.work` and paused before `settle`.
        entered_rx.recv().unwrap();

        // Commit revocation under lock, HOLD `revoked` (do NOT cancel tokens yet!).
        let revoked = {
            owner
                .lock()
                .unwrap()
                .revoke_source(9, &ScopedIntent::Withdraw)
                .unwrap()
        };
        assert_eq!(revoked.revoked_tasks, vec![1]);

        // Resume worker BEFORE `revoked.finish()` fires cancellation tokens!
        resume_tx.send(()).unwrap();
        let outcome = worker.join().unwrap();
        // MUST return Err(CallFault::Revoked), NEVER stale Ok(1234)!
        assert_eq!(outcome, Some(Err(CallFault::Revoked)));
        revoked.finish();
        assert!(owner.lock().unwrap().is_idle());
    }

    #[test]
    fn p1_10_join_enforces_scope_compatibility_and_tracks_per_waiter_revocation() {
        use rust_state::CallError;

        const CAP_READ: u64 = 0b01;
        const CAP_WRITE: u64 = 0b10;

        let owner: Owner = Arc::new(Mutex::new(Registry::default()));
        let (tx_w, rx_w) = oneshot::channel();
        let write_scope = CallScope::with_capability(1, 1, CAP_READ | CAP_WRITE);
        let mut runner_w = start_call(&owner, 10, write_scope, Some(rx_w));
        assert_eq!(runner_w.kind, CallKind::Run(1));

        // Cross-source, cross-generation, and insufficient-capability joins MUST fail with
        // ScopeMismatch WITHOUT quarantining the live registry!
        for bad_scope in [
            CallScope::with_capability(2, 1, CAP_READ | CAP_WRITE),
            CallScope::with_capability(1, 2, CAP_READ | CAP_WRITE),
            CallScope::with_capability(1, 1, CAP_READ),
        ] {
            let reg = Arc::clone(&owner);
            let mut report = Some(move |end: Completion<'_, u32>| {
                let _ = reg
                    .lock()
                    .unwrap()
                    .settle(end, &mut |v| *v, &ScopedIntent::Withdraw);
            });
            let res = owner.lock().unwrap().call_scoped(
                bad_scope,
                ScopedIntent::Fetch(10),
                CallChoice::<u32, Infallible>::Join,
                &mut |_, _| async { panic!("must not run") },
                &mut report,
            );
            assert!(matches!(
                res,
                Err(CallError::Protocol(CallFault::ScopeMismatch))
            ));
            assert_eq!(owner.lock().unwrap().fault(), None);
        }

        // Complete key 10 cleanly after rejected cross-scope attempts.
        tx_w.send(777).unwrap();
        assert_eq!(runner_w.wait.as_mut().now_or_never(), Some(Ok(777)));
        drop(runner_w);
        assert!(owner.lock().unwrap().is_idle());

        // Superset capability join: Job runs under CAP_READ; waiter 2 joins with CAP_READ|CAP_WRITE.
        // Revoking CAP_WRITE revokes ONLY waiter 2 while leaving the job & waiter 1 alive!
        let (tx_r, rx_r) = oneshot::channel();
        let read_scope = CallScope::with_capability(1, 1, CAP_READ);
        let runner_r = start_call(&owner, 20, read_scope, Some(rx_r));
        let mut superset_joiner = start_call(&owner, 20, write_scope, None);
        assert_eq!(runner_r.kind, CallKind::Run(2));
        assert_eq!(superset_joiner.kind, CallKind::Join(2));

        let revoked = {
            owner
                .lock()
                .unwrap()
                .revoke_capability(CAP_WRITE, &ScopedIntent::Withdraw)
                .unwrap()
        };
        assert!(revoked.revoked_tasks.is_empty());
        assert_eq!(revoked.revoked_waiters, 1);
        revoked.finish();

        // Superset joiner is revoked immediately; original CAP_READ runner completes normally!
        assert_eq!(
            superset_joiner.wait.as_mut().now_or_never(),
            Some(Err(CallFault::Revoked))
        );
        drop(superset_joiner);
        assert!(!tx_r.is_closed());
        tx_r.send(888).unwrap();
        assert_eq!(runner_r.wait.now_or_never(), Some(Ok(888)));
        assert!(owner.lock().unwrap().is_idle());
    }
}
