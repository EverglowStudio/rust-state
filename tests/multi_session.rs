//! Independent multi-session supervision, staged close barrier, declarative
//! cross-session routing, and deterministic drain/cancellation property tests.
#![cfg(all(feature = "runtime", not(target_arch = "wasm32")))]

use futures_util::{FutureExt, StreamExt};
use rust_runtime::actor::ActorError;
use rust_state::{
    Admission, AdoptError, BoxFuture, Bridge, ClaimAuthority, CloseBarrier, CloseReport, Context,
    Disposition, Engine, Feature, GapPolicy, HostWorkStatus, Input, ManagedSession, RouteError,
    RouteTable, RoutedDelivery, SessionGroup, TaskId,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
};
use tokio::sync::oneshot;

#[derive(Clone, Debug, PartialEq, Eq)]
enum NodeIntent {
    Emit(u32),
    Record(u32),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum NodeFact {
    Emitted(u32),
    Recorded(u32),
}

#[derive(Default)]
struct NodeFeature {
    recorded: Vec<u32>,
}

impl Feature for NodeFeature {
    const SCHEMA: &'static str = "multi-session-node/v1";
    type Intent = NodeIntent;
    type Reply = u32;
    type Work = u32;
    type ExpectedReply = u32;
    type Fact = NodeFact;
    type View = Vec<u32>;
    type Metric = ();

    fn expected(work: &u32) -> u32 {
        *work
    }
    fn accepts(&self, _id: TaskId, expected: &u32, reply: &u32) -> bool {
        expected == reply
    }
    fn view(&self) -> Vec<u32> {
        self.recorded.clone()
    }
    fn reduce(&mut self, input: &Input<NodeIntent, u32>, cx: &mut Context<u32, NodeFact>) {
        match input {
            Input::Send(NodeIntent::Emit(v)) => cx.fact(NodeFact::Emitted(*v)),
            Input::Send(NodeIntent::Record(v)) => {
                self.recorded.push(*v);
                cx.fact(NodeFact::Recorded(*v));
            }
            Input::Receive { reply, .. } => {
                self.recorded.push(*reply);
                cx.fact(NodeFact::Recorded(*reply));
            }
        }
    }
}

fn spawn_node(events: usize) -> Arc<Engine<NodeFeature>> {
    let mut builder = Engine::builder(NodeFeature::default());
    if let Some(cap) = NonZeroUsize::new(events) {
        builder = builder.events(cap);
    }
    Arc::new(builder.start(|_, work, _| async move { Ok(work) }).unwrap())
}

#[derive(Clone)]
struct TrackedSession {
    id: usize,
    live: Arc<AtomicUsize>,
    close_calls: Arc<AtomicUsize>,
    report: CloseReport,
    gate: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
    closed_signal: Arc<Mutex<Option<oneshot::Sender<usize>>>>,
}

impl TrackedSession {
    fn new(
        id: usize,
        live: Arc<AtomicUsize>,
        report: CloseReport,
        gate: Option<oneshot::Receiver<()>>,
        closed_signal: Option<oneshot::Sender<usize>>,
    ) -> Self {
        live.fetch_add(1, Ordering::SeqCst);
        Self {
            id,
            live,
            close_calls: Arc::new(AtomicUsize::new(0)),
            report,
            gate: Arc::new(Mutex::new(gate)),
            closed_signal: Arc::new(Mutex::new(closed_signal)),
        }
    }

    fn close_count(&self) -> usize {
        self.close_calls.load(Ordering::SeqCst)
    }
}

impl ManagedSession for TrackedSession {
    fn close_session(self) -> BoxFuture<'static, CloseReport> {
        let count = self.close_calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(count, 0, "session {} closed more than once", self.id);
        let live = Arc::clone(&self.live);
        let report = self.report.clone();
        let gate = self.gate.lock().unwrap().take();
        let signal = self.closed_signal.lock().unwrap().take();
        let id = self.id;
        Box::pin(async move {
            if let Some(rx) = gate {
                let _ = rx.await;
            }
            live.fetch_sub(1, Ordering::SeqCst);
            if let Some(tx) = signal {
                let _ = tx.send(id);
            }
            report
        })
    }
}

fn clean_report() -> CloseReport {
    CloseReport {
        first_failure: None,
        outcome: Ok(()),
        cancelled: 0,
        draining: 0,
        outstanding: 0,
        unacknowledged: 0,
    }
}

#[test]
fn declarative_route_table_is_pure_and_testable_without_host_callbacks() {
    #[derive(Debug, PartialEq, Eq)]
    enum Src {
        Open(u32),
        Ping,
        Batch(Vec<u32>),
    }
    #[derive(Debug, PartialEq, Eq)]
    enum Dst {
        Focus(u32),
        Load(u32),
    }

    let table = RouteTable::<Src, Dst>::new()
        .route("focus-on-open", |fact| match fact {
            Src::Open(id) => Some(Dst::Focus(*id)),
            _ => None,
        })
        .route_many("load-items", |fact| match fact {
            Src::Open(id) => vec![Dst::Load(*id)],
            Src::Batch(ids) => ids.iter().copied().map(Dst::Load).collect(),
            Src::Ping => vec![],
        });

    assert_eq!(table.len(), 2);
    assert!(table.evaluate(&Src::Ping).is_empty());
    assert_eq!(
        table.evaluate_traced(&Src::Open(9)),
        vec![
            RoutedDelivery {
                rule: "focus-on-open",
                intent: Dst::Focus(9),
            },
            RoutedDelivery {
                rule: "load-items",
                intent: Dst::Load(9),
            },
        ]
    );
    assert_eq!(
        table.evaluate_all(&[Src::Ping, Src::Open(1), Src::Batch(vec![2, 3])]),
        vec![Dst::Focus(1), Dst::Load(1), Dst::Load(2), Dst::Load(3)]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn session_group_reconcile_adopt_reopen_and_single_close_semantics() {
    let live = Arc::new(AtomicUsize::new(0));
    let group: SessionGroup<&'static str, TrackedSession> = SessionGroup::new();
    let mut next_id = 0usize;
    let mut gates = BTreeMap::new();

    // 1. Differential spawn of ["a", "b"].
    let change = group
        .reconcile(["b", "a", "b"], |key| {
            next_id += 1;
            let (tx, rx) = oneshot::channel();
            gates.insert((key.to_string(), next_id), tx);
            Ok::<_, ()>(TrackedSession::new(
                next_id,
                Arc::clone(&live),
                clean_report(),
                Some(rx),
                None,
            ))
        })
        .unwrap();
    assert_eq!(change.spawned, vec!["a", "b"]);
    assert!(change.closing.is_empty());
    assert_eq!(group.keys(), vec!["a", "b"]);
    assert_eq!(live.load(Ordering::SeqCst), 2);
    let session_a1 = group.get(&"a").unwrap();

    // 2. Idempotent reconcile with same desired set spawns nothing and closes nothing.
    let noop = group
        .reconcile(["a", "b"], |_| -> Result<TrackedSession, ()> {
            panic!("idempotent reconcile must not respawn existing key")
        })
        .unwrap();
    assert!(noop.spawned.is_empty() && noop.closing.is_empty());

    // 3. Remove "a" while its drain gate is still blocked, then immediately reopen "a".
    let removed = group
        .reconcile(["b"], |_| -> Result<TrackedSession, ()> { unreachable!() })
        .unwrap();
    assert_eq!(removed.closing.len(), 1);
    assert_eq!(removed.closing[0].key(), &"a");
    assert_eq!(session_a1.close_count(), 1);
    assert_eq!(group.draining_len(), 1);
    assert!(!group.contains(&"a"));
    // Repeated close_key on already-removed key is a no-op.
    assert!(group.close_key(&"a").is_none());

    // Reopen "a" via adopt while old generation is still draining.
    next_id += 1;
    let (tx_a2, rx_a2) = oneshot::channel();
    let session_a2 = TrackedSession::new(
        next_id,
        Arc::clone(&live),
        clean_report(),
        Some(rx_a2),
        None,
    );
    assert!(group.adopt_if_absent("a", session_a2.clone()).is_ok());
    assert!(matches!(
        group.adopt_if_absent("a", session_a2.clone()),
        Err(AdoptError::AlreadyPresent(_))
    ));
    // Adopting a replacement for "a" initiates single close on session_a2.
    next_id += 1;
    let session_a3 = TrackedSession::new(next_id, Arc::clone(&live), clean_report(), None, None);
    let displaced = group.adopt("a", session_a3.clone()).unwrap().unwrap();
    assert_eq!(session_a2.close_count(), 1);
    assert_eq!(group.draining_len(), 2);

    // Release a2's gate and await displaced close; draining_len shrinks back to 1.
    tx_a2.send(()).unwrap();
    assert!(displaced.wait().await.is_clean());
    assert_eq!(group.draining_len(), 1);

    // 4. close_all drains active ("a" gen 3, "b") AND still-draining ("a" gen 1).
    let mut close_first = group.close_all();
    let mut close_second = group.close_all();
    assert!(group.is_closed());
    assert_eq!(
        group
            .reconcile(["c"], |_| -> Result<TrackedSession, ()> {
                panic!("closed group must not spawn")
            })
            .err(),
        Some(ActorError::Closed)
    );
    assert!(group.adopt("c", session_a3.clone()).is_err());

    // Still blocked on "a" gen 1 and "b" gates.
    assert!(close_first.as_mut().now_or_never().is_none());
    assert!(close_second.as_mut().now_or_never().is_none());
    for tx in gates.into_values() {
        let _ = tx.send(());
    }
    let report1 = close_first.await;
    let report2 = close_second.await;
    assert_eq!(report1, report2);
    assert!(report1.is_clean());
    assert_eq!(report1.outcomes.len(), 3);
    assert_eq!(live.load(Ordering::SeqCst), 0);
    assert_eq!(session_a1.close_count(), 1);
    assert_eq!(session_a2.close_count(), 1);
    assert_eq!(session_a3.close_count(), 1);
}

#[tokio::test]
async fn concurrent_spawn_and_close_all_race_leaks_zero_sessions() {
    let live = Arc::new(AtomicUsize::new(0));
    let group: SessionGroup<u32, TrackedSession> = SessionGroup::new();
    let (entered_tx, entered_rx) = mpsc::sync_channel(0);
    let (resume_tx, resume_rx) = mpsc::sync_channel(0);

    let bg_group = group.clone();
    let bg_live = Arc::clone(&live);
    let spawner = std::thread::spawn(move || {
        bg_group
            .reconcile([1, 2], move |key| {
                if *key == 1 {
                    entered_tx.send(()).unwrap();
                    resume_rx.recv().unwrap();
                }
                Ok::<_, ()>(TrackedSession::new(
                    *key as usize,
                    Arc::clone(&bg_live),
                    clean_report(),
                    None,
                    None,
                ))
            })
            .unwrap()
    });

    // Wait until reconcile has entered `spawn` outside the lock, then begin close_all.
    entered_rx.recv().unwrap();
    let mut close = group.close_all();
    assert!(group.is_closed());
    assert!(close.as_mut().now_or_never().is_none());

    // Let reconcile finish constructing both sessions after close_all started.
    resume_tx.send(()).unwrap();
    let change = spawner.join().unwrap();
    // Both raced sessions were immediately scheduled for close instead of staying active.
    assert!(change.spawned.is_empty());
    assert_eq!(change.closing.len(), 2);

    let report = close.await;
    assert!(report.is_clean());
    assert_eq!(report.outcomes.len(), 2);
    assert_eq!(live.load(Ordering::SeqCst), 0);
    assert!(group.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn close_barrier_drains_stages_topologically_and_aggregates_all_failures() {
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let (s0a_tx, s0a_rx) = oneshot::channel();
    let (s0b_tx, s0b_rx) = oneshot::channel();
    let (s0b_done_tx, s0b_done_rx) = oneshot::channel();
    let (s0_started_tx, mut s0_started_rx) = tokio::sync::mpsc::unbounded_channel();

    let mut barrier = CloseBarrier::new();

    // Stage 0: two concurrent entries; s0a fails with ExecutorStopped, s0b has unacknowledged=2.
    {
        let order = Arc::clone(&order);
        let started = s0_started_tx.clone();
        barrier.add_deferred(0, "stage0-a", move || {
            started.send("0a").unwrap();
            Box::pin(async move {
                s0a_rx.await.unwrap();
                order.lock().unwrap().push("0a");
                CloseReport {
                    outcome: Err(ActorError::ExecutorStopped),
                    ..clean_report()
                }
            })
        });
    }
    {
        let order = Arc::clone(&order);
        let started = s0_started_tx.clone();
        barrier.add_deferred(0, "stage0-b", move || {
            started.send("0b").unwrap();
            Box::pin(async move {
                s0b_rx.await.unwrap();
                order.lock().unwrap().push("0b");
                let _ = s0b_done_tx.send(());
                CloseReport {
                    unacknowledged: 2,
                    ..clean_report()
                }
            })
        });
    }

    // Stage 1: SessionGroup with one clean and one failing child (draining=3).
    let live = Arc::new(AtomicUsize::new(0));
    let group: SessionGroup<&'static str, TrackedSession> = SessionGroup::new();
    group
        .adopt(
            "child-ok",
            TrackedSession::new(1, Arc::clone(&live), clean_report(), None, None),
        )
        .unwrap();
    group
        .adopt(
            "child-dirty",
            TrackedSession::new(
                2,
                Arc::clone(&live),
                CloseReport {
                    draining: 3,
                    ..clean_report()
                },
                None,
                None,
            ),
        )
        .unwrap();
    barrier.add_group(1, "children", group.clone());

    // Stage 2: deferred root session must NOT start until Stages 0 and 1 have finished.
    let stage2_started = Arc::new(AtomicUsize::new(0));
    {
        let flag = Arc::clone(&stage2_started);
        let order = Arc::clone(&order);
        barrier.add_deferred(2, "root", move || {
            flag.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                order.lock().unwrap().push("root");
                CloseReport {
                    outstanding: 1,
                    ..clean_report()
                }
            })
        });
    }

    let mut drain = Box::pin(barrier.drain());
    assert!(drain.as_mut().now_or_never().is_none());
    // Both Stage 0 entries started concurrently; Stage 1 group & Stage 2 root have not started!
    assert_eq!(s0_started_rx.recv().await, Some("0a"));
    assert_eq!(s0_started_rx.recv().await, Some("0b"));
    assert!(!group.is_closed());
    assert_eq!(stage2_started.load(Ordering::SeqCst), 0);

    // Release Stage 0 in reverse order (0b before 0a) and wait deterministically for 0b.
    s0b_tx.send(()).unwrap();
    s0b_done_rx.await.unwrap();
    assert!(drain.as_mut().now_or_never().is_none());
    assert!(!group.is_closed());
    s0a_tx.send(()).unwrap();

    let report = drain.await;
    assert!(!report.is_clean());
    // ALL 5 participants drained; ALL 4 failures preserved without swallowing any!
    assert_eq!(report.outcomes.len(), 5);
    assert_eq!(report.failure_count(), 4);
    assert_eq!(report.total_unacknowledged(), 2);
    assert_eq!(report.total_draining(), 3);
    assert_eq!(report.total_outstanding(), 1);
    assert_eq!(live.load(Ordering::SeqCst), 0);
    assert_eq!(stage2_started.load(Ordering::SeqCst), 1);

    let failed_labels: Vec<&str> = report.failures().map(|o| o.label.as_str()).collect();
    assert_eq!(
        failed_labels,
        vec!["stage0-a", "stage0-b", "children:\"child-dirty\"", "root"]
    );
    assert_eq!(*order.lock().unwrap(), vec!["0b", "0a", "root"]);
}

#[tokio::test(flavor = "current_thread")]
async fn cascading_and_fanout_bridges_with_session_group_and_staged_close() {
    let source = spawn_node(16);
    let stage_b = spawn_node(16);
    let stage_c = spawn_node(16);
    let children: SessionGroup<u32, Arc<Engine<NodeFeature>>> = SessionGroup::new();
    children
        .reconcile([1, 2], |_| Ok::<_, ()>(spawn_node(8)))
        .unwrap();

    let mut c_views = stage_c.updates();
    let _ = c_views.next().await.unwrap().unwrap();
    let child1 = children.get(&1).unwrap();
    let mut child1_views = child1.updates();
    let _ = child1_views.next().await.unwrap().unwrap();

    // Bridge 1: source -> stage_b AND dynamic child in SessionGroup.
    let bridge1 = Bridge::from_engine(&source, 0)
        .unwrap()
        .route_to("forward-to-b", stage_b.inbox(), |fact| match fact {
            NodeFact::Emitted(v) => Some(NodeIntent::Emit(*v * 10)),
            NodeFact::Recorded(_) => None,
        })
        .route_to_group(
            "dispatch-to-child",
            children.clone(),
            true,
            |fact| match fact {
                NodeFact::Emitted(v) => vec![(1, NodeIntent::Record(*v))],
                NodeFact::Recorded(_) => vec![],
            },
        )
        .start();

    // Bridge 2: stage_b -> stage_c (cascading route).
    let bridge2 = Bridge::from_engine(&stage_b, 0)
        .unwrap()
        .route_to("cascade-to-c", stage_c.inbox(), |fact| match fact {
            NodeFact::Emitted(v) => Some(NodeIntent::Record(*v + 1)),
            NodeFact::Recorded(_) => None,
        })
        .start();

    source.dispatch(NodeIntent::Emit(7)).await.unwrap();
    assert_eq!(child1_views.next().await.unwrap().unwrap().view, vec![7]);
    assert_eq!(c_views.next().await.unwrap().unwrap().view, vec![71]);

    // Staged topological shutdown: Stage 0 = Bridges, Stage 1 = Child Group, Stage 2 = Core Engines.
    let mut barrier = CloseBarrier::new();
    barrier
        .add_session(0, "bridge-1", bridge1)
        .add_session(0, "bridge-2", bridge2)
        .add_group(1, "panes", children)
        .add_session(2, "source", source)
        .add_session(2, "stage-b", stage_b)
        .add_session(2, "stage-c", stage_c);
    let report = barrier.drain().await;
    assert!(report.is_clean(), "unexpected barrier failures: {report:?}");
    assert_eq!(report.outcomes.len(), 7);
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_gap_policy_records_or_stops_cleanly() {
    let source = spawn_node(1); // ring buffer of 1 forces a gap on 3 rapid facts
    let target = spawn_node(8);

    source.dispatch(NodeIntent::Emit(1)).await.unwrap();
    source.dispatch(NodeIntent::Emit(2)).await.unwrap();
    source.dispatch(NodeIntent::Emit(3)).await.unwrap();

    // Starting at cursor 0 observes Event::Gap { after: 0, through: 2 }.
    let stop_bridge = Bridge::from_engine(&source, 0)
        .unwrap()
        .gap_policy(GapPolicy::Stop)
        .route_to("record", target.inbox(), |fact| match fact {
            NodeFact::Emitted(v) => Some(NodeIntent::Record(*v)),
            _ => None,
        })
        .start();
    let stop_report = stop_bridge.wait().await;
    assert_eq!(stop_report.gaps, 1);
    assert_eq!(stop_report.delivered, 0);
    assert_eq!(
        stop_report.errors,
        vec![RouteError::Gap {
            after: 0,
            through: 2
        }]
    );

    // GapPolicy::Continue records the gap and still routes the retained item 3.
    let cont_bridge = Bridge::from_engine(&source, 0)
        .unwrap()
        .gap_policy(GapPolicy::Continue)
        .route_to("record", target.inbox(), |fact| match fact {
            NodeFact::Emitted(v) => Some(NodeIntent::Record(*v)),
            _ => None,
        })
        .start();
    assert!(source.begin_close().wait().await.is_clean());
    let cont_report = cont_bridge.wait().await;
    assert!(cont_report.is_clean());
    assert_eq!(cont_report.gaps, 1);
    assert_eq!(cont_report.delivered, 1);
    assert_eq!(target.snapshot().unwrap().view, vec![3]);
    assert!(target.begin_close().wait().await.is_clean());
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum HostIntent {
    Start(String),
}

#[derive(Default)]
struct HostWorkFeature {
    done: Vec<String>,
}

impl Feature for HostWorkFeature {
    const SCHEMA: &'static str = "multi-session-host-work/v1";
    type Intent = HostIntent;
    type Reply = String;
    type Work = String;
    type ExpectedReply = ();
    type Fact = ();
    type View = Vec<String>;
    type Metric = ();

    fn expected(_work: &String) {}
    fn accepts(&self, _id: TaskId, _expected: &(), _reply: &String) -> bool {
        true
    }
    fn view(&self) -> Vec<String> {
        self.done.clone()
    }
    fn reduce(&mut self, input: &Input<HostIntent, String>, cx: &mut Context<String, ()>) {
        match input {
            Input::Send(HostIntent::Start(payload)) => {
                let _ = cx.run(payload.clone());
            }
            Input::Receive { reply, .. } => {
                self.done.push(reply.clone());
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn p0_3_supervised_close_retains_last_engine_owner_through_drain_ack() {
    let build_host_engine = |capacity: usize| {
        let auth = ClaimAuthority::new();
        let token = auth.token();
        let engine = Arc::new(
            Engine::builder(HostWorkFeature::default())
                .external(1, |_| Some(1), NonZeroUsize::new(capacity).unwrap())
                .reserve_host(|_, intent| usize::from(matches!(intent, HostIntent::Start(_))))
                .claim_authority(auth)
                .start(|_, _, _| async { unreachable!("host-owned work") })
                .unwrap(),
        );
        (engine, token)
    };

    // Subtest A: SessionGroup is the SOLE strong owner of Arc<Engine>.
    {
        let (engine, token) = build_host_engine(4);
        let weak = Arc::downgrade(&engine);
        engine
            .dispatch(HostIntent::Start("job-group".into()))
            .await
            .unwrap();
        let claimed = engine.claim_ready(&token).unwrap();
        assert_eq!(claimed.len(), 1);
        let task = claimed[0].task;

        let group: SessionGroup<&'static str, Arc<Engine<HostWorkFeature>>> = SessionGroup::new();
        group.adopt("sole-owner", engine).unwrap();
        // Zero extra strong owners outside SessionGroup.
        assert_eq!(weak.strong_count(), 1);

        let mut close_fut = group.close_all();
        assert!(close_fut.as_mut().now_or_never().is_none());
        tokio::task::yield_now().await;
        assert!(close_fut.as_mut().now_or_never().is_none());

        // Engine MUST still be alive (retained by the close future) and NOT force-cancelled!
        assert_eq!(weak.strong_count(), 1);
        {
            let alive = weak
                .upgrade()
                .expect("close future must retain Arc<Engine> until drain ack");
            assert_eq!(alive.disposition(task), Disposition::Outstanding);
            assert_eq!(
                alive.host_work_status(task),
                Some(HostWorkStatus::CancelRequested)
            );
            assert!(alive.acknowledge_cancelled(task));
        }

        let report = close_fut.await;
        assert!(report.is_clean(), "expected clean report, got {report:?}");
        assert_eq!(report.outcomes.len(), 1);
        assert_eq!(report.total_unacknowledged(), 0);
        // Once graceful close finishes, the retained Engine is dropped.
        assert!(weak.upgrade().is_none());
    }

    // Subtest B: CloseBarrier::add_session is the SOLE strong owner of Arc<Engine>.
    {
        let (engine, token) = build_host_engine(4);
        let weak = Arc::downgrade(&engine);
        engine
            .dispatch(HostIntent::Start("job-barrier".into()))
            .await
            .unwrap();
        let claimed = engine.claim_ready(&token).unwrap();
        assert_eq!(claimed.len(), 1);
        let task = claimed[0].task;

        let mut barrier = CloseBarrier::new();
        barrier.add_session(0, "sole-barrier-owner", engine);
        assert_eq!(weak.strong_count(), 1);

        let handle = barrier.start();
        let mut wait = Box::pin(handle.wait());
        assert!(wait.as_mut().now_or_never().is_none());
        tokio::task::yield_now().await;
        assert!(wait.as_mut().now_or_never().is_none());

        // Engine MUST still be retained and waiting for explicit cancel acknowledgement.
        assert_eq!(weak.strong_count(), 1);
        {
            let alive = weak
                .upgrade()
                .expect("CloseBarrier must retain Arc<Engine> until drain ack");
            assert_eq!(alive.disposition(task), Disposition::Outstanding);
            assert_eq!(
                alive.host_work_status(task),
                Some(HostWorkStatus::CancelRequested)
            );
            assert!(alive.acknowledge_cancelled(task));
        }

        let report = wait.await;
        assert!(report.is_clean(), "expected clean report, got {report:?}");
        assert_eq!(report.outcomes.len(), 1);
        assert!(weak.upgrade().is_none());
    }

    // Subtest C: Owned (non-Arc) Engine<S> transferred directly into CloseBarrier::add_session.
    {
        let owned = Engine::builder(NodeFeature::default())
            .start(|_, work, _| async move { Ok(work) })
            .unwrap();
        let mut barrier = CloseBarrier::new();
        barrier.add_session(0, "owned-engine", owned);
        let report = barrier.drain().await;
        assert!(report.is_clean());
        assert_eq!(report.outcomes.len(), 1);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn p1_4_cancelling_close_barrier_waiter_still_runs_later_stages() {
    // Part A: Dropping a CloseBarrierHandle::wait() waiter during Stage 0 does not abandon Stages 1 & 2.
    {
        let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let (s0_started_tx, s0_started_rx) = oneshot::channel();
        let (s0_release_tx, s0_release_rx) = oneshot::channel();
        let (s1_done_tx, s1_done_rx) = oneshot::channel();
        let (s2_done_tx, s2_done_rx) = oneshot::channel();

        let mut barrier = CloseBarrier::new();
        {
            let order = Arc::clone(&order);
            barrier.add_deferred(0, "stage-0", move || {
                let _ = s0_started_tx.send(());
                Box::pin(async move {
                    let _ = s0_release_rx.await;
                    order.lock().unwrap().push("stage-0");
                    clean_report()
                })
            });
        }
        {
            let order = Arc::clone(&order);
            barrier.add_deferred(1, "stage-1", move || {
                Box::pin(async move {
                    order.lock().unwrap().push("stage-1");
                    let _ = s1_done_tx.send(());
                    clean_report()
                })
            });
        }
        {
            let order = Arc::clone(&order);
            barrier.add_deferred(2, "stage-2", move || {
                Box::pin(async move {
                    order.lock().unwrap().push("stage-2");
                    let _ = s2_done_tx.send(());
                    clean_report()
                })
            });
        }

        let handle = barrier.start();
        {
            let mut waiter = Box::pin(handle.wait());
            assert!(waiter.as_mut().now_or_never().is_none());
            s0_started_rx.await.unwrap();
            assert!(waiter.as_mut().now_or_never().is_none());
            // Drop the only active waiter while Stage 0 is blocked!
        }

        // Release Stage 0 with zero active waiters: Stages 1 & 2 MUST still run to completion.
        s0_release_tx.send(()).unwrap();
        s1_done_rx.await.unwrap();
        s2_done_rx.await.unwrap();

        let report1 = handle.wait().await;
        let report2 = handle.wait().await;
        assert_eq!(report1, report2);
        assert!(report1.is_clean());
        assert_eq!(report1.outcomes.len(), 3);
        assert_eq!(
            *order.lock().unwrap(),
            vec!["stage-0", "stage-1", "stage-2"]
        );
    }

    // Part B: Dropping the consuming CloseBarrier::drain() future after first poll still runs Stage 1.
    {
        let (s0_started_tx, s0_started_rx) = oneshot::channel();
        let (s0_release_tx, s0_release_rx) = oneshot::channel();
        let (s1_ran_tx, s1_ran_rx) = oneshot::channel();

        let mut barrier = CloseBarrier::new();
        barrier.add_deferred(0, "s0", move || {
            let _ = s0_started_tx.send(());
            Box::pin(async move {
                let _ = s0_release_rx.await;
                clean_report()
            })
        });
        barrier.add_deferred(1, "s1", move || {
            Box::pin(async move {
                let _ = s1_ran_tx.send(());
                clean_report()
            })
        });

        {
            let mut drain = Box::pin(barrier.drain());
            assert!(drain.as_mut().now_or_never().is_none());
            s0_started_rx.await.unwrap();
            // Drop the drain future before Stage 0 finishes!
        }
        s0_release_tx.send(()).unwrap();
        s1_ran_rx.await.unwrap();
    }
}

#[derive(Clone)]
struct DropTrackedSession {
    _token: Arc<DropCounter>,
    gate: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
}

struct DropCounter {
    live: Arc<AtomicUsize>,
}

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

impl DropTrackedSession {
    fn new(live: Arc<AtomicUsize>, gate: oneshot::Receiver<()>) -> Self {
        live.fetch_add(1, Ordering::SeqCst);
        Self {
            _token: Arc::new(DropCounter { live }),
            gate: Arc::new(Mutex::new(Some(gate))),
        }
    }
}

impl ManagedSession for DropTrackedSession {
    fn close_session(self) -> BoxFuture<'static, CloseReport> {
        let gate = self.gate.lock().unwrap().take();
        Box::pin(async move {
            if let Some(rx) = gate {
                let _ = rx.await;
            }
            drop(self);
            clean_report()
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn p1_5_abandoned_session_group_and_handles_reclaim_without_cycles() {
    let live_objects = Arc::new(AtomicUsize::new(0));
    let mut held_gates = Vec::new();

    {
        let group: SessionGroup<u32, DropTrackedSession> = SessionGroup::new();
        for key in 1..=3 {
            let (tx, rx) = oneshot::channel();
            held_gates.push(tx);
            group
                .adopt(key, DropTrackedSession::new(Arc::clone(&live_objects), rx))
                .unwrap();
        }
        assert_eq!(live_objects.load(Ordering::SeqCst), 3);

        // Move key 1 into DrainTable, then initiate close_all for keys 2 and 3.
        let closing1 = group.close_key(&1).unwrap();
        let mut close_all_fut = group.close_all();
        assert!(close_all_fut.as_mut().now_or_never().is_none());
        assert_eq!(live_objects.load(Ordering::SeqCst), 3);

        // Drop EVERY handle without awaiting or releasing any gate!
        drop(closing1);
        drop(close_all_fut);
        drop(group);
    }

    // Because there are zero reference cycles, every session and draining future
    // MUST have been dropped immediately even while their gates remain unreleased.
    assert_eq!(
        live_objects.load(Ordering::SeqCst),
        0,
        "reference cycle leaked abandoned SessionGroup sessions"
    );
    drop(held_gates);
}

#[tokio::test]
async fn p1_6_concurrent_reconcile_cannot_resurrect_removed_key() {
    // Subtest A: Reconcile([1]) pauses in spawn while Reconcile([]) removes key 1.
    {
        let live = Arc::new(AtomicUsize::new(0));
        let group: SessionGroup<u32, TrackedSession> = SessionGroup::new();
        let (entered_tx, entered_rx) = mpsc::sync_channel(0);
        let (resume_tx, resume_rx) = mpsc::sync_channel(0);

        let bg_group = group.clone();
        let bg_live = Arc::clone(&live);
        let t1 = std::thread::spawn(move || {
            bg_group
                .reconcile([1], move |key| {
                    entered_tx.send(()).unwrap();
                    resume_rx.recv().unwrap();
                    Ok::<_, ()>(TrackedSession::new(
                        *key as usize,
                        Arc::clone(&bg_live),
                        clean_report(),
                        None,
                        None,
                    ))
                })
                .unwrap()
        });

        entered_rx.recv().unwrap();
        // Newer desired set removes key 1 while t1 is spawning it.
        let newer = group
            .reconcile(
                std::iter::empty::<u32>(),
                |_| -> Result<TrackedSession, ()> { unreachable!() },
            )
            .unwrap();
        assert!(newer.spawned.is_empty() && newer.closing.is_empty());

        resume_tx.send(()).unwrap();
        let stale_change = t1.join().unwrap();
        assert!(stale_change.spawned.is_empty());
        assert_eq!(stale_change.closing.len(), 1);
        assert!(!group.contains(&1));
        assert!(group.is_empty());

        let report = stale_change.wait_closed().await;
        assert!(report.is_clean());
        assert_eq!(live.load(Ordering::SeqCst), 0);
    }

    // Subtest B: ABA race — epoch 1 spawns key 1, epoch 2 removes key 1, epoch 3 re-desires
    // key 1 (spawn fails), then stale epoch 1 resumes; stale epoch 1 must STILL be retired.
    {
        let live = Arc::new(AtomicUsize::new(0));
        let group: SessionGroup<u32, TrackedSession> = SessionGroup::new();
        let (entered_tx, entered_rx) = mpsc::sync_channel(0);
        let (resume_tx, resume_rx) = mpsc::sync_channel(0);

        let bg_group = group.clone();
        let bg_live = Arc::clone(&live);
        let t1 = std::thread::spawn(move || {
            bg_group
                .reconcile([1], move |key| {
                    entered_tx.send(()).unwrap();
                    resume_rx.recv().unwrap();
                    Ok::<_, &'static str>(TrackedSession::new(
                        *key as usize,
                        Arc::clone(&bg_live),
                        clean_report(),
                        None,
                        None,
                    ))
                })
                .unwrap()
        });

        entered_rx.recv().unwrap();
        // Epoch 2 retires key 1.
        group
            .reconcile(
                std::iter::empty::<u32>(),
                |_| -> Result<TrackedSession, ()> { unreachable!() },
            )
            .unwrap();
        // Epoch 3 desires key 1 again, but its spawn fails so active still lacks key 1.
        let epoch3 = group
            .reconcile([1], |_| Err::<TrackedSession, &'static str>("unavailable"))
            .unwrap();
        assert_eq!(epoch3.errors, vec![(1, "unavailable")]);

        // Stale epoch 1 must NOT install its superseded session into epoch 3's desired slot.
        resume_tx.send(()).unwrap();
        let stale_change = t1.join().unwrap();
        assert!(stale_change.spawned.is_empty());
        assert_eq!(stale_change.closing.len(), 1);
        assert!(!group.contains(&1));

        let report = stale_change.wait_closed().await;
        assert!(report.is_clean());
        assert_eq!(live.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn p1_7_bridge_counts_only_applied_admissions_and_surfaces_panics() {
    // Subtest A: Target returns Admission::Busy on both InboxSink and GroupSink.
    {
        let source = spawn_node(16);
        let target = Arc::new(
            Engine::builder(HostWorkFeature::default())
                .external(1, |_| Some(1), NonZeroUsize::new(1).unwrap())
                .reserve_host(|_, intent| usize::from(matches!(intent, HostIntent::Start(_))))
                .start(|_, _, _| async { unreachable!("host-owned work") })
                .unwrap(),
        );
        // Saturate the single host-work slot so subsequent Start intents return Admission::Busy.
        let first = target
            .dispatch(HostIntent::Start("occupy".into()))
            .await
            .unwrap();
        assert_eq!(first.admission, Admission::Applied);

        let group: SessionGroup<u32, Arc<Engine<HostWorkFeature>>> = SessionGroup::new();
        group.adopt(1, Arc::clone(&target)).unwrap();

        let bridge = Bridge::from_engine(&source, 0)
            .unwrap()
            .route_to("inbox-busy", target.inbox(), |fact| match fact {
                NodeFact::Emitted(v) => Some(HostIntent::Start(format!("inbox-{v}"))),
                NodeFact::Recorded(_) => None,
            })
            .route_to_group("group-busy", group.clone(), true, |fact| match fact {
                NodeFact::Emitted(v) => vec![(1, HostIntent::Start(format!("group-{v}")))],
                NodeFact::Recorded(_) => vec![],
            })
            .start();

        source.dispatch(NodeIntent::Emit(9)).await.unwrap();
        assert!(source.begin_close().wait().await.is_clean());

        let report = bridge.wait().await;
        assert_eq!(report.delivered, 0);
        assert_eq!(report.total_errors, 2);
        assert_eq!(report.dropped_errors, 0);
        assert!(!report.is_clean());
        assert_eq!(
            report.errors,
            vec![
                RouteError::TargetRejected {
                    rule: "inbox-busy",
                    admission: Admission::Busy,
                },
                RouteError::TargetRejected {
                    rule: "group-busy",
                    admission: Admission::Busy,
                },
            ]
        );

        let mut barrier = CloseBarrier::new();
        barrier.add_session(0, "busy-bridge", bridge);
        let barrier_report = barrier.drain().await;
        assert!(!barrier_report.is_clean());
        assert_eq!(barrier_report.failure_count(), 1);

        // Cleanly shut down target (its single queued "occupy" task remains reported as outstanding).
        let target_report = group.close_all().await;
        assert_eq!(target_report.outcomes.len(), 1);
        assert_eq!(target_report.total_outstanding(), 1);
        drop(target);
    }

    // Subtest B: Panicking route mapper surfaces RouteError::BridgePanicked and fails CloseBarrier.
    {
        let source = spawn_node(16);
        let target = spawn_node(8);
        let bridge = Bridge::from_engine(&source, 0)
            .unwrap()
            .route_to("boom", target.inbox(), |fact| match fact {
                NodeFact::Emitted(_) => panic!("simulated route mapper panic"),
                NodeFact::Recorded(_) => None,
            })
            .start();

        source.dispatch(NodeIntent::Emit(1)).await.unwrap();
        let report = bridge.wait().await;
        assert!(!report.is_clean());
        assert_eq!(report.total_errors, 1);
        assert_eq!(report.errors, vec![RouteError::BridgePanicked]);

        let mut barrier = CloseBarrier::new();
        barrier.add_session(0, "panicked-bridge", bridge);
        let barrier_report = barrier.drain().await;
        assert!(!barrier_report.is_clean());
        assert_eq!(barrier_report.failure_count(), 1);

        assert!(source.begin_close().wait().await.is_clean());
        assert!(target.begin_close().wait().await.is_clean());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn p1_8_bridge_bounds_retained_errors_while_preserving_exact_counts() {
    // Subtest A: Error buffer strictly bounded to max_errors while total/dropped counts stay exact.
    {
        let source = spawn_node(64);
        let target = spawn_node(8);
        assert!(target.begin_close().wait().await.is_clean());

        let bridge = Bridge::from_engine(&source, 0)
            .unwrap()
            .max_errors(4)
            .route_to("to-closed", target.inbox(), |fact| match fact {
                NodeFact::Emitted(v) => Some(NodeIntent::Record(*v)),
                NodeFact::Recorded(_) => None,
            })
            .start();

        for i in 0..50 {
            source.dispatch(NodeIntent::Emit(i)).await.unwrap();
        }
        assert!(source.begin_close().wait().await.is_clean());

        let report = bridge.wait().await;
        assert_eq!(report.delivered, 0);
        assert_eq!(report.errors.len(), 4);
        assert_eq!(report.total_errors, 50);
        assert_eq!(report.dropped_errors, 46);
        assert!(!report.is_clean());
        assert!(
            report
                .errors
                .iter()
                .all(|e| *e == RouteError::TargetClosed { rule: "to-closed" })
        );
    }

    // Subtest B: stop_on_target_closed halts immediately on first TargetClosed.
    {
        let source = spawn_node(64);
        let target = spawn_node(8);
        assert!(target.begin_close().wait().await.is_clean());

        let bridge = Bridge::from_engine(&source, 0)
            .unwrap()
            .max_errors(4)
            .stop_on_target_closed(true)
            .route_to("to-closed", target.inbox(), |fact| match fact {
                NodeFact::Emitted(v) => Some(NodeIntent::Record(*v)),
                NodeFact::Recorded(_) => None,
            })
            .start();

        for i in 0..20 {
            source.dispatch(NodeIntent::Emit(i)).await.unwrap();
        }
        let report = bridge.wait().await;
        assert_eq!(report.delivered, 0);
        assert_eq!(report.total_errors, 1);
        assert_eq!(report.dropped_errors, 0);
        assert_eq!(
            report.errors,
            vec![RouteError::TargetClosed { rule: "to-closed" }]
        );
        assert!(!report.is_clean());

        assert!(source.begin_close().wait().await.is_clean());
    }
}

mod property_tests {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        Reconcile(Vec<u8>),
        Adopt(u8),
        CloseKey(u8),
        Dispatch(u8, u32),
        ReleaseDraining,
    }

    fn op_strategy() -> impl Strategy<Value = Op> {
        prop_oneof![
            prop::collection::vec(0u8..5, 0..5).prop_map(Op::Reconcile),
            (0u8..5).prop_map(Op::Adopt),
            (0u8..5).prop_map(Op::CloseKey),
            (0u8..5, 0u32..50).prop_map(|(k, v)| Op::Dispatch(k, v)),
            Just(Op::ReleaseDraining),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 48,
            failure_persistence: None,
            ..ProptestConfig::default()
        })]
        #[test]
        fn random_multi_session_lifecycles_drain_cleanly_with_zero_leaks(
            ops in prop::collection::vec(op_strategy(), 1..25)
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let live = Arc::new(AtomicUsize::new(0));
                let spawned_total = Arc::new(AtomicUsize::new(0));
                let group: SessionGroup<u8, TrackedSession> = SessionGroup::new();
                let mut model_active: BTreeSet<u8> = BTreeSet::new();
                let mut gates: Vec<oneshot::Sender<()>> = Vec::new();
                let mut pending_closes = Vec::new();

                for op in ops {
                    match op {
                        Op::Reconcile(keys) => {
                            let desired: BTreeSet<u8> = keys.iter().copied().collect();
                            let change = group
                                .reconcile(keys, |_| {
                                    let id = spawned_total.fetch_add(1, Ordering::SeqCst) + 1;
                                    let (tx, rx) = oneshot::channel();
                                    gates.push(tx);
                                    Ok::<_, ()>(TrackedSession::new(
                                        id,
                                        Arc::clone(&live),
                                        clean_report(),
                                        Some(rx),
                                        None,
                                    ))
                                })
                                .unwrap();
                            pending_closes.extend(change.closing);
                            model_active = desired;
                        }
                        Op::Adopt(key) => {
                            let id = spawned_total.fetch_add(1, Ordering::SeqCst) + 1;
                            let (tx, rx) = oneshot::channel();
                            gates.push(tx);
                            let session = TrackedSession::new(
                                id,
                                Arc::clone(&live),
                                clean_report(),
                                Some(rx),
                                None,
                            );
                            if let Some(closing) = group.adopt(key, session).unwrap() {
                                pending_closes.push(closing);
                            }
                            model_active.insert(key);
                        }
                        Op::CloseKey(key) => {
                            let removed = group.close_key(&key);
                            assert_eq!(removed.is_some(), model_active.remove(&key));
                            if let Some(closing) = removed {
                                pending_closes.push(closing);
                            }
                        }
                        Op::Dispatch(key, _val) => {
                            assert_eq!(group.contains(&key), model_active.contains(&key));
                        }
                        Op::ReleaseDraining => {
                            for tx in gates.drain(..) {
                                let _ = tx.send(());
                            }
                            for closing in pending_closes.drain(..) {
                                assert!(closing.wait().await.is_clean());
                            }
                        }
                    }
                    let actual_keys: BTreeSet<u8> = group.keys().into_iter().collect();
                    assert_eq!(actual_keys, model_active);
                }

                // Release all remaining gates and close the group via CloseBarrier.
                for tx in gates.drain(..) {
                    let _ = tx.send(());
                }
                let mut barrier = CloseBarrier::new();
                barrier.add_group(0, "prop", group.clone());
                let report = barrier.drain().await;
                assert!(report.is_clean());
                assert_eq!(live.load(Ordering::SeqCst), 0);
                assert!(group.is_empty());
                assert_eq!(group.draining_len(), 0);
                // Calling close_all again returns the identical cached BarrierReport.
                let again = group.close_all().await;
                assert_eq!(again.outcomes.len(), report.outcomes.len());
                assert!(again.is_clean());
            });
        }
    }
}
