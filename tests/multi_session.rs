//! Independent multi-session supervision, staged close barrier, declarative
//! cross-session routing, and deterministic drain/cancellation property tests.
#![cfg(all(feature = "runtime", not(target_arch = "wasm32")))]

use futures_util::{FutureExt, StreamExt};
use rust_runtime::actor::ActorError;
use rust_state::{
    AdoptError, BoxFuture, Bridge, CloseBarrier, CloseReport, Context, Engine, Feature, GapPolicy,
    Input, ManagedSession, RouteError, RouteTable, RoutedDelivery, SessionGroup, TaskId,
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
    fn close_session(&self) -> BoxFuture<'static, CloseReport> {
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

    // Release Stage 0 in reverse order (0b before 0a).
    s0b_tx.send(()).unwrap();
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
