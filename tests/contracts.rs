use rust_state_core::{
    Admission, Context, Effect, Expected, Feature, Input, Metrics, Store, TestStore,
};
use std::num::NonZeroUsize;

#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct Probe(Vec<u8>);

impl Feature for Probe {
    type Intent = u8;
    type Reply = u8;
    type Work = u8;
    type Fact = u8;
    type View = ();
    type Metric = ();
    fn view(&self) {}
    const SCHEMA: &'static str = "test/v1";
    fn reduce(&mut self, input: &Input<u8, u8>, cx: &mut Context<u8, u8>) {
        match input {
            Input::Send(n) => {
                cx.run(*n);
            }
            Input::Receive { reply, .. } => {
                self.0.push(*reply);
                cx.fact(*reply);
            }
        }
    }
}

#[test]
fn independent_tasks_can_reply_out_of_order_exactly_once() {
    let mut store = Store::new(Probe::default());
    let _ = store.send(4);
    let _ = store.send(8);
    assert_eq!(store.receive(9, 0).step.admission, Admission::UnknownTask);
    assert_eq!(store.receive(2, 8).step.facts, [8]);
    assert_eq!(store.receive(2, 0).step.admission, Admission::Stale);
    assert_eq!(store.receive(1, 4).step.facts, [4]);
    assert_eq!(store.state().0, [8, 4]);
    assert!(store.pending().is_empty());
}

#[test]
#[should_panic(expected = "unfinished tasks")]
fn finish_detects_an_unresolved_job() {
    let mut s = TestStore::new(Probe::default());
    s.send(
        1,
        |_| {},
        Expected {
            effects: vec![Effect::Run { id: 1, work: 1 }],
            ..Expected::default()
        },
    );
    s.finish();
}

#[test]
#[should_panic(expected = "step 1 effects")]
fn unexpected_effects_fail_at_the_originating_step() {
    let mut s = TestStore::new(Probe::default());
    s.send(1, |_| {}, Expected::default());
}

#[test]
#[should_panic(expected = "step 2 state")]
fn missing_state_change_fails_the_test() {
    let mut s = TestStore::new(Probe::default());
    s.send(
        1,
        |_| {},
        Expected {
            effects: vec![Effect::Run { id: 1, work: 1 }],
            ..Expected::default()
        },
    );
    s.receive(
        1,
        7,
        |_| {},
        Expected {
            facts: vec![7],
            ..Expected::default()
        },
    );
}

#[test]
#[should_panic(expected = "step 2 facts")]
fn missing_fact_fails_the_test() {
    let mut s = TestStore::new(Probe::default());
    s.send(
        1,
        |_| {},
        Expected {
            effects: vec![Effect::Run { id: 1, work: 1 }],
            ..Expected::default()
        },
    );
    s.receive(1, 7, |s| s.0.push(7), Expected::default());
}

#[test]
#[should_panic(expected = "without finish")]
fn forgetting_finish_is_detected() {
    let _s = TestStore::new(Probe::default());
}

#[test]
fn consent_capacity_loss_and_revocation() {
    let mut metrics = Metrics::new(NonZeroUsize::new(2).unwrap());
    metrics.record(0);
    assert!(metrics.drain().events.is_empty());
    metrics.set_enabled(true);
    for event in 1..=4 {
        metrics.record(event);
    }
    let batch = metrics.drain();
    assert_eq!(batch.events, [3, 4]);
    assert_eq!(batch.dropped, 2);
    assert_eq!(metrics.drain().dropped, 0);
    for event in 5..=7 {
        metrics.record(event);
    }
    metrics.set_enabled(false);
    metrics.set_enabled(true);
    let empty = metrics.drain();
    assert!(empty.events.is_empty());
    assert_eq!(empty.dropped, 0);
}

#[test]
fn replay_injects_the_recorded_clock_and_rejects_regressions() {
    use rust_state_core::Recorder;
    #[derive(Clone, Default, Debug, PartialEq, Eq)]
    struct Ticks(Vec<u64>);
    impl Feature for Ticks {
        type Intent = ();
        type Reply = ();
        type Work = ();
        type Fact = ();
        type View = ();
        type Metric = ();
        fn view(&self) {}
        const SCHEMA: &'static str = "test.clock/v1";
        fn reduce(&mut self, _: &Input<(), ()>, cx: &mut Context<(), ()>) {
            self.0.push(cx.now_ms());
        }
    }
    let mut recorder = Recorder::new(Ticks::default(), NonZeroUsize::new(3).unwrap());
    let _ = recorder.dispatch_at(15, Input::Send(()));
    let rejected = recorder.dispatch_at(14, Input::Send(()));
    assert_eq!(rejected.step.admission, Admission::TimeWentBack);
    let _ = recorder.dispatch_at(42, Input::Send(()));
    assert_eq!(recorder.finish().replay().unwrap(), Ticks(vec![15, 42]));
}
