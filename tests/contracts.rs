use rust_state::{Admission, Context, Feature, Input, Metrics, TaskId, TestStore};
use std::num::NonZeroUsize;

#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct Probe(Vec<u8>);

impl Feature for Probe {
    type ExpectedReply = ();
    fn expected(_: &Self::Work) {}
    fn accepts(&self, _: u64, _: &(), _: &Self::Reply) -> bool {
        true
    }
    type Intent = Vec<u8>;
    type Reply = u8;
    type Work = u8;
    type Fact = u8;
    type View = ();
    type Metric = ();
    fn view(&self) {}
    const SCHEMA: &'static str = "test/v1";
    fn reduce(&mut self, input: &Input<Vec<u8>, u8>, cx: &mut Context<u8, u8>) {
        match input {
            Input::Send(jobs) => {
                for job in jobs {
                    cx.run(*job);
                }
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
    let mut s = TestStore::new(Probe::default(), ());
    let (first, second) = s.send(vec![4, 8], |e| (e.run(4), e.run(8)));
    s.unknown_task(TaskId::MAX, 0);
    s.receive(second, 8, |e| {
        e.state.0.push(8);
        e.fact(8);
    });
    s.late(second, 0);
    s.receive(first, 4, |e| {
        e.state.0.push(4);
        e.fact(4);
    });
    s.finish();
}

#[test]
fn advancing_the_clock_returns_total_elapsed_time() {
    let mut s = TestStore::new(Probe::default(), ());
    assert_eq!(s.advance_ms(5), 5);
    assert_eq!(s.advance_ms(50), 55);
    assert_eq!(s.advance_ms(1000), 1055);
    s.finish();
}

#[test]
#[should_panic(expected = "test clock overflow")]
fn advancing_the_clock_cannot_wrap_around() {
    let mut s = TestStore::new(Probe::default(), ());
    s.advance_ms(u64::MAX);
    s.advance_ms(1);
}

#[test]
#[should_panic(expected = "step 1 tasks.active: unfinished tasks (1)")]
fn finish_detects_an_unresolved_job() {
    let mut s = TestStore::new(Probe::default(), ());
    s.send(vec![1], |e| e.run(1));
    s.finish();
}

#[test]
#[should_panic(expected = "step 1 effects[1]: unexpected")]
fn unexpected_effects_fail_at_the_originating_step() {
    let mut s = TestStore::new(Probe::default(), ());
    s.send(vec![1, 2], |e| e.run(1));
}

#[test]
#[should_panic(expected = "step 1 effects[0]: missing")]
fn a_missing_run_cannot_return_a_handle() {
    let mut s = TestStore::new(Probe::default(), ());
    s.send(vec![], |e| e.run(1));
}

#[test]
#[should_panic(expected = "step 1 effects[0].work: mismatch")]
fn work_arguments_must_match_in_order() {
    let mut s = TestStore::new(Probe::default(), ());
    s.send(vec![4, 8], |e| (e.run(8), e.run(4)));
}

#[test]
#[should_panic(expected = "step 2 admission: expected Applied, got UnknownTask")]
fn receiving_an_unknown_task_is_not_an_applied_step() {
    let mut s = TestStore::new(Probe::default(), ());
    s.send(vec![1], |e| e.run(1));
    s.receive(TaskId::MAX, 7, |_| {});
}

#[test]
#[should_panic(expected = "step 2 state: mismatch")]
fn missing_state_change_fails_the_test() {
    let mut s = TestStore::new(Probe::default(), ());
    let id = s.send(vec![1], |e| e.run(1));
    s.receive(id, 7, |e| e.fact(7));
}

#[test]
#[should_panic(expected = "step 2 facts[0]: unexpected")]
fn missing_fact_fails_the_test() {
    let mut s = TestStore::new(Probe::default(), ());
    let id = s.send(vec![1], |e| e.run(1));
    s.receive(id, 7, |e| e.state.0.push(7));
}

#[test]
#[should_panic(expected = "step 2 facts[0]: mismatch")]
fn wrong_fact_fails_the_test() {
    let mut s = TestStore::new(Probe::default(), ());
    let id = s.send(vec![1], |e| e.run(1));
    s.receive(id, 7, |e| {
        e.state.0.push(7);
        e.fact(8);
    });
}

#[test]
#[should_panic(expected = "without finish")]
fn forgetting_finish_is_detected() {
    let _s = TestStore::new(Probe::default(), ());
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
    use rust_state::Recorder;
    #[derive(Clone, Default, Debug, PartialEq, Eq)]
    struct Ticks(Vec<u64>);
    impl Feature for Ticks {
        type ExpectedReply = ();
        fn expected(_: &Self::Work) {}
        fn accepts(&self, _: u64, _: &(), _: &Self::Reply) -> bool {
            true
        }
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
