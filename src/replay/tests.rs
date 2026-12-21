use super::*;
use crate::{Context, Step};
use std::collections::BTreeMap;

// Deliberately neither Debug nor Serialize. Map keys and values are both private.
#[derive(Clone, PartialEq)]
struct Probe;

impl Feature for Probe {
    type ExpectedReply = ();
    fn expected(_: &Self::Work) {}
    fn accepts(&self, _: u64, _: &(), _: &Self::Reply) -> bool {
        true
    }
    type Intent = String;
    type Reply = String;
    type Work = String;
    type Fact = String;
    type View = ();
    type Metric = BTreeMap<String, String>;
    const SCHEMA: &'static str = "test.probe/v1";

    fn view(&self) {}

    fn reduce(&mut self, input: &Input<String, String>, cx: &mut Context<String, String>) {
        if let Input::Send(key) = input {
            let id = cx.run(key.clone());
            cx.cancel(id);
            cx.run(key.clone());
            cx.fact(key.clone());
        }
    }

    fn metrics(
        &self,
        input: &Input<String, String>,
        _: &Step<String, String>,
    ) -> Vec<Self::Metric> {
        match input {
            Input::Send(key) => vec![
                BTreeMap::new(),
                BTreeMap::from([(key.clone(), "private-value".into())]),
            ],
            Input::Receive { .. } => vec![],
        }
    }
}

fn sample() -> Recording<Probe> {
    let mut recorder = Recorder::new(Probe, NonZeroUsize::new(2).unwrap());
    let sent = recorder.send("private-key".into());
    let Some(Effect::Run { id, .. }) = sent.step.effects.last() else {
        panic!()
    };
    let done = recorder.receive(*id, "private-reply".into());
    assert_eq!(done.step.admission, Admission::Applied);
    recorder.finish()
}

#[test]
fn trace_only_exposes_shape_and_counts() {
    let tape = sample();
    assert_eq!(tape.verify(), Ok(()));
    assert_eq!(
        format!("{tape:?}"),
        "Tape { checkpoint_seq: 0, steps: 2, .. }"
    );
    let trace = tape
        .trace()
        .map(|step| step.to_string())
        .collect::<Vec<_>>();
    assert_eq!(
        trace,
        [
            "schema test.probe/v1 phase active step 1 Send Applied runs=2 cancels=1 notifications=0 facts=1 metrics=2 pending=1 draining=0",
            "schema test.probe/v1 phase idle step 2 Receive Applied runs=0 cancels=0 notifications=0 facts=0 metrics=0 pending=0 draining=0",
        ]
    );
}

#[test]
fn metrics_borrow_each_recorded_value_in_emission_order() {
    let tape = sample();
    let mut metrics = tape.metrics();
    for expected in &tape.frames[0].transition.metrics {
        let (seq, metric) = metrics.next().unwrap();
        assert_eq!(seq, 1);
        assert!(std::ptr::eq(metric, expected));
    }
    assert!(metrics.next().is_none());
}

#[test]
fn only_the_first_different_index_is_reported_even_when_lengths_differ() {
    let mut tape = sample();
    let metrics = &mut tape.frames[0].transition.metrics;
    metrics[1].insert("private-extra-key".into(), "private-extra-value".into());
    metrics.push(BTreeMap::new());
    tape.frames[1].after.seq = 99;
    let err = tape.verify().unwrap_err();
    assert_eq!(
        err.to_string(),
        "schema test.probe/v1 phase active step 1 Metrics(1) at transition.metrics[1]"
    );
    assert!(!format!("{err:?}").contains("private"));
    assert_eq!(tape.replay().err().as_ref(), Some(&err));
    assert_eq!(tape.replay_prefix(&[], &[]).err().as_ref(), Some(&err));

    tape.frames[0].transition.step.effects[1] = Effect::Cancel { id: 814_701 };
    let err = tape.verify().unwrap_err();
    assert_eq!(
        err.to_string(),
        "schema test.probe/v1 phase active step 1 Effects(1) at transition.step.effects[1].id"
    );
}
