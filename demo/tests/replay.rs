use rust_state_core::{Input, Mismatch, Recorder, Recording};
use search_demo::{Intent, Reply, Search};
use serde_json::{Value, json};
use std::num::NonZeroUsize;

fn sample(capacity: usize) -> Recorder<Search> {
    let mut recorder = Recorder::new(Search::default(), NonZeroUsize::new(capacity).unwrap());
    let _ = recorder.dispatch(Input::Send(Intent::Start("qa".into())));
    let _ = recorder.dispatch(Input::Receive {
        id: 1,
        reply: Reply::Candidates(vec![]),
    });
    recorder
}

#[test]
fn first_divergence_is_reported_with_no_raw_payload() {
    let valid = serde_json::to_value(sample(4).finish().unwrap()).unwrap();
    for (pointer, replacement, error) in [
        ("/format", json!(2), Mismatch::Format),
        ("/schema", json!("other/v1"), Mismatch::Schema),
        ("/count", json!(3), Mismatch::Incomplete),
        ("/frames/0/output/seq", json!(2), Mismatch::Sequence(1)),
        (
            "/frames/1/input/Receive/id",
            json!(99),
            Mismatch::Admission(2),
        ),
        (
            "/frames/0/input/Send/Start",
            json!("changed"),
            Mismatch::Effects(1),
        ),
        ("/frames/1/output/facts", json!([]), Mismatch::Facts(2)),
        ("/frames/0/state/failed", json!(true), Mismatch::State(1)),
    ] {
        let mut data = valid.clone();
        *data.pointer_mut(pointer).unwrap() = replacement;
        let tape: Recording<Search> = serde_json::from_value(data).unwrap();
        assert_eq!(tape.replay(), Err(error), "{pointer}");
    }
    let mut missing: Value = valid;
    missing["frames"].as_array_mut().unwrap().pop();
    let tape: Recording<Search> = serde_json::from_value(missing).unwrap();
    assert_eq!(tape.replay(), Err(Mismatch::Incomplete));
}

#[test]
fn full_buffer_does_not_stop_live_work_or_export_a_partial_tape() {
    let recorder = sample(1);
    assert_eq!(recorder.state(), &Search::default());
    assert_eq!(recorder.finish().unwrap_err(), Mismatch::Incomplete);
}
