use rust_state_core::{Input, Mismatch, Recorder, Recording};
use search_demo::{Intent, Reply, Search, Stage};
use serde_json::{Value, json};
use std::num::NonZeroUsize;

fn sample(capacity: usize) -> Recorder<Search> {
    let mut recorder = Recorder::new(Search::default(), NonZeroUsize::new(capacity).unwrap());
    let _ = recorder.dispatch_at(15, Input::Send(Intent::Start { query: "qa".into() }));
    let _ = recorder.dispatch_at(
        93,
        Input::Receive {
            id: 1,
            reply: Reply::Candidates(vec![]),
        },
    );
    recorder
}

#[test]
fn first_divergence_is_reported_with_no_raw_payload() {
    let valid = serde_json::to_value(sample(4).finish()).unwrap();
    for (pointer, replacement, error) in [
        ("/format", json!(1), Mismatch::Format),
        ("/schema", json!("other/v1"), Mismatch::Schema),
        ("/end_seq", json!(3), Mismatch::Incomplete),
        (
            "/frames/0/transition/step/seq",
            json!(2),
            Mismatch::Sequence(1),
        ),
        (
            "/frames/1/transition/input/Receive/id",
            json!(99),
            Mismatch::Admission(2),
        ),
        (
            "/frames/0/transition/input/Send/Start/query",
            json!("changed"),
            Mismatch::Effects(1),
        ),
        (
            "/frames/1/transition/step/facts",
            json!([]),
            Mismatch::Facts(2),
        ),
        (
            "/frames/0/after/state/failed",
            json!(true),
            Mismatch::State(1),
        ),
        (
            "/frames/1/transition/view/failed",
            json!(true),
            Mismatch::View(2),
        ),
        (
            "/frames/1/transition/metrics/0/latency",
            json!("under50_ms"),
            Mismatch::Metrics(2),
        ),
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
fn capacity_one_keeps_a_pending_checkpoint_and_replays_its_reply() {
    let tape = sample(1).finish();
    assert_eq!(tape.checkpoint_seq(), 1);
    assert_eq!(tape.steps(), 1);
    assert_eq!(tape.transitions().next().unwrap().step.seq, 2);
    let restored: Recording<Search> =
        serde_json::from_slice(&serde_json::to_vec(&tape).unwrap()).unwrap();
    assert_eq!(
        restored.replay().unwrap(),
        Search {
            query: "qa".into(),
            started_ms: 15,
            ..Default::default()
        }
    );
    let mut corrupt = serde_json::to_value(tape).unwrap();
    corrupt["checkpoint"]["tasks"]["active"] = json!([2]);
    let bad: Recording<Search> = serde_json::from_value(corrupt).unwrap();
    assert_eq!(bad.replay(), Err(Mismatch::Checkpoint));
}

#[test]
fn prefix_allows_pending_work_but_ci_requires_a_complete_flow() {
    let mut recorder = sample(1);
    let _ = recorder.dispatch(Input::Send(Intent::Start {
        query: "new".into(),
    }));
    let tape = recorder.finish();
    assert_eq!(tape.replay(), Err(Mismatch::Unfinished(3)));
    assert_eq!(
        tape.replay_prefix().unwrap().pending,
        Some((2, Stage::Fetch))
    );
}
