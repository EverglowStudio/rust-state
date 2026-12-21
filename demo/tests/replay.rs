use rust_state::{Input, Mismatch, Recorder, Recording};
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
    for (pointer, replacement, error, path) in [
        ("/format", json!(1), Mismatch::Format, "format"),
        ("/schema", json!("other/v1"), Mismatch::Schema, "schema"),
        ("/end_seq", json!(3), Mismatch::Incomplete, "end_seq"),
        (
            "/frames/0/transition/step/seq",
            json!(2),
            Mismatch::Sequence(1),
            "transition.step.seq",
        ),
        (
            "/frames/0/after/seq",
            json!(2),
            Mismatch::Sequence(1),
            "after.seq",
        ),
        (
            "/frames/1/transition/input/Receive/id",
            json!(99),
            Mismatch::Admission(2),
            "transition.step.admission",
        ),
        (
            "/frames/0/transition/input/Send/Start/query",
            json!("changed"),
            Mismatch::Effects(1),
            "transition.step.effects[0].work",
        ),
        (
            "/frames/1/transition/step/facts",
            json!([]),
            Mismatch::Facts(2),
            "transition.step.facts[0]",
        ),
        (
            "/frames/0/after/state/failed",
            json!(true),
            Mismatch::State(1),
            "after.state",
        ),
        (
            "/frames/0/after/tasks/active",
            json!([]),
            Mismatch::State(1),
            "after.tasks.active",
        ),
        (
            "/frames/0/after/tasks/last",
            json!(2),
            Mismatch::State(1),
            "after.tasks.last",
        ),
        (
            "/frames/0/after/time_ms",
            json!(70),
            Mismatch::State(1),
            "after.time_ms",
        ),
        (
            "/frames/1/transition/view/failed",
            json!(true),
            Mismatch::View(2),
            "transition.view",
        ),
        (
            "/frames/1/transition/metrics/0/latency",
            json!("under50_ms"),
            Mismatch::Metrics(2),
            "transition.metrics[0]",
        ),
    ] {
        let mut data = valid.clone();
        *data.pointer_mut(pointer).unwrap() = replacement;
        let tape: Recording<Search> = serde_json::from_value(data).unwrap();
        let detail = tape.replay().unwrap_err();
        assert_eq!(detail.mismatch, error, "{pointer}");
        assert_eq!(detail.path, path, "{pointer}");
        assert_eq!(
            tape.replay_prefix(&[], &[]).unwrap_err(),
            detail,
            "{pointer}"
        );
    }
    let mut missing: Value = valid;
    missing["frames"].as_array_mut().unwrap().pop();
    let tape: Recording<Search> = serde_json::from_value(missing).unwrap();
    let detail = tape.replay().unwrap_err();
    assert_eq!(detail.mismatch, Mismatch::Incomplete);
    assert_eq!(detail.path, "end_seq");
    assert_eq!(tape.replay_prefix(&[], &[]).unwrap_err(), detail);
}

#[test]
fn capacity_one_keeps_a_pending_checkpoint_and_replays_its_reply() {
    let tape = sample(1).finish();
    assert_eq!(tape.checkpoint_seq(), 1);
    assert_eq!(tape.steps(), 1);
    assert_eq!(tape.transitions().next().unwrap().step.seq, 2);
    assert_eq!(tape.trace().next().unwrap().seq, 2);
    assert!(tape.metrics().map(|(seq, _)| seq).eq([2]));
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
    let detail = bad.replay().unwrap_err();
    assert_eq!(detail.mismatch, Mismatch::Checkpoint);
    assert_eq!(detail.path, "checkpoint.tasks.active");
    assert_eq!(bad.replay_prefix(&[], &[]).unwrap_err(), detail);
}

#[test]
fn prefix_allows_pending_work_but_ci_requires_a_complete_flow() {
    let mut recorder = sample(1);
    let _ = recorder.dispatch(Input::Send(Intent::Start {
        query: "new".into(),
    }));
    let tape = recorder.finish();
    let detail = tape.replay().unwrap_err();
    assert_eq!(detail.mismatch, Mismatch::Unfinished(3));
    assert_eq!(detail.path, "after.tasks.active");
    assert_eq!(tape.verify().unwrap_err(), detail);
    assert_eq!(
        tape.replay_prefix(&[2], &[]).unwrap().pending,
        Some((2, Stage::Fetch))
    );

    let mut corrupt = serde_json::to_value(tape).unwrap();
    corrupt["frames"][0]["transition"]["metrics"] = json!([]);
    let bad: Recording<Search> = serde_json::from_value(corrupt).unwrap();
    let detail = bad.replay_prefix(&[], &[]).unwrap_err();
    assert_eq!(detail.mismatch, Mismatch::Metrics(3));
    assert_eq!(detail.path, "transition.metrics[0]");
    assert_eq!(bad.replay().unwrap_err(), detail);
}
