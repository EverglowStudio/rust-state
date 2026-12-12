//! Compare against a separately captured TypeScript consumer, then replay Rust.
use rust_state_core::{Effect, Input, Metrics, Recorder, Recording};
use search_demo::{Intent, Metric, Reply, Row, Search, Work};
use serde_json::{Value, json};
use std::{collections::BTreeMap, num::NonZeroUsize};

#[test]
fn host_trace_matches_all_19_inputs_and_only_five_outcomes() {
    let host: Value = serde_json::from_str(include_str!("fixtures/host.json")).unwrap();
    assert_eq!(host["version"], 1);
    assert_eq!(host["count"], 19);
    let mut recorder = Recorder::new(Search::default(), NonZeroUsize::new(19).unwrap());
    let mut metrics = Metrics::new(NonZeroUsize::new(16).unwrap());
    metrics.set_enabled(true);
    let mut issued = BTreeMap::new();
    let mut ignored = vec![];
    for frame in host["steps"].as_array().unwrap() {
        let raw = &frame["input"];
        let id = || raw["id"].as_u64().unwrap();
        let input = match raw["type"].as_str().unwrap() {
            "start" => Input::Send(Intent::Start("synthetic".to_owned())),
            "more" => Input::Send(Intent::More),
            "account_changed" => Input::Send(Intent::Reset),
            "fetched" => Input::Receive {
                id: id(),
                reply: Reply::Candidates((1..=raw["total"].as_u64().unwrap() as u32).collect()),
            },
            "resolved" => {
                let ids: &Vec<u32> = &issued[&id()];
                let kept = raw["kept"].as_u64().unwrap() as usize;
                let rows = ids[..kept]
                    .iter()
                    .map(|id| Row {
                        id: *id,
                        title: format!("row-{id}"),
                    })
                    .collect();
                Input::Receive {
                    id: id(),
                    reply: Reply::Rows(rows),
                }
            }
            "failed" => Input::Receive {
                id: id(),
                reply: Reply::Failed,
            },
            other => panic!("unexpected input {other}"),
        };
        let step = recorder.dispatch(input);
        assert_eq!(frame["seq"], step.seq);
        if step.admission != rust_state_core::Admission::Applied {
            assert_eq!(step.admission, rust_state_core::Admission::Stale);
            ignored.push(step.seq);
        }
        let commands: Vec<_> = step
            .effects
            .into_iter()
            .map(|e| match e {
                Effect::Cancel { id } => json!({"type":"cancel","id":id}),
                Effect::Run {
                    id,
                    work: Work::Fetch(_),
                } => json!({"type":"fetch","id":id}),
                Effect::Run {
                    id,
                    work: Work::Resolve(ids),
                } => {
                    let offset = ids[0] - 1;
                    let count = ids.len();
                    assert_eq!(
                        ids,
                        (offset + 1..=offset + count as u32).collect::<Vec<_>>()
                    );
                    issued.insert(id, ids);
                    json!({"type":"resolve","id":id,"offset":offset,"count":count})
                }
            })
            .collect();
        assert_eq!(frame["commands"], json!(commands), "step {}", step.seq);
        let v = recorder.state().view(step.seq);
        assert_eq!(
            frame["view"],
            json!({
                "shown":v.rows.len(),"pending":v.pending,"more":v.more,"failed":v.failed
            }),
            "step {}",
            step.seq
        );
        for fact in step.facts {
            metrics.record(Metric::from(fact));
        }
    }
    assert_eq!(ignored, [4, 17]);
    assert_eq!(
        metrics.drain().events,
        [
            Metric::PageNonempty,
            Metric::ResolveFailed,
            Metric::PageNonempty,
            Metric::PageNonempty,
            Metric::NoCandidates
        ]
    );
    let tape = recorder.finish().unwrap();
    assert_eq!(tape.steps(), 19);
    let bytes = serde_json::to_vec(&tape).unwrap();
    let parsed: Recording<Search> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed.replay().unwrap(), Search::default());
    assert!(metrics.drain().events.is_empty());
}
