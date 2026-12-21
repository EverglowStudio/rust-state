//! Check a synthetic search session against the expected host commands and views.
use rust_state::{Effect, Input, Metrics, Recorder, Recording};
use search_demo::{Intent, MetricKind, Reply, Row, Search, Work};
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
            "start" => Input::Send(Intent::Start {
                query: "synthetic".to_owned(),
            }),
            // One button retries a failed page or requests the next one.
            "more" if recorder.state().failed => Input::Send(Intent::Retry),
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
        let tx = recorder.dispatch(input);
        let step = tx.step;
        assert_eq!(frame["seq"], step.seq);
        if step.admission != rust_state::Admission::Applied {
            assert_eq!(step.admission, rust_state::Admission::Stale);
            ignored.push(step.seq);
        }
        let commands: Vec<_> = step
            .effects
            .into_iter()
            .map(|e| match e {
                Effect::Cancel { id } => json!({"type":"cancel","id":id}),
                Effect::Notify { .. } => panic!("search must request a reply"),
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
        let v = tx.view;
        assert_eq!(
            frame["view"],
            json!({
                "shown":v.rows.len(),"pending":v.pending,"more":v.more,"failed":v.failed
            }),
            "step {}",
            step.seq
        );
        metrics.extend(tx.metrics);
    }
    assert_eq!(ignored, [4, 17]);
    let batch = metrics.drain();
    assert_eq!(batch.dropped, 0);
    assert_eq!(
        batch.events.iter().filter(|m| m.latency.is_some()).count(),
        5
    );
    assert_eq!(
        batch.events.iter().map(|m| m.kind).collect::<Vec<_>>(),
        [
            MetricKind::SearchStarted,
            MetricKind::SearchStarted,
            MetricKind::PageNonempty,
            MetricKind::MoreStarted,
            MetricKind::ResolveFailed,
            MetricKind::RetryStarted,
            MetricKind::PageNonempty,
            MetricKind::MoreStarted,
            MetricKind::PageNonempty,
            MetricKind::SearchStarted,
            MetricKind::SearchStarted,
            MetricKind::NoCandidates,
        ]
    );
    let tape = recorder.finish();
    assert_eq!(tape.steps(), 19);
    let bytes = serde_json::to_vec(&tape).unwrap();
    let parsed: Recording<Search> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        parsed.replay().unwrap(),
        Search {
            query: "synthetic".into(),
            ..Search::default()
        }
    );
    assert_eq!(
        parsed.metrics().map(|(seq, _)| seq).collect::<Vec<_>>(),
        [1, 3, 6, 7, 9, 10, 11, 12, 13, 15, 18, 19]
    );
    assert!(parsed.metrics().map(|(_, event)| event).eq(&batch.events));
    assert!(metrics.drain().events.is_empty());
}
