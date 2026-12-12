use rust_state_core::{
    Admission,
    Effect::{Cancel, Run},
    Expected, TestStore,
};
use search_demo::{
    Fact, Intent, Latency, Metric, MetricKind::*, Reply, Row, Search, SearchView, Stage, Work,
};

fn row(id: u32) -> Row {
    Row {
        id,
        title: format!("test-{id}"),
    }
}
fn start(query: &str) -> Intent {
    Intent::Start {
        query: query.into(),
    }
}
fn pending(query: &str) -> SearchView {
    SearchView {
        query: query.into(),
        pending: true,
        ..Default::default()
    }
}
fn event(kind: search_demo::MetricKind, latency: Option<Latency>) -> Metric {
    Metric { kind, latency }
}

#[test]
fn cancellation_retry_and_duplicates_are_exhaustive() {
    let mut s = TestStore::new(Search::default());
    s.send(
        start("a"),
        |s| {
            s.query = "a".into();
            s.pending = Some((1, Stage::Fetch));
        },
        Expected {
            effects: vec![Run {
                id: 1,
                work: Work::Fetch("a".into()),
            }],
            view: pending("a"),
            metrics: vec![event(SearchStarted, None)],
            ..Default::default()
        },
    );
    s.advance_ms(5);
    s.send(
        start("b"),
        |s| {
            s.query = "b".into();
            s.started_ms = 5;
            s.pending = Some((2, Stage::Fetch));
        },
        Expected {
            effects: vec![
                Cancel { id: 1 },
                Run {
                    id: 2,
                    work: Work::Fetch("b".into()),
                },
            ],
            view: pending("b"),
            metrics: vec![event(SearchStarted, None)],
            ..Default::default()
        },
    );
    s.late(1, Reply::Candidates(vec![900]));
    s.advance_ms(35);
    s.receive(
        2,
        Reply::Candidates(vec![10, 11]),
        |s| {
            s.candidates = vec![10, 11];
            s.pending = Some((3, Stage::Resolve { count: 2 }));
        },
        Expected {
            effects: vec![Run {
                id: 3,
                work: Work::Resolve(vec![10, 11]),
            }],
            view: pending("b"),
            ..Default::default()
        },
    );
    s.send(
        Intent::More,
        |_| {},
        Expected {
            view: pending("b"),
            ..Default::default()
        },
    );
    s.advance_ms(15);
    let failed = SearchView {
        query: "b".into(),
        failed: true,
        ..Default::default()
    };
    s.receive(
        3,
        Reply::Failed,
        |s| {
            s.pending = None;
            s.failed = true;
        },
        Expected {
            facts: vec![Fact::ResolveFailed],
            metrics: vec![event(ResolveFailed, Some(Latency::Under200Ms))],
            view: failed.clone(),
            ..Default::default()
        },
    );
    s.send(
        Intent::More,
        |_| {},
        Expected {
            view: failed,
            ..Default::default()
        },
    );
    s.advance_ms(1000);
    s.send(
        Intent::Retry,
        |s| {
            s.pending = Some((4, Stage::Resolve { count: 2 }));
            s.started_ms = 1055;
            s.failed = false;
        },
        Expected {
            effects: vec![Run {
                id: 4,
                work: Work::Resolve(vec![10, 11]),
            }],
            view: pending("b"),
            metrics: vec![event(RetryStarted, None)],
            ..Default::default()
        },
    );
    s.advance_ms(49);
    let complete = SearchView {
        query: "b".into(),
        rows: vec![row(11)],
        ..Default::default()
    };
    s.receive(
        4,
        Reply::Rows(vec![row(11)]),
        |s| {
            s.rows = vec![row(11)];
            s.pending = None;
            s.offset = 2;
        },
        Expected {
            view: complete.clone(),
            facts: vec![Fact::PageApplied { kept: 1 }],
            metrics: vec![event(PageNonempty, Some(Latency::Under50Ms))],
            ..Default::default()
        },
    );
    s.late(4, Reply::Failed);
    s.send(
        Intent::More,
        |_| {},
        Expected {
            view: complete,
            ..Default::default()
        },
    );
    s.send(
        Intent::Reset,
        |s| *s = Search::default(),
        Expected::default(),
    );
    s.finish();
}

#[test]
fn invalid_pages_preserve_the_pending_task_until_a_valid_reply() {
    for rows in [vec![row(2), row(1)], vec![row(1), row(1)], vec![row(99)]] {
        let mut s = TestStore::new(Search {
            query: "a".into(),
            candidates: vec![1, 2],
            failed: true,
            ..Search::default()
        });
        s.send(
            Intent::Retry,
            |s| {
                s.failed = false;
                s.pending = Some((1, Stage::Resolve { count: 2 }));
            },
            Expected {
                effects: vec![Run {
                    id: 1,
                    work: Work::Resolve(vec![1, 2]),
                }],
                view: pending("a"),
                metrics: vec![event(RetryStarted, None)],
                ..Default::default()
            },
        );
        s.reject(0, Reply::Failed, Admission::UnknownTask);
        s.reject(2, Reply::Failed, Admission::UnknownTask);
        s.reject(1, Reply::Candidates(vec![3]), Admission::InvalidReply);
        s.reject(1, Reply::Rows(rows), Admission::InvalidReply);
        s.receive(
            1,
            Reply::Rows(vec![]),
            |s| {
                s.pending = None;
                s.offset = 2;
            },
            Expected {
                facts: vec![Fact::PageApplied { kept: 0 }],
                metrics: vec![event(PageEmpty, Some(Latency::Under50Ms))],
                view: SearchView {
                    query: "a".into(),
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        s.finish();
    }
}

#[test]
fn fetch_retry_uses_committed_query_and_resets_latency() {
    let mut s = TestStore::new(Search::default());
    s.send(
        start(" x "),
        |s| {
            s.query = "x".into();
            s.pending = Some((1, Stage::Fetch));
        },
        Expected {
            effects: vec![Run {
                id: 1,
                work: Work::Fetch("x".into()),
            }],
            view: pending("x"),
            metrics: vec![event(SearchStarted, None)],
            ..Default::default()
        },
    );
    s.advance_ms(5000);
    s.receive(
        1,
        Reply::Failed,
        |s| {
            s.pending = None;
            s.failed = true;
        },
        Expected {
            facts: vec![Fact::FetchFailed],
            metrics: vec![event(FetchFailed, Some(Latency::AtLeast5S))],
            view: SearchView {
                query: "x".into(),
                failed: true,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    s.send(
        Intent::Retry,
        |s| {
            s.failed = false;
            s.started_ms = 5000;
            s.pending = Some((2, Stage::Fetch));
        },
        Expected {
            effects: vec![Run {
                id: 2,
                work: Work::Fetch("x".into()),
            }],
            view: pending("x"),
            metrics: vec![event(RetryStarted, None)],
            ..Default::default()
        },
    );
    s.receive(
        2,
        Reply::Candidates(vec![]),
        |s| s.pending = None,
        Expected {
            facts: vec![Fact::EmptySearch],
            metrics: vec![event(NoCandidates, Some(Latency::Under50Ms))],
            view: SearchView {
                query: "x".into(),
                ..Default::default()
            },
            ..Default::default()
        },
    );
    s.finish();
}

#[test]
fn blank_query_cancels_but_never_counts_as_no_matches() {
    let mut s = TestStore::new(Search::default());
    s.send(
        start(" abc "),
        |s| {
            s.query = "abc".into();
            s.pending = Some((1, Stage::Fetch));
        },
        Expected {
            effects: vec![Run {
                id: 1,
                work: Work::Fetch("abc".into()),
            }],
            view: pending("abc"),
            metrics: vec![event(SearchStarted, None)],
            ..Default::default()
        },
    );
    s.reject(1, Reply::Candidates(vec![1, 1]), Admission::InvalidReply);
    s.send(
        start("   "),
        |s| *s = Search::default(),
        Expected {
            effects: vec![Cancel { id: 1 }],
            ..Default::default()
        },
    );
    s.late(1, Reply::Candidates(vec![]));
    s.finish();
}

#[test]
#[should_panic(expected = "step 1 view")]
fn missing_ui_change_fails_at_its_origin() {
    let mut s = TestStore::new(Search::default());
    s.send(
        start("x"),
        |s| {
            s.query = "x".into();
            s.pending = Some((1, Stage::Fetch));
        },
        Expected {
            effects: vec![Run {
                id: 1,
                work: Work::Fetch("x".into()),
            }],
            ..Default::default()
        },
    );
}

#[test]
#[should_panic(expected = "step 1 metrics")]
fn missing_telemetry_fails_at_its_origin() {
    let mut s = TestStore::new(Search::default());
    s.send(
        start("x"),
        |s| {
            s.query = "x".into();
            s.pending = Some((1, Stage::Fetch));
        },
        Expected {
            view: pending("x"),
            effects: vec![Run {
                id: 1,
                work: Work::Fetch("x".into()),
            }],
            ..Default::default()
        },
    );
}
