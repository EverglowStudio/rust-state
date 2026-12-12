use rust_state_core::{Admission, TaskId, TestStore};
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
fn event(kind: search_demo::MetricKind, latency: Option<Latency>) -> Metric {
    Metric { kind, latency }
}

fn started(raw: &str, query: &str) -> (TestStore<Search>, TaskId) {
    let mut s = TestStore::new(Search::default(), SearchView::default());
    let fetch = s.send(start(raw), |e| {
        let id = e.run(Work::Fetch(query.into()));
        e.state.query = query.into();
        e.state.pending = Some((id, Stage::Fetch));
        e.view.query = query.into();
        e.view.pending = true;
        e.metric(event(SearchStarted, None));
        id
    });
    (s, fetch)
}

#[test]
fn cancellation_retry_and_duplicates_are_exhaustive() {
    let (mut s, first) = started("a", "a");
    s.advance_ms(5);
    let fetch = s.send(start("b"), |e| {
        e.cancel(first);
        let id = e.run(Work::Fetch("b".into()));
        e.state.query = "b".into();
        e.state.started_ms = 5;
        e.state.pending = Some((id, Stage::Fetch));
        e.view.query = "b".into();
        e.metric(event(SearchStarted, None));
        id
    });
    s.late(first, Reply::Candidates(vec![900]));
    s.advance_ms(35);
    let resolve = s.receive(fetch, Reply::Candidates(vec![10, 11]), |e| {
        let id = e.run(Work::Resolve(vec![10, 11]));
        e.state.candidates = vec![10, 11];
        e.state.pending = Some((id, Stage::Resolve { count: 2 }));
        id
    });
    s.send(Intent::More, |_| {});
    s.advance_ms(15);
    s.receive(resolve, Reply::Failed, |e| {
        e.state.pending = None;
        e.state.failed = true;
        e.view.pending = false;
        e.view.failed = true;
        e.fact(Fact::ResolveFailed);
        e.metric(event(ResolveFailed, Some(Latency::Under200Ms)));
    });
    s.send(Intent::More, |_| {});
    s.advance_ms(1000);
    let retry = s.send(Intent::Retry, |e| {
        let id = e.run(Work::Resolve(vec![10, 11]));
        e.state.pending = Some((id, Stage::Resolve { count: 2 }));
        e.state.started_ms = 1055;
        e.state.failed = false;
        e.view.pending = true;
        e.view.failed = false;
        e.metric(event(RetryStarted, None));
        id
    });
    s.advance_ms(49);
    s.receive(retry, Reply::Rows(vec![row(11)]), |e| {
        e.state.rows = vec![row(11)];
        e.state.pending = None;
        e.state.offset = 2;
        e.view.rows = vec![row(11)];
        e.view.pending = false;
        e.fact(Fact::PageApplied { kept: 1 });
        e.metric(event(PageNonempty, Some(Latency::Under50Ms)));
    });
    s.late(retry, Reply::Failed);
    s.send(Intent::More, |_| {});
    s.send(Intent::Reset, |e| {
        *e.state = Search::default();
        *e.view = SearchView::default();
    });
    s.finish();
}

#[test]
fn invalid_pages_preserve_the_pending_task_until_a_valid_reply() {
    for rows in [vec![row(2), row(1)], vec![row(1), row(1)], vec![row(99)]] {
        let mut s = TestStore::new(
            Search {
                query: "a".into(),
                candidates: vec![1, 2],
                failed: true,
                ..Search::default()
            },
            SearchView {
                query: "a".into(),
                failed: true,
                ..SearchView::default()
            },
        );
        let resolve = s.send(Intent::Retry, |e| {
            let id = e.run(Work::Resolve(vec![1, 2]));
            e.state.failed = false;
            e.state.pending = Some((id, Stage::Resolve { count: 2 }));
            e.view.pending = true;
            e.view.failed = false;
            e.metric(event(RetryStarted, None));
            id
        });
        s.reject(0, Reply::Failed, Admission::UnknownTask);
        s.reject(TaskId::MAX, Reply::Failed, Admission::UnknownTask);
        s.reject(resolve, Reply::Candidates(vec![3]), Admission::InvalidReply);
        s.reject(resolve, Reply::Rows(rows), Admission::InvalidReply);
        s.receive(resolve, Reply::Rows(vec![]), |e| {
            e.state.pending = None;
            e.state.offset = 2;
            e.view.pending = false;
            e.fact(Fact::PageApplied { kept: 0 });
            e.metric(event(PageEmpty, Some(Latency::Under50Ms)));
        });
        s.finish();
    }
}

#[test]
fn fetch_retry_uses_committed_query_and_resets_latency() {
    let (mut s, fetch) = started(" x ", "x");
    s.advance_ms(5000);
    s.receive(fetch, Reply::Failed, |e| {
        e.state.pending = None;
        e.state.failed = true;
        e.view.pending = false;
        e.view.failed = true;
        e.fact(Fact::FetchFailed);
        e.metric(event(FetchFailed, Some(Latency::AtLeast5S)));
    });
    let retry = s.send(Intent::Retry, |e| {
        let id = e.run(Work::Fetch("x".into()));
        e.state.failed = false;
        e.state.started_ms = 5000;
        e.state.pending = Some((id, Stage::Fetch));
        e.view.failed = false;
        e.view.pending = true;
        e.metric(event(RetryStarted, None));
        id
    });
    s.receive(retry, Reply::Candidates(vec![]), |e| {
        e.state.pending = None;
        e.view.pending = false;
        e.fact(Fact::EmptySearch);
        e.metric(event(NoCandidates, Some(Latency::Under50Ms)));
    });
    s.finish();
}

#[test]
fn blank_query_cancels_but_never_counts_as_no_matches() {
    let (mut s, fetch) = started(" abc ", "abc");
    s.reject(
        fetch,
        Reply::Candidates(vec![1, 1]),
        Admission::InvalidReply,
    );
    s.send(start("   "), |e| {
        e.cancel(fetch);
        *e.state = Search::default();
        *e.view = SearchView::default();
    });
    s.late(fetch, Reply::Candidates(vec![]));
    s.finish();
}

#[test]
#[should_panic(expected = "initial view")]
fn initial_view_is_checked_independently() {
    let _s = TestStore::new(
        Search::default(),
        SearchView {
            pending: true,
            ..SearchView::default()
        },
    );
}

#[test]
#[should_panic(expected = "step 1 view")]
fn missing_ui_change_fails_at_its_origin() {
    let mut s = TestStore::new(Search::default(), SearchView::default());
    s.send(start("x"), |e| {
        let id = e.run(Work::Fetch("x".into()));
        e.state.query = "x".into();
        e.state.pending = Some((id, Stage::Fetch));
        e.metric(event(SearchStarted, None));
    });
}

#[test]
#[should_panic(expected = "step 1 metrics")]
fn missing_telemetry_fails_at_its_origin() {
    let mut s = TestStore::new(Search::default(), SearchView::default());
    s.send(start("x"), |e| {
        let id = e.run(Work::Fetch("x".into()));
        e.state.query = "x".into();
        e.state.pending = Some((id, Stage::Fetch));
        e.view.query = "x".into();
        e.view.pending = true;
    });
}

#[test]
#[should_panic(expected = "step 2 metrics")]
fn wrong_latency_bucket_fails_at_its_origin() {
    let (mut s, fetch) = started("x", "x");
    s.receive(fetch, Reply::Failed, |e| {
        e.state.pending = None;
        e.state.failed = true;
        e.view.pending = false;
        e.view.failed = true;
        e.fact(Fact::FetchFailed);
        e.metric(event(FetchFailed, Some(Latency::AtLeast5S)));
    });
}
