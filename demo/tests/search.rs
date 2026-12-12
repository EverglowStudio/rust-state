use rust_state_core::{
    Admission,
    Effect::{Cancel, Run},
    TestStore,
};
use search_demo::{Fact, Intent, Reply, Row, Search, Stage, Work};

fn row(id: u32) -> Row {
    Row {
        id,
        title: format!("test-{id}"),
    }
}

#[test]
fn cancellation_retry_and_duplicates_are_exhaustive() {
    let mut s = TestStore::new(Search::default());
    s.send(
        Intent::Start("a".into()),
        |s| s.pending = Some((1, Stage::Fetch)),
        [Run {
            id: 1,
            work: Work::Fetch("a".into()),
        }],
        [],
    );
    s.send(
        Intent::Start("b".into()),
        |s| s.pending = Some((2, Stage::Fetch)),
        [
            Cancel { id: 1 },
            Run {
                id: 2,
                work: Work::Fetch("b".into()),
            },
        ],
        [],
    );
    s.late(1, Reply::Candidates(vec![900]));
    s.receive(
        2,
        Reply::Candidates(vec![10, 11]),
        |s| {
            s.candidates = vec![10, 11];
            s.pending = Some((3, Stage::Resolve { count: 2 }));
        },
        [Run {
            id: 3,
            work: Work::Resolve(vec![10, 11]),
        }],
        [],
    );
    s.send(Intent::More, |_| {}, [], []);
    s.receive(
        3,
        Reply::Failed,
        |s| {
            s.pending = None;
            s.failed = true;
        },
        [],
        [Fact::ResolveFailed],
    );
    s.send(
        Intent::More,
        |s| {
            s.pending = Some((4, Stage::Resolve { count: 2 }));
            s.failed = false;
        },
        [Run {
            id: 4,
            work: Work::Resolve(vec![10, 11]),
        }],
        [],
    );
    s.receive(
        4,
        Reply::Rows(vec![row(11)]),
        |s| {
            s.rows = vec![row(11)];
            s.pending = None;
            s.offset = 2;
        },
        [],
        [Fact::PageApplied { kept: 1 }],
    );
    s.late(4, Reply::Failed);
    s.send(Intent::More, |_| {}, [], []);
    s.send(Intent::Reset, |s| *s = Search::default(), [], []);
    s.finish();
}

#[test]
fn invalid_pages_preserve_the_pending_task_until_a_valid_reply() {
    for rows in [vec![row(2), row(1)], vec![row(1), row(1)], vec![row(99)]] {
        let mut s = TestStore::new(Search {
            candidates: vec![1, 2],
            ..Search::default()
        });
        s.send(
            Intent::More,
            |s| s.pending = Some((1, Stage::Resolve { count: 2 })),
            [Run {
                id: 1,
                work: Work::Resolve(vec![1, 2]),
            }],
            [],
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
            [],
            [Fact::PageApplied { kept: 0 }],
        );
        s.finish();
    }
}

#[test]
fn first_fetch_failure_and_empty_results_are_distinct() {
    let mut s = TestStore::new(Search::default());
    s.send(
        Intent::Start("x".into()),
        |s| s.pending = Some((1, Stage::Fetch)),
        [Run {
            id: 1,
            work: Work::Fetch("x".into()),
        }],
        [],
    );
    s.receive(
        1,
        Reply::Failed,
        |s| {
            s.pending = None;
            s.failed = true;
        },
        [],
        [Fact::FetchFailed],
    );
    s.send(
        Intent::Start("y".into()),
        |s| {
            s.failed = false;
            s.pending = Some((2, Stage::Fetch));
        },
        [Run {
            id: 2,
            work: Work::Fetch("y".into()),
        }],
        [],
    );
    s.receive(
        2,
        Reply::Candidates(vec![]),
        |s| s.pending = None,
        [],
        [Fact::EmptySearch],
    );
    s.finish();
}

#[test]
fn blank_query_cancels_but_never_fetches_or_counts_as_no_matches() {
    let mut s = TestStore::new(Search::default());
    s.send(
        Intent::Start("  abc ".into()),
        |s| s.pending = Some((1, Stage::Fetch)),
        [Run {
            id: 1,
            work: Work::Fetch("abc".into()),
        }],
        [],
    );
    s.reject(1, Reply::Candidates(vec![1, 1]), Admission::InvalidReply);
    s.send(
        Intent::Start("   ".into()),
        |s| *s = Search::default(),
        [Cancel { id: 1 }],
        [],
    );
    s.late(1, Reply::Candidates(vec![]));
    s.finish();
}
