#![cfg(not(target_arch = "wasm32"))]
use search_demo::{Metric, Session};
use tokio::time::{Duration, timeout};

#[tokio::test]
async fn slow_observer_gets_the_latest_frame_without_double_counting() {
    timeout(Duration::from_secs(3), async {
        let session = Session::new();
        let fast = session.subscribe();
        let slow = session.subscribe();
        assert_eq!(fast.next().await.unwrap().revision, 0);
        assert!(!session.start("界".repeat(100)));
        session.enable_metrics(true);
        assert!(session.start("rust".into()));
        let first = loop {
            let frame = fast.next().await.unwrap();
            if !frame.pending {
                break frame;
            }
        };
        assert_eq!(first.rows.len(), 19);
        assert_eq!(slow.next().await.unwrap(), first);
        assert_eq!(session.subscribe().next().await.unwrap(), first);
        let report = session.drain_metrics();
        assert_eq!(report.events, [Metric::PageNonempty]);
        assert_eq!(report.dropped, 0);
        assert!(session.drain_metrics().events.is_empty());
        assert!(session.more());
        let ((), ()) = tokio::join!(session.shutdown(), session.shutdown());
        assert!(fast.next().await.unwrap().closed);
        assert!(fast.next().await.is_none());
        assert!(session.subscribe().next().await.unwrap().closed);
        assert!(!session.more());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dropping_the_last_owner_wakes_a_waiting_reader() {
    let session = Session::new();
    let sub = session.subscribe();
    assert_eq!(sub.next().await.unwrap().revision, 0);
    drop(session);
    let last = timeout(Duration::from_secs(2), sub.next())
        .await
        .unwrap()
        .unwrap();
    assert!(last.closed);
}

#[test]
fn analytics_has_a_finite_wire_vocabulary() {
    use search_demo::Fact::*;
    let events = [
        EmptySearch,
        PageApplied { kept: 0 },
        PageApplied { kept: 17 },
        FetchFailed,
        ResolveFailed,
    ]
    .map(Metric::from);
    assert_eq!(
        serde_json::to_value(events).unwrap(),
        serde_json::json!([
            "no_candidates",
            "page_empty",
            "page_nonempty",
            "fetch_failed",
            "resolve_failed"
        ])
    );
}

#[tokio::test]
async fn recording_the_actual_actor_does_not_duplicate_effects_or_metrics() {
    timeout(Duration::from_secs(3), async {
        let (session, recording) = Session::record_for_qa(std::num::NonZeroUsize::new(10).unwrap());
        let sub = session.subscribe();
        session.enable_metrics(true);
        assert!(session.start("rust 45".into()));
        let view = loop {
            let v = sub.next().await.unwrap();
            if !v.rows.is_empty() {
                break v;
            }
        };
        session.shutdown().await;
        assert_eq!(session.drain_metrics().events, [Metric::PageNonempty]);
        let tape = recording.await.unwrap().unwrap();
        assert_eq!(tape.steps(), 3);
        assert_eq!(tape.replay().unwrap().rows, view.rows);
        assert!(session.drain_metrics().events.is_empty());
    })
    .await
    .unwrap();
}
