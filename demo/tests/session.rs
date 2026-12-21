#![cfg(not(target_arch = "wasm32"))]
use futures_util::StreamExt;
use search_demo::{Intent, MetricKind::*, Session, SessionError};
#[cfg(feature = "qa")]
fn limits(frames: usize) -> rust_state::QaLimits {
    rust_state::QaLimits::new(
        frames.try_into().unwrap(),
        (4usize * 1024 * 1024).try_into().unwrap(),
    )
}
use tokio::time::{Duration, timeout};

fn start(query: &str) -> Intent {
    Intent::Start {
        query: query.into(),
    }
}

#[tokio::test]
async fn slow_observers_do_not_duplicate_metrics_or_lose_latest_state() {
    timeout(Duration::from_secs(3), async {
        let session = Session::open().await.unwrap();
        let mut fast = session.updates();
        let mut slow = session.updates();
        assert_eq!(fast.next().await.unwrap().unwrap().revision, 0);
        assert!(matches!(
            session.dispatch(start(&"界".repeat(100))).await,
            Err(SessionError::QueryTooLong)
        ));
        session.enable_metrics(true);
        session.dispatch(start("rust")).await.unwrap();
        let first = loop {
            let frame = fast.next().await.unwrap().unwrap();
            if !frame.view.pending {
                break frame;
            }
        };
        assert_eq!(first.view.rows.len(), 19);
        // Fetch -> resolve involves two jobs but no visible change between them.
        assert_eq!(first.revision, 2);
        assert_eq!(slow.next().await.unwrap().unwrap(), first);
        assert_eq!(session.updates().next().await.unwrap().unwrap(), first);
        assert_eq!(session.snapshot().unwrap(), first);
        let report = session.drain_metrics();
        assert_eq!(
            report.events.iter().map(|m| m.kind).collect::<Vec<_>>(),
            [SearchStarted, PageNonempty]
        );
        assert_eq!(report.dropped, 0);
        assert!(session.drain_metrics().events.is_empty());
        session.dispatch(Intent::More).await.unwrap();
        let (a, b) = tokio::join!(session.shutdown(), session.shutdown());
        a.unwrap();
        b.unwrap();
        assert!(fast.next().await.is_none());
        assert!(session.updates().next().await.is_none());
        assert!(session.snapshot().is_none());
        assert!(matches!(
            session.dispatch(Intent::More).await,
            Err(SessionError::Closed)
        ));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dropping_the_last_owner_wakes_a_waiting_reader() {
    let session = Session::open().await.unwrap();
    let mut stream = session.updates();
    assert_eq!(stream.next().await.unwrap().unwrap().revision, 0);
    drop(session);
    assert!(
        timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .is_none()
    );
}

#[cfg(feature = "qa")]
#[tokio::test]
async fn live_and_replay_share_a_transition_but_only_live_records() {
    timeout(Duration::from_secs(3), async {
        let session = Session::record_for_qa(rust_state::QaMode::Full, limits(10)).unwrap();
        let mut stream = session.updates();
        session.enable_metrics(true);
        session.dispatch(start("rust 45")).await.unwrap();
        let view = loop {
            let view = stream.next().await.unwrap().unwrap().view;
            if !view.rows.is_empty() {
                break view;
            }
        };
        let tape = session.finish_recording().await.unwrap().unwrap();
        let events = session.drain_metrics().events;
        assert_eq!(
            events.iter().map(|m| m.kind).collect::<Vec<_>>(),
            [SearchStarted, PageNonempty]
        );
        let json = serde_json::to_string(&events).unwrap();
        assert!(!json.contains("rust") && !json.contains("45") && !json.contains("query"));
        assert_eq!(tape.steps(), 3);
        let oracle = tape.full_oracle().unwrap();
        assert!(oracle.transitions().last().unwrap().step.time_ms > 0);
        assert_eq!(
            oracle
                .transitions()
                .flat_map(|t| t.metrics.iter().copied())
                .collect::<Vec<_>>(),
            events
        );
        assert_eq!(tape.replay().unwrap().rows, view.rows);
        assert!(session.drain_metrics().events.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn production_metrics_require_consent_and_can_be_revoked() {
    let session = Session::open().await.unwrap();
    session.dispatch(start("private")).await.unwrap();
    assert!(session.drain_metrics().events.is_empty());
    session.enable_metrics(true);
    session.dispatch(start("another")).await.unwrap();
    session.enable_metrics(false);
    session.dispatch(Intent::Reset).await.unwrap();
    session.enable_metrics(true);
    assert!(session.drain_metrics().events.is_empty());
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_terminal_reply_ends_the_stream_with_an_error() {
    use rust_state::Engine;
    use search_demo::{Reply, Search};
    let engine = Engine::start(Search::default(), |_| async { Reply::Rows(vec![]) }).unwrap();
    let mut stream = engine.updates();
    engine.dispatch(start("bad driver")).await.unwrap();
    timeout(Duration::from_secs(2), async {
        loop {
            if stream
                .next()
                .await
                .expect("expected terminal error")
                .is_err()
            {
                break;
            }
        }
        assert!(stream.next().await.is_none());
        assert!(engine.shutdown().await.is_err());
    })
    .await
    .unwrap();
}

#[cfg(feature = "qa")]
#[tokio::test]
async fn superseding_an_in_flight_effect_drops_its_future_and_never_counts_a_result() {
    use rust_state::Engine;
    use search_demo::{Reply, Search};
    use tokio::sync::oneshot;
    let (started, active) = oneshot::channel();
    let (held, dropped) = oneshot::channel::<()>();
    let mut signals = Some((started, held));
    let engine = Engine::record(
        Search::default(),
        move |_| {
            let signals = signals.take();
            async move {
                if let Some((started, _guard)) = signals {
                    let _ = started.send(());
                    std::future::pending::<()>().await;
                }
                Reply::Candidates(vec![])
            }
        },
        rust_state::QaMode::Compact,
        limits(5),
    )
    .unwrap();
    timeout(Duration::from_secs(2), async {
        engine.enable_metrics(true);
        engine.dispatch(start("old")).await.unwrap();
        active.await.unwrap();
        engine.dispatch(start("new")).await.unwrap();
        assert!(dropped.await.is_err());
        let mut stream = engine.updates();
        while stream.next().await.unwrap().unwrap().view.pending {}
        let tape = engine.finish_recording().await.unwrap().unwrap();
        assert_eq!(
            engine
                .drain_metrics()
                .events
                .iter()
                .map(|e| e.kind)
                .collect::<Vec<_>>(),
            [SearchStarted, SearchStarted, NoCandidates]
        );
        assert_eq!(tape.replay().unwrap().query, "new");
    })
    .await
    .unwrap();
}
