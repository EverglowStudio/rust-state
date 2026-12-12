use search_demo::Session;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let session = Session::new();
    let stream = session.subscribe();
    session.enable_metrics(true);
    assert!(session.start("rust".to_owned()));
    while let Some(view) = stream.next().await {
        println!(
            "v{}  rows={}  pending={}  more={}",
            view.revision,
            view.rows.len(),
            view.pending,
            view.more
        );
        if view.closed {
            break;
        }
        if !view.rows.is_empty() && !view.pending {
            if view.more {
                assert!(session.more());
            } else {
                let report = session.drain_metrics();
                println!("metrics={:?}  dropped={}", report.events, report.dropped);
                session.shutdown().await;
            }
        }
    }
}
