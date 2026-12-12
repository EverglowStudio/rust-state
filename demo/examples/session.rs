use futures_util::StreamExt;
use search_demo::{Intent, Session, SessionError};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), SessionError> {
    let session = Session::open().await?;
    session.enable_metrics(true);
    let mut updates = session.updates();
    session
        .dispatch(Intent::Start {
            query: "rust".into(),
        })
        .await?;
    while let Some(frame) = updates.next().await {
        let frame = frame?;
        let view = frame.view;
        println!(
            "v{} rows={} pending={} more={}",
            frame.revision,
            view.rows.len(),
            view.pending,
            view.more
        );
        if view.pending {
            continue;
        }
        if view.more {
            session.dispatch(Intent::More).await?;
        } else {
            session.shutdown().await?;
        }
    }
    let report = session.drain_metrics();
    println!("metrics={:?} dropped={}", report.events, report.dropped);
    Ok(())
}
