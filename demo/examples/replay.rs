//! Use the same actor as the five UIs, then verify a trusted synthetic QA tape.
use futures_util::StreamExt;
use rust_state::{Divergence, Recording};
use search_demo::{Intent, Search, Session};
use std::{error::Error, fs, num::NonZeroUsize};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let diverged = |e: Divergence| format!("replay diverged: {e}");
    let tape: Recording<Search> = match args.as_slice() {
        [mode, file] if mode == "record" => {
            let session = Session::record_for_qa(NonZeroUsize::new(64).unwrap())?;
            let mut stream = session.updates();
            session.enable_metrics(true);
            session
                .dispatch(Intent::Start {
                    query: "rust".into(),
                })
                .await?;
            while let Some(view) = stream.next().await {
                let view = view?.view;
                if view.failed {
                    return Err("demo search failed".into());
                }
                if view.pending || view.rows.is_empty() {
                    continue;
                }
                if !view.more {
                    break;
                }
                session.dispatch(Intent::More).await?;
            }
            let recording = session
                .finish_recording()
                .await?
                .ok_or("missing recording")?;
            println!("live metrics={}", session.drain_metrics().events.len());
            let out = fs::File::create_new(file)?;
            serde_json::to_writer_pretty(out, &recording)?;
            recording
        }
        [mode, file] if mode == "verify" || mode == "inspect" => {
            if fs::metadata(file)?.len() > 4 * 1024 * 1024 {
                return Err("fixture exceeds 4 MiB".into());
            }
            // A parser error can quote private values or arbitrary keys.
            let tape: Recording<Search> =
                serde_json::from_slice(&fs::read(file)?).map_err(|_| "invalid QA recording")?;
            if mode == "inspect" {
                for step in tape.trace() {
                    println!("{step}");
                }
                tape.verify().map_err(diverged)?;
                println!("verified {} steps", tape.steps());
                return Ok(());
            }
            tape
        }
        _ => return Err("usage: replay [record|verify|inspect] <trusted-fixture.json>".into()),
    };
    let state = tape.replay().map_err(diverged)?;
    println!("replayed {} steps, {} rows", tape.steps(), state.rows.len());
    Ok(())
}
