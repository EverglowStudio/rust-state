//! Use the same actor as the five UIs, then verify a trusted synthetic QA tape.
use futures_util::StreamExt;
use rust_state::{Divergence, QaLimits, QaMode, QaTape};
use search_demo::{Intent, Search, Session};
use std::{error::Error, fs, io::Write, num::NonZeroUsize};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let diverged = |e: Divergence| format!("replay diverged: {e}");
    let limits = QaLimits::new(
        NonZeroUsize::new(64).unwrap(),
        NonZeroUsize::new(4 * 1024 * 1024).unwrap(),
    );
    let tape: QaTape<Search> = match args.as_slice() {
        [mode, file] if mode == "record" => {
            let session = Session::record_for_qa(QaMode::Full, limits)?;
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
            fs::File::create_new(file)?.write_all(&recording.to_bytes())?;
            recording
        }
        [mode, file] if mode == "verify" || mode == "inspect" => {
            if fs::metadata(file)?.len() > limits.bytes.get() as u64 {
                return Err("fixture exceeds 4 MiB".into());
            }
            let tape = QaTape::<Search>::from_bytes(&fs::read(file)?, limits)?;
            if mode == "inspect" {
                for step in tape.full_oracle()?.trace() {
                    println!("{step}");
                }
                tape.replay().map_err(diverged)?;
                println!("verified {} steps", tape.steps());
                return Ok(());
            }
            tape
        }
        _ => return Err("usage: replay [record|verify|inspect] <trusted-fixture.rsta>".into()),
    };
    let state = tape.replay().map_err(diverged)?;
    println!("replayed {} steps, {} rows", tape.steps(), state.rows.len());
    Ok(())
}
