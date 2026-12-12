//! Synthetic directory. Replace only this driver to use a real Rust repository.
use crate::{Reply, Row, Work};

fn title(id: u32) -> String {
    format!("Rust {id:02}")
}

pub fn answer(work: Work) -> Reply {
    match work {
        Work::Fetch(query) => {
            let term = query.to_lowercase();
            Reply::Candidates(
                (1..=45)
                    .filter(|id| title(*id).to_lowercase().contains(&term))
                    .collect(),
            )
        }
        // The index still knows about record 20, which has since been removed.
        Work::Resolve(ids) => Reply::Rows(
            ids.into_iter()
                .filter(|id| *id != 20)
                .map(|id| Row {
                    id,
                    title: title(id),
                })
                .collect(),
        ),
    }
}

pub async fn execute(work: Work) -> Reply {
    // Give UI and cancellation a turn. TestStore drives replies without sleeping.
    #[cfg(not(target_arch = "wasm32"))]
    tokio::time::sleep(std::time::Duration::from_millis(35)).await;
    #[cfg(target_arch = "wasm32")]
    gloo_timers::future::TimeoutFuture::new(35).await;
    answer(work)
}
