use crate::{Intent, Metric, Search, SearchView, catalog};
use futures_util::StreamExt;
use rust_state::{ActorError, BoxStream, Engine, Published};
#[cfg(feature = "qa")]
use rust_state::{QaLimits, QaMode, QaTape, RecordingError};
use std::sync::Arc;

#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum SessionError {
    #[error("query exceeds 256 UTF-8 bytes")]
    QueryTooLong,
    #[error("session closed")]
    Closed,
    #[error("state writer failed")]
    WriterFailed,
}

impl From<ActorError> for SessionError {
    fn from(error: ActorError) -> Self {
        match error {
            ActorError::Closed | ActorError::Cancelled => Self::Closed,
            _ => Self::WriterFailed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct Snapshot {
    pub revision: u64,
    pub view: SearchView,
}

impl From<Published<SearchView>> for Snapshot {
    fn from(value: Published<SearchView>) -> Self {
        Self {
            revision: value.revision,
            view: value.view,
        }
    }
}

#[derive(uniffi::Record)]
pub struct Report {
    pub events: Vec<Metric>,
    pub dropped: u64,
}

#[derive(uniffi::Object)]
pub struct Session {
    engine: Engine<Search>,
}

#[uniffi::export]
impl Session {
    /// The fork enters its shared runtime for async constructors.
    #[uniffi::constructor]
    pub async fn open() -> Result<Arc<Self>, SessionError> {
        let engine = Engine::start(Search::default(), catalog::execute)?;
        Ok(Arc::new(Self { engine }))
    }

    pub async fn dispatch(&self, intent: Intent) -> Result<(), SessionError> {
        if matches!(&intent, Intent::Start { query } if query.len() > 256) {
            return Err(SessionError::QueryTooLong);
        }
        self.engine.dispatch(intent).await?;
        Ok(())
    }

    pub fn snapshot(&self) -> Option<Snapshot> {
        self.engine.snapshot().map(Into::into)
    }

    pub fn updates(&self) -> BoxStream<'static, Result<Snapshot, SessionError>> {
        Box::pin(
            self.engine
                .updates()
                .map(|v| v.map(Into::into).map_err(Into::into)),
        )
    }

    pub fn enable_metrics(&self, enabled: bool) {
        self.engine.enable_metrics(enabled);
    }

    pub fn drain_metrics(&self) -> Report {
        let batch = self.engine.drain_metrics();
        Report {
            events: batch.events,
            dropped: batch.dropped,
        }
    }

    pub async fn shutdown(&self) -> Result<(), SessionError> {
        Ok(self.engine.shutdown().await?)
    }
}

#[cfg(feature = "qa")]
impl Session {
    /// Intentionally absent from generated bindings.
    pub fn record_for_qa(mode: QaMode, limits: QaLimits) -> Result<Arc<Self>, RecordingError> {
        let engine = Engine::record(Search::default(), catalog::execute, mode, limits)?;
        Ok(Arc::new(Self { engine }))
    }

    pub async fn finish_recording(&self) -> Result<Option<QaTape<Search>>, RecordingError> {
        self.engine.finish_recording().await
    }
}
