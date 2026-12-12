use napi_derive_ohos::napi;
use search_demo::{Session, Subscription};
use std::sync::Arc;

#[napi]
pub struct SearchSession {
    owner: Arc<Session>,
    stream: Arc<Subscription>,
}

#[napi]
impl SearchSession {
    #[napi(constructor)]
    pub fn new() -> Self {
        let owner = Session::new();
        Self {
            stream: owner.subscribe(),
            owner,
        }
    }

    #[napi]
    pub fn start(&self, query: String) -> bool {
        self.owner.start(query)
    }

    #[napi]
    pub fn more(&self) -> bool {
        self.owner.more()
    }

    #[napi]
    pub fn reset(&self) -> bool {
        self.owner.reset()
    }

    #[napi]
    pub fn enable_metrics(&self, enabled: bool) {
        self.owner.enable_metrics(enabled);
    }

    #[napi]
    pub fn drain_metrics(&self) -> String {
        serde_json::to_string(&self.owner.drain_metrics()).unwrap()
    }

    #[napi]
    pub async fn next_json(&self) -> Option<String> {
        self.stream
            .next()
            .await
            .map(|view| serde_json::to_string(&view).unwrap())
    }

    #[napi]
    pub async fn shutdown(&self) {
        self.owner.shutdown().await;
    }
}

impl Default for SearchSession {
    fn default() -> Self {
        Self::new()
    }
}
