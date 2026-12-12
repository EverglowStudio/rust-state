use crate::{Session, Subscription};
use std::sync::Arc;
use wasm_bindgen::prelude::*;

/// One worker owns the Rust session and forwards value snapshots to the page.
#[wasm_bindgen]
pub struct WebSession {
    owner: Arc<Session>,
    stream: Arc<Subscription>,
}

#[wasm_bindgen]
impl WebSession {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        let owner = Session::new();
        Self {
            stream: owner.subscribe(),
            owner,
        }
    }

    pub fn start(&self, query: String) -> bool {
        self.owner.start(query)
    }
    pub fn more(&self) -> bool {
        self.owner.more()
    }
    pub fn reset(&self) -> bool {
        self.owner.reset()
    }

    pub fn enable_metrics(&self, enabled: bool) {
        self.owner.enable_metrics(enabled);
    }
    pub fn drain_metrics(&self) -> String {
        serde_json::to_string(&self.owner.drain_metrics()).unwrap()
    }

    pub async fn next_json(&self) -> Option<String> {
        self.stream
            .next()
            .await
            .map(|v| serde_json::to_string(&v).unwrap())
    }

    pub async fn shutdown(&self) {
        self.owner.shutdown().await;
    }
}

impl Default for WebSession {
    fn default() -> Self {
        Self::new()
    }
}
