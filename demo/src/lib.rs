pub mod catalog;
mod search;
pub use search::*;
mod session;
pub use session::*;

#[cfg(not(target_arch = "wasm32"))]
uniffi::setup_scaffolding!();

#[cfg(target_arch = "wasm32")]
mod web;
