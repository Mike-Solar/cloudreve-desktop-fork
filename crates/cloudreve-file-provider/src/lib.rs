mod backend;
mod activity;
mod engine;
mod ffi;
mod model;
mod store;
#[cfg(test)]
mod tests;
#[cfg(target_os = "macos")]
mod watcher;

#[cfg(target_os = "macos")]
pub mod manager;
#[cfg(target_os = "macos")]
pub mod native;

pub use engine::ProviderEngine;
pub use model::{ConflictChoice, ConflictInfo, Item, Operation, ProviderError, ROOT};
