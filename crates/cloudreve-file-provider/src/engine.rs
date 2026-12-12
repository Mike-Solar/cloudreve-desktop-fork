use crate::{backend, ffi::OperationControl, model::Operation, store::DomainStore};
use anyhow::Result;
use cloudreve_sync::DriveConfig;
use serde_json::Value;
use std::{path::PathBuf, sync::Arc};
use tokio_util::sync::CancellationToken;

/// Process-local entry point for native filesystem adapters.
///
/// The Swift extension uses the C/JSON bridge, while in-process adapters such as
/// FUSE can use the same backend without serializing requests through FFI.
pub struct ProviderEngine {
    storage_root: PathBuf,
    domain: String,
}

impl ProviderEngine {
    pub fn new(storage_root: PathBuf, domain: impl Into<String>) -> Self {
        Self {
            storage_root,
            domain: domain.into(),
        }
    }

    fn store(&self) -> Result<DomainStore> {
        DomainStore::open(&self.storage_root, &self.domain, &CancellationToken::new())
    }

    pub fn save_config(&self, config: &DriveConfig) -> Result<()> {
        self.store()?.save_config(config)
    }

    pub fn config(&self) -> Result<DriveConfig> {
        self.store()?.config()
    }

    pub fn delete_config(&self) -> Result<()> {
        let path = self.store()?.directory.join("config.json");
        match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn execute(&self, operation: Operation) -> Result<Value> {
        backend::execute(self.store()?, operation, Arc::<OperationControl>::default()).await
    }
}
