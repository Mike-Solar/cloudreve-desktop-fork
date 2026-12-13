use crate::{
    backend,
    ffi::OperationControl,
    model::{Item, Operation},
    store::DomainStore,
};
use anyhow::{Context, Result};
use cloudreve_api::models::{explorer::FileEvent, uri::CrUri};
use cloudreve_sync::DriveConfig;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{future::Future, path::PathBuf, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

/// Process-local entry point for native filesystem adapters.
///
/// The Swift extension uses the C/JSON bridge, while in-process adapters such as
/// FUSE can use the same backend without serializing requests through FFI.
#[derive(Clone)]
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

    fn store_with_control(&self, control: &OperationControl) -> Result<DomainStore> {
        DomainStore::open(&self.storage_root, &self.domain, &control.cancel)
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

    pub fn has_full_tree_snapshot(&self) -> Result<bool> {
        Ok(self.store()?.state()?.full_tree)
    }

    pub fn item_by_uri(&self, uri: &str) -> Result<Option<Item>> {
        let target = CrUri::new(uri)?.pure_uri(&[])?.to_string();
        Ok(self.store()?.state()?.items.into_values().find(|item| {
            CrUri::new(&item.uri)
                .and_then(|uri| uri.pure_uri(&[]))
                .map(|uri| uri.to_string() == target)
                .unwrap_or(false)
        }))
    }

    pub fn cached_content_path(&self, item: &Item) -> PathBuf {
        let mut digest = Sha256::new();
        digest.update(item.id.as_bytes());
        digest.update([0]);
        digest.update(item.content_version.as_bytes());
        self.storage_root
            .join(&self.domain)
            .join("cache")
            .join(format!("{:x}.data", digest.finalize()))
    }

    pub fn partial_content_path(&self, item: &Item) -> PathBuf {
        self.cached_content_path(item).with_extension("data.part")
    }

    pub fn content_is_cached(&self, item: &Item) -> bool {
        std::fs::metadata(self.cached_content_path(item))
            .is_ok_and(|metadata| metadata.is_file() && metadata.len() == item.size.max(0) as u64)
    }

    pub fn evict_content(&self, item: &Item) -> Result<()> {
        match std::fs::remove_file(self.cached_content_path(item)) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn execute(&self, operation: Operation) -> Result<Value> {
        backend::execute(self.store()?, operation, Arc::<OperationControl>::default()).await
    }

    /// Keep the persistent snapshot current and notify the native adapter after
    /// each committed change. The initial scan runs while the first subscription
    /// is already active, so events racing with it remain queued.
    pub async fn watch<S, F, Fut>(
        &self,
        cancel: CancellationToken,
        initial_scan: S,
        on_change: F,
    ) -> Result<()>
    where
        S: Future<Output = Result<()>> + Send,
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = ()> + Send,
    {
        let mut operation_control = OperationControl::default();
        operation_control.cancel = cancel;
        let control = Arc::new(operation_control);
        let client_id = uuid::Uuid::new_v4().to_string();
        let mut initial_scan = Some(initial_scan);
        let mut delay = Duration::from_secs(1);
        loop {
            let result = tokio::select! {
                biased;
                _ = control.cancel.cancelled() => return Ok(()),
                result = self.watch_connection(&client_id, control.clone(), &mut initial_scan, &on_change) => result,
            };
            match result {
                Ok(()) => delay = Duration::from_secs(1),
                Err(error) => {
                    tracing::warn!(drive = %self.domain, %error, "Linux file event subscription failed");
                    if initial_scan.is_some() {
                        // A complete local snapshot is sufficient to expose a
                        // degraded mount. Keep retrying SSE in the background.
                        let scan = initial_scan.take().expect("initial scan is present");
                        scan.await?;
                        on_change().await;
                    }
                    if let Ok(store) = self.store_with_control(&control) {
                        let mut state = store.state()?;
                        state.needs_reconcile = true;
                        store.save_state(&state)?;
                    }
                    tokio::select! {
                        _ = control.cancel.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(delay) => {}
                    }
                    delay = (delay * 2).min(Duration::from_secs(60));
                }
            }
        }
    }

    async fn watch_connection<S, F, Fut>(
        &self,
        client_id: &str,
        control: Arc<OperationControl>,
        initial_scan: &mut Option<S>,
        on_change: &F,
    ) -> Result<()>
    where
        S: Future<Output = Result<()>> + Send,
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = ()> + Send,
    {
        let store = self.store_with_control(&control)?;
        let mut state = store.state()?;
        state.needs_reconcile = true;
        store.save_state(&state)?;
        let (mut subscription, subscribed_uri) = tokio::time::timeout(
            Duration::from_secs(30),
            backend::subscribe(&store, client_id),
        )
        .await
        .context("Timed out connecting to file events")??;
        drop(store);
        let subscribed = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                match subscription
                    .next_event()
                    .await?
                    .context("File event stream closed before subscription")?
                {
                    FileEvent::Subscribed | FileEvent::Resumed => {
                        return Ok::<_, anyhow::Error>(true);
                    }
                    FileEvent::ReconnectRequired => return Ok(false),
                    _ => {}
                }
            }
        })
        .await
        .context("Timed out waiting for file event subscription")??;
        if !subscribed {
            return Ok(());
        }

        let initial = initial_scan.is_some();
        if let Some(scan) = initial_scan.take() {
            scan.await?;
        } else {
            backend::reconcile(self.store_with_control(&control)?, control.clone()).await?;
        }
        let store = self.store_with_control(&control)?;
        let scope_changed = store
            .state()?
            .items
            .get(crate::model::ROOT)
            .is_some_and(|item| item.uri != subscribed_uri);
        drop(store);
        if !initial {
            on_change().await;
        }
        if scope_changed {
            return Ok(());
        }

        loop {
            let event = tokio::select! {
                _ = control.cancel.cancelled() => return Ok(()),
                event = tokio::time::timeout(Duration::from_secs(90), subscription.next_event()) => {
                    event.context("File event stream stopped sending heartbeats")??
                        .context("File event stream closed")?
                }
            };
            match event {
                FileEvent::Subscribed | FileEvent::Resumed => {
                    backend::reconcile(self.store_with_control(&control)?, control.clone()).await?;
                    on_change().await;
                }
                FileEvent::Event(events) => {
                    let store = self.store_with_control(&control)?;
                    let previous = store.state()?.anchor();
                    let scope_changed =
                        backend::apply_events(store, events, control.clone()).await?;
                    let store = self.store_with_control(&control)?;
                    let state = store.state()?;
                    let changed = state.anchor() != previous;
                    let scope_changed = scope_changed
                        || state
                            .items
                            .get(crate::model::ROOT)
                            .is_some_and(|item| item.uri != subscribed_uri);
                    drop(store);
                    if changed {
                        on_change().await;
                    }
                    if scope_changed {
                        return Ok(());
                    }
                }
                FileEvent::ReconnectRequired => return Ok(()),
                FileEvent::KeepAlive => {
                    let store = self.store_with_control(&control)?;
                    if store
                        .state()?
                        .items
                        .get(crate::model::ROOT)
                        .is_some_and(|item| item.uri != subscribed_uri)
                    {
                        return Ok(());
                    }
                }
            }
        }
    }
}
