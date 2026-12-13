use crate::MountedProvider;
use anyhow::{Context, Result, ensure};
use cloudreve_file_provider::ProviderEngine;
use cloudreve_sync::{
    Credentials, DriveConfig, DriveInfo, DriveInfoStatus, EventBroadcaster, StatusSummary,
    drive::types::DriveState,
};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};
use tempfile::NamedTempFile;
use tokio::sync::RwLock;

/// Owns Linux drive configuration and mounted filesystem lifetimes.
///
/// Configuration is durable. Drives without a live FUSE session are reported as
/// unavailable rather than presenting an unmounted directory as synchronized.
pub struct DriveManager {
    config_file: PathBuf,
    drives: RwLock<BTreeMap<String, DriveConfig>>,
    events: Arc<EventBroadcaster>,
    pub(crate) mounts: tokio::sync::Mutex<HashMap<String, MountedProvider>>,
    mount_operation_lock: tokio::sync::Mutex<()>,
    shell_cancel: tokio_util::sync::CancellationToken,
    shell_task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    pub(crate) provider_root: PathBuf,
    mount_enabled: bool,
}

impl DriveManager {
    pub fn new(events: Arc<EventBroadcaster>) -> Result<Self> {
        let home = dirs::home_dir().context("Failed to get user home directory")?;
        let directory = home.join(".cloudreve");
        fs::create_dir_all(&directory).context("Failed to create .cloudreve config directory")?;
        Ok(Self {
            config_file: directory.join("drives.json"),
            drives: RwLock::new(BTreeMap::new()),
            events,
            mounts: tokio::sync::Mutex::new(HashMap::new()),
            mount_operation_lock: tokio::sync::Mutex::new(()),
            shell_cancel: tokio_util::sync::CancellationToken::new(),
            shell_task: tokio::sync::Mutex::new(None),
            provider_root: directory.join("linux-provider"),
            mount_enabled: true,
        })
    }

    #[cfg(test)]
    fn with_config_file(config_file: PathBuf, events: Arc<EventBroadcaster>) -> Self {
        Self {
            config_file: config_file.clone(),
            drives: RwLock::new(BTreeMap::new()),
            events,
            mounts: tokio::sync::Mutex::new(HashMap::new()),
            mount_operation_lock: tokio::sync::Mutex::new(()),
            shell_cancel: tokio_util::sync::CancellationToken::new(),
            shell_task: tokio::sync::Mutex::new(None),
            provider_root: config_file
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join("provider"),
            mount_enabled: false,
        }
    }

    pub async fn start_shell_server(self: &Arc<Self>) -> Result<()> {
        let mut task = self.shell_task.lock().await;
        if task.is_some() {
            return Ok(());
        }
        let manager = self.clone();
        let cancel = self.shell_cancel.clone();
        *task = Some(tokio::spawn(async move {
            if let Err(error) = crate::shell::serve(manager, cancel).await {
                tracing::warn!(%error, "Dolphin shell integration stopped");
            }
        }));
        Ok(())
    }

    pub async fn load(&self) -> Result<()> {
        let state = if self
            .config_file
            .try_exists()
            .with_context(|| format!("Failed to access {}", self.config_file.display()))?
        {
            let content = fs::read_to_string(&self.config_file)
                .with_context(|| format!("Failed to read {}", self.config_file.display()))?;
            serde_json::from_str::<DriveState>(&content)
                .with_context(|| format!("Failed to parse {}", self.config_file.display()))?
        } else {
            DriveState::default()
        };

        let loaded = state
            .drives
            .into_iter()
            .map(|mut config| {
                if self.mount_enabled
                    && let Ok(provider) =
                        ProviderEngine::new(self.provider_root.clone(), &config.id).config()
                    && provider.id == config.id
                    && provider.instance_url == config.instance_url
                    && provider.user_id == config.user_id
                {
                    config.credentials = provider.credentials;
                }
                (config.id.clone(), config)
            })
            .collect::<BTreeMap<_, _>>();
        let mut drives = self.drives.write().await;
        *drives = loaded;
        if drives.is_empty() {
            self.events.no_drive();
        }
        tracing::info!(count = drives.len(), "Loaded Linux drive configurations");
        let configurations = drives.values().cloned().collect::<Vec<_>>();
        drop(drives);
        for config in configurations {
            if let Err(error) = self.mount_drive(config.clone()).await {
                tracing::error!(drive = %config.id, %error, "Failed to mount Linux drive");
            }
        }
        Ok(())
    }

    pub async fn persist(&self) -> Result<()> {
        Self::save(&self.config_file, &*self.drives.read().await)
    }

    fn save(config_file: &Path, drives: &BTreeMap<String, DriveConfig>) -> Result<()> {
        let parent = config_file
            .parent()
            .context("Drive configuration path has no parent directory")?;
        fs::create_dir_all(parent).context("Failed to create drive config directory")?;
        let state = DriveState {
            drives: drives.values().cloned().collect(),
        };
        let mut temporary = NamedTempFile::new_in(parent)
            .context("Failed to create temporary drive config file")?;
        serde_json::to_writer_pretty(temporary.as_file_mut(), &state)
            .context("Failed to serialize drive configurations")?;
        temporary
            .as_file_mut()
            .write_all(b"\n")
            .context("Failed to finish drive config file")?;
        temporary
            .persist(config_file)
            .with_context(|| format!("Failed to replace {}", config_file.display()))?;
        Ok(())
    }

    async fn mount_drive(&self, config: DriveConfig) -> Result<()> {
        if !self.mount_enabled {
            return Ok(());
        }
        let _operation = self.mount_operation_lock.lock().await;
        if self.mounts.lock().await.contains_key(&config.id) {
            return Ok(());
        }
        let id = config.id.clone();
        let mounted = MountedProvider::mount(config, self.provider_root.clone()).await?;
        self.mounts.lock().await.insert(id, mounted);
        crate::shell::notify_refresh();
        Ok(())
    }

    async fn unmount_drive(&self, id: &str) -> Result<()> {
        let _operation = self.mount_operation_lock.lock().await;
        let mounted = self.mounts.lock().await.remove(id);
        if let Some(mounted) = mounted {
            mounted.unmount().await?;
        }
        crate::shell::notify_refresh();
        Ok(())
    }

    pub async fn add_drive(&self, config: DriveConfig) -> Result<String> {
        ensure!(!config.id.is_empty(), "Drive ID cannot be empty");
        ensure!(
            config.sync_path.is_absolute(),
            "Linux mount path must be absolute"
        );
        ensure!(
            config.sync_path != Path::new("/"),
            "Linux mount path cannot be the filesystem root"
        );
        ensure!(
            config.sync_path.is_dir(),
            "Linux mount path must be an existing directory"
        );

        let mut drives = self.drives.write().await;
        ensure!(
            !drives.contains_key(&config.id),
            "Drive is already configured"
        );
        let id = config.id.clone();
        let mut updated = drives.clone();
        updated.insert(id.clone(), config.clone());
        Self::save(&self.config_file, &updated)?;
        *drives = updated;
        drop(drives);
        self.mount_drive(config).await.with_context(|| {
            format!("Drive configuration was saved, but FUSE mount failed for {id}")
        })?;
        Ok(id)
    }

    pub async fn remove_drive(&self, id: &str) -> Result<Option<DriveConfig>> {
        if !self.drives.read().await.contains_key(id) {
            return Ok(None);
        }
        self.unmount_drive(id).await?;
        if self.mount_enabled {
            ProviderEngine::new(self.provider_root.clone(), id).delete_config()?;
        }
        let mut drives = self.drives.write().await;
        let mut updated = drives.clone();
        let mut removed = updated.remove(id);
        Self::save(&self.config_file, &updated)?;
        *drives = updated;
        if drives.is_empty() {
            self.events.no_drive();
        }
        if let Some(config) = &mut removed {
            config.credentials = Credentials::default();
        }
        Ok(removed)
    }

    pub async fn update_drive_credentials(
        &self,
        id: &str,
        name: String,
        instance_url: String,
        credentials: Credentials,
        user_id: &str,
    ) -> Result<()> {
        let mut drives = self.drives.write().await;
        let current = drives.get(id).context("Drive not found")?;
        ensure!(
            current.instance_url == instance_url && current.user_id == user_id,
            "Reauthorization must use the same site and account"
        );

        let mut updated = drives.clone();
        let config = updated.get_mut(id).context("Drive not found")?;
        config.name = name;
        config.credentials = credentials;
        Self::save(&self.config_file, &updated)?;
        let remount = updated.get(id).cloned();
        *drives = updated;
        drop(drives);
        if self.mount_enabled {
            self.unmount_drive(id).await?;
            if let Some(config) = remount {
                self.mount_drive(config).await.with_context(|| {
                    format!("Credentials were saved, but FUSE remount failed for {id}")
                })?;
            }
        }
        Ok(())
    }

    pub async fn list_drives(&self) -> Result<Vec<DriveConfig>> {
        Ok(Self::public_configs(&*self.drives.read().await))
    }

    fn public_configs(drives: &BTreeMap<String, DriveConfig>) -> Vec<DriveConfig> {
        drives
            .values()
            .cloned()
            .map(|mut config| {
                config.credentials = Credentials::default();
                config
            })
            .collect()
    }

    pub async fn get_status_summary(&self, drive_id: Option<&str>) -> Result<StatusSummary> {
        let drives = self.drives.read().await;
        if let Some(id) = drive_id {
            ensure!(drives.contains_key(id), "Unknown drive");
        }
        Ok(StatusSummary {
            drives: Self::public_configs(&drives),
            active_tasks: Vec::new(),
            finished_tasks: Vec::new(),
        })
    }

    pub async fn get_drives_info(&self) -> Result<Vec<DriveInfo>> {
        let configs = self
            .drives
            .read()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mounts = self.mounts.lock().await;
        Ok(configs
            .iter()
            .map(|config| DriveInfo {
                id: config.id.clone(),
                name: config.name.clone(),
                instance_url: config.instance_url.clone(),
                remote_path: config.remote_path.clone(),
                sync_path: config.sync_path.to_string_lossy().into_owned(),
                icon_path: config.icon_path.clone(),
                raw_icon_path: config.raw_icon_path.clone(),
                enabled: config.enabled,
                user_id: config.user_id.clone(),
                status: if chrono::DateTime::parse_from_rfc3339(&config.credentials.refresh_expires)
                    .is_ok_and(|expires| expires <= chrono::Utc::now())
                {
                    DriveInfoStatus::CredentialExpired
                } else if mounts.contains_key(&config.id) {
                    DriveInfoStatus::Active
                } else {
                    DriveInfoStatus::Unavailable
                },
                capacity: None,
            })
            .collect())
    }

    pub async fn get_sync_status(&self, id: &str) -> Result<serde_json::Value> {
        ensure!(self.drives.read().await.contains_key(id), "Unknown drive");
        let mounted = self.mounts.lock().await.contains_key(id);
        Ok(serde_json::json!({
            "drive_id": id,
            "managed_by": "linux_provider",
            "status": if mounted { "active" } else { "unavailable" },
            "detail": if mounted { "FUSE mount is active" } else { "FUSE mount is unavailable" },
        }))
    }

    pub async fn get_ignore_patterns(&self, id: &str) -> Result<Vec<String>> {
        Ok(self
            .drives
            .read()
            .await
            .get(id)
            .context("Drive not found")?
            .ignore_patterns
            .clone())
    }

    pub async fn update_ignore_patterns(&self, id: &str, patterns: Vec<String>) -> Result<()> {
        let mut drives = self.drives.write().await;
        ensure!(drives.contains_key(id), "Drive not found");
        let mut updated = drives.clone();
        updated
            .get_mut(id)
            .context("Drive not found")?
            .ignore_patterns = patterns;
        Self::save(&self.config_file, &updated)?;
        *drives = updated;
        Ok(())
    }

    pub async fn shutdown(&self) {
        self.shell_cancel.cancel();
        if let Some(task) = self.shell_task.lock().await.take() {
            task.abort();
        }
        let _operation = self.mount_operation_lock.lock().await;
        let mounts = std::mem::take(&mut *self.mounts.lock().await);
        for (id, mounted) in mounts {
            if let Err(error) = mounted.unmount().await {
                tracing::warn!(drive = %id, %error, "Failed to unmount Linux drive");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cloudreve_sync::events::Event;
    use tempfile::TempDir;

    fn new_manager(root: &Path) -> DriveManager {
        DriveManager::with_config_file(
            root.join("config/drives.json"),
            Arc::new(EventBroadcaster::new(16)),
        )
    }

    fn config(root: &Path) -> DriveConfig {
        let sync_path = root.join("mount");
        fs::create_dir_all(&sync_path).unwrap();
        DriveConfig {
            id: "drive-1".into(),
            name: "Drive".into(),
            instance_url: "https://cloud.example.com".into(),
            remote_path: "cloudreve://my/".into(),
            credentials: Credentials {
                access_token: Some("old-access".into()),
                refresh_token: "old-refresh".into(),
                access_expires: Some("2999-01-01T00:00:00Z".into()),
                refresh_expires: "2999-01-01T00:00:00Z".into(),
            },
            sync_path,
            enabled: true,
            user_id: "user-1".into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn persists_configuration_without_exposing_credentials() {
        let root = TempDir::new().unwrap();
        let manager = new_manager(root.path());
        manager.add_drive(config(root.path())).await.unwrap();
        manager
            .update_ignore_patterns("drive-1", vec!["*.tmp".into()])
            .await
            .unwrap();
        manager
            .update_drive_credentials(
                "drive-1",
                "Renamed".into(),
                "https://cloud.example.com".into(),
                Credentials {
                    access_token: Some("new-access".into()),
                    refresh_token: "new-refresh".into(),
                    ..Default::default()
                },
                "user-1",
            )
            .await
            .unwrap();

        let listed = manager.list_drives().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].name, "Renamed");
        assert!(listed[0].credentials.access_token.is_none());
        assert!(listed[0].credentials.refresh_token.is_empty());

        let reloaded = new_manager(root.path());
        reloaded.load().await.unwrap();
        assert_eq!(
            reloaded.get_ignore_patterns("drive-1").await.unwrap(),
            vec!["*.tmp"]
        );
        assert!(matches!(
            reloaded.get_drives_info().await.unwrap()[0].status,
            DriveInfoStatus::Unavailable
        ));
        assert_eq!(
            reloaded.get_sync_status("drive-1").await.unwrap()["status"],
            "unavailable"
        );

        let content = fs::read_to_string(root.path().join("config/drives.json")).unwrap();
        let state: DriveState = serde_json::from_str(&content).unwrap();
        assert_eq!(
            state.drives[0].credentials.access_token.as_deref(),
            Some("new-access")
        );
    }

    #[tokio::test]
    async fn rejects_cross_account_reauthorization() {
        let root = TempDir::new().unwrap();
        let manager = new_manager(root.path());
        manager.add_drive(config(root.path())).await.unwrap();

        let result = manager
            .update_drive_credentials(
                "drive-1",
                "Drive".into(),
                "https://cloud.example.com".into(),
                Credentials::default(),
                "user-2",
            )
            .await;
        assert!(result.is_err());

        let content = fs::read_to_string(root.path().join("config/drives.json")).unwrap();
        let state: DriveState = serde_json::from_str(&content).unwrap();
        assert_eq!(
            state.drives[0].credentials.access_token.as_deref(),
            Some("old-access")
        );
    }

    #[tokio::test]
    async fn removing_last_drive_persists_empty_state_and_notifies() {
        let root = TempDir::new().unwrap();
        let manager = new_manager(root.path());
        let mut events = manager.events.subscribe();
        manager.add_drive(config(root.path())).await.unwrap();

        let removed = manager.remove_drive("drive-1").await.unwrap().unwrap();
        assert!(removed.credentials.access_token.is_none());
        assert!(removed.credentials.refresh_token.is_empty());
        assert!(matches!(events.try_recv(), Ok(Event::NoDrive {})));
        assert!(manager.list_drives().await.unwrap().is_empty());

        let reloaded = new_manager(root.path());
        reloaded.load().await.unwrap();
        assert!(reloaded.list_drives().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn rejects_invalid_mount_paths() {
        let root = TempDir::new().unwrap();
        let manager = new_manager(root.path());
        let mut drive = config(root.path());
        drive.sync_path = PathBuf::from("/");
        assert!(manager.add_drive(drive).await.is_err());

        let mut drive = config(root.path());
        drive.sync_path = root.path().join("missing");
        assert!(manager.add_drive(drive).await.is_err());
    }
}
