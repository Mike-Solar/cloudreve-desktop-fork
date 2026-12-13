use crate::DriveManager;
use anyhow::{Result, bail};
use cloudreve_api::models::uri::CrUri;
use cloudreve_file_provider::{Item, Operation, ProviderEngine};
use cloudreve_sync::{DriveConfig, drive::web::view_online_url};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter},
    net::{UnixListener, UnixStream},
    sync::broadcast,
};
use tokio_util::sync::CancellationToken;

static EVENTS: OnceLock<broadcast::Sender<()>> = OnceLock::new();

fn events() -> &'static broadcast::Sender<()> {
    EVENTS.get_or_init(|| broadcast::channel(256).0)
}

pub fn notify_refresh() {
    let _ = events().send(());
}

#[derive(Debug, Deserialize)]
struct ShellRequest {
    command: String,
    #[serde(default)]
    path: String,
    #[serde(default)]
    action: String,
}

pub fn socket_path() -> Result<PathBuf> {
    let directory = dirs::runtime_dir()
        .map(|path| path.join("cloudreve-desktop"))
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("cloudreve-desktop-{}", unsafe { libc::geteuid() }))
        });
    std::fs::create_dir_all(&directory)?;
    let mut permissions = std::fs::metadata(&directory)?.permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o700);
    std::fs::set_permissions(&directory, permissions)?;
    Ok(directory.join("shell.sock"))
}

pub async fn serve(manager: Arc<DriveManager>, cancel: CancellationToken) -> Result<()> {
    let path = socket_path()?;
    if path.try_exists()? {
        std::fs::remove_file(&path)?;
    }
    let listener = UnixListener::bind(&path)?;
    tracing::info!(socket = %path.display(), "Dolphin shell integration listening");
    loop {
        let (stream, _) = tokio::select! {
            _ = cancel.cancelled() => break,
            result = listener.accept() => result?,
        };
        let manager = manager.clone();
        let cancel = cancel.child_token();
        tokio::spawn(async move {
            if let Err(error) = handle_connection(manager, stream, cancel).await {
                tracing::debug!(%error, "Dolphin shell connection failed");
            }
        });
    }
    if path.try_exists()? {
        std::fs::remove_file(path)?;
    }
    Ok(())
}

async fn handle_connection(
    manager: Arc<DriveManager>,
    stream: UnixStream,
    cancel: CancellationToken,
) -> Result<()> {
    let (reader, writer) = stream.into_split();
    let mut reader = BufReader::new(reader).lines();
    let mut writer = BufWriter::new(writer);
    let mut events = events().subscribe();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            _ = events.recv() => {
                writer.write_all(br#"{"event":"refresh"}"#).await?;
                writer.write_all(b"\n").await?;
                writer.flush().await?;
            }
            line = reader.next_line() => {
                let Some(line) = line? else { return Ok(()); };
                let request: ShellRequest = match serde_json::from_str(&line) {
                    Ok(request) => request,
                    Err(error) => {
                        write_json(&mut writer, &json!({"error": error.to_string()})).await?;
                        continue;
                    }
                };
                let response = match request.command.as_str() {
                    "roots" => roots(&manager).await?,
                    "status" => status(&manager, &request.path).await?,
                    "action" => action(&manager, &request.action, &request.path).await?,
                    _ => json!({"error": "unknown command"}),
                };
                write_json(&mut writer, &response).await?;
            }
        }
    }
}

async fn write_json(
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    value: &Value,
) -> Result<()> {
    writer.write_all(&serde_json::to_vec(value)?).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

async fn roots(manager: &DriveManager) -> Result<Value> {
    let roots = manager
        .list_drives()
        .await?
        .into_iter()
        .map(|drive| drive.sync_path)
        .collect::<Vec<_>>();
    Ok(json!({ "roots": roots }))
}

async fn resolve(manager: &DriveManager, path: &str) -> Result<(DriveConfig, Item)> {
    let path = Path::new(path);
    for config in manager.list_drives().await? {
        let Ok(relative) = path.strip_prefix(&config.sync_path) else {
            continue;
        };
        let components = relative
            .components()
            .filter_map(|component| component.as_os_str().to_str())
            .collect::<Vec<_>>();
        let uri = CrUri::new(&config.remote_path)?
            .join(&components)
            .to_string();
        let engine = ProviderEngine::new(manager.provider_root.clone(), &config.id);
        if let Some(item) = engine.item_by_uri(&uri)? {
            return Ok((config, item));
        }
    }
    bail!("path is outside a Cloudreve mount or missing from the snapshot")
}

async fn status(manager: &DriveManager, path: &str) -> Result<Value> {
    let (config, item) = resolve(manager, path).await?;
    let engine = ProviderEngine::new(manager.provider_root.clone(), &config.id);
    let cached = !item.folder && engine.content_is_cached(&item);
    let syncing = manager
        .mounts
        .lock()
        .await
        .get(&config.id)
        .is_some_and(|mounted| mounted.is_syncing(&item.id));
    let offline = !manager.mounts.lock().await.contains_key(&config.id);
    let state = if item.conflict_id.is_some() {
        "conflict"
    } else if syncing {
        "syncing"
    } else if cached {
        "cached"
    } else {
        "cloud"
    };
    Ok(json!({
        "path": path,
        "state": state,
        "cached": cached,
        "conflict": item.conflict_id.is_some(),
        "syncing": syncing,
        "offline": offline,
        "shared": item.shared,
        "no_access": item.no_access,
    }))
}

async fn action(manager: &DriveManager, action: &str, path: &str) -> Result<Value> {
    let (config, item) = resolve(manager, path).await?;
    let engine = ProviderEngine::new(manager.provider_root.clone(), &config.id);
    let mut response = json!({ "ok": true });
    match action {
        "view_online" => {
            let folder = if item.folder {
                item.uri.clone()
            } else {
                CrUri::new(&item.uri)?.parent()?.to_string()
            };
            let url = view_online_url(
                &folder,
                (!item.folder).then_some(item.uri.as_str()),
                &config,
            )?;
            response["url"] = Value::String(url);
        }
        "hydrate" => {
            if item.folder {
                bail!("download is only available for files")
            }
            let destination = engine.cached_content_path(&item);
            std::fs::create_dir_all(destination.parent().expect("cache path has a parent"))?;
            engine
                .execute(Operation::Fetch {
                    id: item.id.clone(),
                    version: Some(item.content_version.clone()),
                    destination,
                })
                .await?;
        }
        "evict" => {
            if item.folder {
                bail!("remove download is only available for files")
            }
            engine.evict_content(&item)?;
        }
        "sync" => {
            engine
                .execute(Operation::SyncItems {
                    ids: vec![item.id.clone()],
                    parents: false,
                })
                .await?;
        }
        "open_app" => {
            response["url"] = Value::String(config.instance_url.clone());
        }
        _ => bail!("unknown action"),
    }
    notify_refresh();
    Ok(response)
}
