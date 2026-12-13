use anyhow::{Context, Result};
use cloudreve_api::models::uri::CrUri;
use cloudreve_file_provider::{Item, Operation, ProviderEngine, ProviderError, ROOT};
use cloudreve_sync::DriveConfig;
use fuser::{
    FUSE_ROOT_ID, FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate, ReplyData,
    ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyWrite, Request, TimeOrNow,
};
use std::{
    collections::{HashMap, HashSet},
    ffi::OsStr,
    fs::{self, File, OpenOptions},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tempfile::NamedTempFile;
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

const TTL: Duration = Duration::from_secs(1);
const FUSE_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const ITEM_CACHE_TTL: Duration = Duration::from_secs(300);
const DIRECTORY_CACHE_TTL: Duration = Duration::from_secs(300);
const BLOCK_SIZE: u64 = 512;

type FsResult<T> = std::result::Result<T, i32>;

struct OpenFile {
    item: Item,
    file: File,
    staging: Option<NamedTempFile>,
    creation: Option<CreationRequest>,
    dirty: bool,
    revision: u64,
    append: bool,
    partial: bool,
}

#[derive(Clone)]
struct CreationRequest {
    request_id: String,
}

#[derive(Clone)]
struct WritebackContext {
    engine: ProviderEngine,
    state: Arc<Mutex<FsState>>,
    backend_lock: Arc<tokio::sync::Mutex<()>>,
}

enum WritebackOperation {
    Hydrate {
        item: Item,
        destination: PathBuf,
    },
    Upload {
        fh: u64,
        item: Item,
        contents: NamedTempFile,
        creation: Option<CreationRequest>,
        revision: u64,
    },
}

struct WritebackQueue {
    sender: tokio::sync::mpsc::UnboundedSender<WritebackOperation>,
}

impl WritebackQueue {
    fn new(context: WritebackContext, runtime: Arc<Runtime>) -> Self {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        runtime.spawn(async move {
            while let Some(operation) = receiver.recv().await {
                match operation {
                    WritebackOperation::Hydrate { item, destination } => {
                        let result = context
                            .execute(Operation::Fetch {
                                id: item.id.clone(),
                                version: Some(item.content_version.clone()),
                                destination,
                            })
                            .await;
                        if let Ok(mut state) = context.state.lock() {
                            state.active_downloads.remove(&item.id);
                            if let Err(error) = result {
                                state.download_errors.insert(item.id.clone(), error);
                            } else {
                                state.download_errors.remove(&item.id);
                            }
                        }
                        crate::shell::notify_refresh();
                    }
                    WritebackOperation::Upload {
                        fh,
                        item,
                        contents,
                        creation,
                        revision,
                    } => {
                        let result = context
                            .upload_flush(fh, item, contents, creation, revision)
                            .await;
                        if let Ok(mut state) = context.state.lock() {
                            state.flushing.remove(&fh);
                            if let Err(error) = result {
                                state.flush_errors.insert(fh, error);
                            } else {
                                state.flush_errors.remove(&fh);
                            }
                        }
                        crate::shell::notify_refresh();
                    }
                }
            }
        });
        Self { sender }
    }

    fn send(&self, operation: WritebackOperation) -> FsResult<()> {
        self.sender.send(operation).map_err(|_| libc::EIO)
    }
}

impl WritebackContext {
    async fn execute(&self, operation: Operation) -> FsResult<serde_json::Value> {
        let invalidates = matches!(
            &operation,
            Operation::Create { .. }
                | Operation::Modify { .. }
                | Operation::Delete { .. }
                | Operation::Reconcile
                | Operation::ScanTree { .. }
                | Operation::SyncItems { .. }
        );
        let _guard = self.backend_lock.lock().await;
        let result = self.engine.execute(operation).await.map_err(errno);
        if result.is_ok() && invalidates {
            self.state.lock().map_err(|_| libc::EIO)?.invalidate_views();
        }
        result
    }

    async fn upload_flush(
        &self,
        fh: u64,
        item: Item,
        contents: NamedTempFile,
        creation: Option<CreationRequest>,
        revision: u64,
    ) -> FsResult<()> {
        let value = if let Some(creation) = creation {
            self.execute(Operation::Create {
                request_id: creation.request_id,
                parent: item.parent_id.clone(),
                name: item.name.clone(),
                folder: false,
                contents: Some(contents.path().to_path_buf()),
            })
            .await?
        } else {
            self.execute(Operation::Modify {
                id: item.id.clone(),
                content_version: item.content_version.clone(),
                metadata_version: item.metadata_version.clone(),
                name: None,
                parent: None,
                contents: Some(contents.path().to_path_buf()),
            })
            .await?
        };
        let updated = CloudreveFs::decode_item(value)?;
        self.state
            .lock()
            .map_err(|_| libc::EIO)?
            .intern(updated.clone());
        let mut state = self.state.lock().map_err(|_| libc::EIO)?;
        if let Some(handle) = state.handles.get_mut(&fh) {
            handle.item = updated;
            handle.creation = None;
            if handle.revision == revision {
                handle.dirty = false;
            }
        }
        if state.released.remove(&fh) {
            state.handles.remove(&fh);
        }
        crate::shell::notify_refresh();
        Ok(())
    }
}

#[derive(Clone)]
struct DirectoryCache {
    entries: Vec<(u64, Item)>,
    refreshed_at: Instant,
}

#[derive(Default)]
struct FsState {
    ids: HashMap<u64, String>,
    inodes: HashMap<String, u64>,
    items: HashMap<String, Item>,
    item_freshness: HashMap<String, Instant>,
    directories: HashMap<String, DirectoryCache>,
    handles: HashMap<u64, OpenFile>,
    flushing: HashSet<u64>,
    released: HashSet<u64>,
    flush_errors: HashMap<u64, i32>,
    active_downloads: HashMap<String, ()>,
    download_errors: HashMap<String, i32>,
    next_inode: u64,
    next_handle: u64,
}

impl FsState {
    fn new() -> Self {
        Self {
            next_inode: FUSE_ROOT_ID + 1,
            next_handle: 1,
            ..Default::default()
        }
    }

    fn intern(&mut self, item: Item) -> (u64, Item) {
        let ino = if item.id == ROOT {
            FUSE_ROOT_ID
        } else if let Some(ino) = self.inodes.get(&item.id) {
            *ino
        } else {
            let ino = self.next_inode;
            self.next_inode += 1;
            ino
        };
        self.inodes.insert(item.id.clone(), ino);
        self.ids.insert(ino, item.id.clone());
        self.items.insert(item.id.clone(), item.clone());
        self.item_freshness.insert(item.id.clone(), Instant::now());
        (ino, item)
    }

    fn invalidate_views(&mut self) {
        self.item_freshness.clear();
        self.directories.clear();
    }
}

#[derive(Clone)]
struct CloudreveFs {
    engine: ProviderEngine,
    runtime: Arc<Runtime>,
    state: Arc<Mutex<FsState>>,
    backend_lock: Arc<tokio::sync::Mutex<()>>,
    writeback: Arc<WritebackQueue>,
    scratch_dir: PathBuf,
    uid: u32,
    gid: u32,
}

impl CloudreveFs {
    fn new(storage_root: PathBuf, domain: String, runtime: Arc<Runtime>) -> Result<Self> {
        let cache_dir = storage_root.join(&domain).join("cache");
        let scratch_dir = storage_root.join(&domain).join("scratch");
        fs::create_dir_all(&cache_dir).context("Failed to create FUSE cache directory")?;
        fs::create_dir_all(&scratch_dir).context("Failed to create FUSE scratch directory")?;
        let state = Arc::new(Mutex::new(FsState::new()));
        let backend_lock = Arc::new(tokio::sync::Mutex::new(()));
        Ok(Self {
            engine: ProviderEngine::new(storage_root.clone(), domain.clone()),
            runtime: runtime.clone(),
            state: state.clone(),
            backend_lock: backend_lock.clone(),
            writeback: Arc::new(WritebackQueue::new(
                WritebackContext {
                    engine: ProviderEngine::new(storage_root.clone(), domain),
                    state,
                    backend_lock,
                },
                runtime.clone(),
            )),
            scratch_dir,
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
        })
    }

    fn state(&self) -> FsResult<MutexGuard<'_, FsState>> {
        self.state.lock().map_err(|_| libc::EIO)
    }

    fn item_id(&self, ino: u64) -> FsResult<String> {
        self.state()?.ids.get(&ino).cloned().ok_or(libc::ENOENT)
    }

    fn intern(&self, item: Item) -> FsResult<(u64, Item)> {
        Ok(self.state()?.intern(item))
    }

    fn decode_item(value: serde_json::Value) -> FsResult<Item> {
        serde_json::from_value(value).map_err(|error| {
            tracing::warn!(%error, "Invalid item returned by provider backend");
            libc::EIO
        })
    }

    async fn execute(&self, operation: Operation) -> FsResult<serde_json::Value> {
        let invalidates = matches!(
            &operation,
            Operation::Create { .. }
                | Operation::Modify { .. }
                | Operation::Delete { .. }
                | Operation::Reconcile
                | Operation::ScanTree { .. }
                | Operation::SyncItems { .. }
        );
        let _guard = self.backend_lock.lock().await;
        let result = self.engine.execute(operation).await.map_err(errno);
        if result.is_ok() && invalidates {
            self.state()?.invalidate_views();
        }
        result
    }

    async fn fetch_item(&self, id: &str) -> FsResult<(u64, Item)> {
        let value = self.execute(Operation::Item { id: id.into() }).await?;
        self.intern(Self::decode_item(value)?)
    }

    async fn item_for_inode(&self, ino: u64) -> FsResult<(u64, Item)> {
        let id = self.item_id(ino)?;
        self.item_for_id(&id).await
    }

    async fn item_for_id(&self, id: &str) -> FsResult<(u64, Item)> {
        let (fresh, cached) = {
            let state = self.state()?;
            let fresh = state
                .item_freshness
                .get(id)
                .is_some_and(|fresh| fresh.elapsed() < ITEM_CACHE_TTL);
            let cached = state
                .inodes
                .get(id)
                .and_then(|ino| state.items.get(id).map(|item| (*ino, item.clone())))
                .ok_or(libc::EIO);
            (fresh, cached)
        };
        if fresh {
            return cached;
        }
        match self.fetch_item(id).await {
            Ok(item) => Ok(item),
            Err(error) if cached.is_ok() => {
                tracing::debug!(
                    id,
                    error,
                    "Using cached metadata while the server is unavailable"
                );
                cached
            }
            Err(error) => Err(error),
        }
    }

    async fn list(&self, id: &str) -> FsResult<Vec<(u64, Item)>> {
        let refresh = {
            let state = self.state()?;
            match state.directories.get(id) {
                Some(cache) if cache.refreshed_at.elapsed() < DIRECTORY_CACHE_TTL => {
                    return Ok(cache.entries.clone());
                }
                Some(_) => true,
                // The provider has a persistent snapshot. Use it immediately on
                // a cold start; only TTL expiry forces a network refresh.
                None => false,
            }
        };
        let cached = self.state()?.directories.get(id).cloned();
        match self.enumerate(id, refresh).await {
            Ok(entries) => Ok(entries),
            Err(error) if refresh => {
                if let Some(cache) = cached {
                    tracing::debug!(
                        directory = id,
                        error,
                        "Using cached directory while the server is unavailable"
                    );
                    Ok(cache.entries)
                } else {
                    self.enumerate(id, false).await
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn enumerate(&self, id: &str, refresh: bool) -> FsResult<Vec<(u64, Item)>> {
        let value = self
            .execute(Operation::Enumerate {
                container: id.into(),
                refresh,
                offline: !refresh,
            })
            .await?;
        let items: Vec<Item> =
            serde_json::from_value(value.get("items").cloned().ok_or(libc::EIO)?)
                .map_err(|_| libc::EIO)?;
        let entries = items
            .into_iter()
            .map(|item| self.intern(item))
            .collect::<FsResult<Vec<_>>>()?;
        self.state()?.directories.insert(
            id.into(),
            DirectoryCache {
                entries: entries.clone(),
                refreshed_at: Instant::now(),
            },
        );
        Ok(entries)
    }

    async fn prefetch_all(&self, refresh: bool) -> FsResult<()> {
        let value = self.execute(Operation::ScanTree { refresh }).await?;
        let items: Vec<Item> =
            serde_json::from_value(value.get("items").cloned().ok_or(libc::EIO)?)
                .map_err(|_| libc::EIO)?;
        let directories: Vec<String> =
            serde_json::from_value(value.get("directories").cloned().ok_or(libc::EIO)?)
                .map_err(|_| libc::EIO)?;
        let mut entries = HashMap::<String, Vec<(u64, Item)>>::new();
        for item in items {
            let (ino, item) = self.intern(item)?;
            if item.id != ROOT {
                entries
                    .entry(item.parent_id.clone())
                    .or_default()
                    .push((ino, item));
            }
        }
        let mut state = self.state()?;
        for id in directories {
            state.directories.insert(
                id.clone(),
                DirectoryCache {
                    entries: entries.remove(&id).unwrap_or_default(),
                    refreshed_at: Instant::now(),
                },
            );
        }
        tracing::info!(
            directories = state.directories.len(),
            refresh,
            "Directory tree ready"
        );
        Ok(())
    }

    fn allocate_handle(&self, file: OpenFile) -> FsResult<u64> {
        let mut state = self.state()?;
        let fh = state.next_handle;
        state.next_handle += 1;
        state.handles.insert(fh, file);
        crate::shell::notify_refresh();
        Ok(fh)
    }

    fn flush_in_background(&self, fh: u64) -> FsResult<()> {
        let dirty = {
            let mut state = self.state()?;
            let dirty = state.handles.get(&fh).ok_or(libc::EBADF)?.dirty;
            if !dirty {
                return Ok(());
            }
            if !state.flushing.insert(fh) {
                return Ok(());
            }
            dirty
        };
        if !dirty {
            return Ok(());
        }
        let Some(operation) = self.prepare_flush(fh)? else {
            return Ok(());
        };
        self.writeback.send(operation)
    }

    fn release_handle(&self, fh: u64) -> FsResult<()> {
        let result = (|| {
            let dirty = {
                let mut state = self.state()?;
                let dirty = state.handles.get(&fh).ok_or(libc::EBADF)?.dirty;
                if dirty {
                    state.released.insert(fh);
                }
                dirty
            };
            if !dirty {
                let mut state = self.state()?;
                state.handles.remove(&fh);
                return Ok(());
            }
            self.flush_in_background(fh)
        })();
        if let Ok(mut state) = self.state()
            && !state.flushing.contains(&fh)
        {
            state.released.remove(&fh);
            state.handles.remove(&fh);
        }
        crate::shell::notify_refresh();
        result
    }

    async fn open_file(&self, ino: u64, flags: i32) -> FsResult<(u64, u64, Item)> {
        let id = self.item_id(ino)?;
        let cached_item = self
            .state()?
            .items
            .get(&id)
            .cloned()
            .filter(|item| self.engine.content_is_cached(item));
        if let Some(item) = cached_item {
            let path = self.engine.cached_content_path(&item);
            return self.open_local_item(item, path, flags, false);
        }

        let (_, item) = self.item_for_inode(ino).await?;
        let (cached, partial) = self.start_download(item.clone()).await?;
        self.open_local_item(item, cached, flags, partial)
    }

    async fn start_download(&self, item: Item) -> FsResult<(PathBuf, bool)> {
        if self.engine.content_is_cached(&item) {
            return Ok((self.engine.cached_content_path(&item), false));
        }
        let destination = self.engine.cached_content_path(&item);
        let partial = self.engine.partial_content_path(&item);
        if partial.try_exists().map_err(|_| libc::EIO)?
            && self.state()?.active_downloads.contains_key(&item.id)
        {
            return Ok((partial, true));
        }
        if partial.try_exists().map_err(|_| libc::EIO)? {
            fs::remove_file(&partial).map_err(io_errno)?;
        }
        self.state()?.download_errors.remove(&item.id);
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&partial)
            .map_err(io_errno)?;
        self.state()?.active_downloads.insert(item.id.clone(), ());
        self.writeback
            .send(WritebackOperation::Hydrate { item, destination })?;
        Ok((partial, true))
    }

    fn open_local_item(
        &self,
        item: Item,
        cached: PathBuf,
        flags: i32,
        partial: bool,
    ) -> FsResult<(u64, u64, Item)> {
        if item.folder {
            return Err(libc::EISDIR);
        }
        if !item.readable {
            return Err(libc::EACCES);
        }
        let ino = self.intern(item.clone())?.0;
        let access = flags & libc::O_ACCMODE;
        let writable = access != libc::O_RDONLY;
        if writable && partial {
            return Err(libc::EBUSY);
        }
        if writable && !item.writable {
            return Err(libc::EACCES);
        }
        let (file, staging) = if writable {
            let staging = NamedTempFile::new_in(&self.scratch_dir).map_err(io_errno)?;
            fs::copy(&cached, staging.path()).map_err(io_errno)?;
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(staging.path())
                .map_err(io_errno)?;
            (file, Some(staging))
        } else {
            (File::open(&cached).map_err(io_errno)?, None)
        };
        let mut handle = OpenFile {
            item: item.clone(),
            file,
            staging,
            creation: None,
            dirty: false,
            revision: 0,
            append: flags & libc::O_APPEND != 0,
            partial,
        };
        if writable && flags & libc::O_TRUNC != 0 {
            handle.file.set_len(0).map_err(io_errno)?;
            handle.revision += 1;
            handle.dirty = true;
        }
        let fh = self.allocate_handle(handle)?;
        Ok((fh, ino, item))
    }

    async fn create_file(
        &self,
        parent: u64,
        name: &OsStr,
        flags: i32,
    ) -> FsResult<(u64, u64, Item)> {
        let parent_id = self.item_id(parent)?;
        let name = name.to_str().ok_or(libc::EINVAL)?.to_owned();
        let staging = NamedTempFile::new_in(&self.scratch_dir).map_err(io_errno)?;
        let (_, parent_item) = self.item_for_id(&parent_id).await?;
        let request_id = uuid::Uuid::new_v4().to_string();
        let timestamp = chrono::Utc::now().to_rfc3339();
        let item = Item {
            id: format!("pending:{request_id}"),
            remote_id: String::new(),
            parent_id,
            name: name.clone(),
            uri: CrUri::new(&parent_item.uri)
                .map_err(errno)?
                .join(&[name.as_str()])
                .to_string(),
            folder: false,
            size: 0,
            created: timestamp.clone(),
            modified: timestamp,
            content_version: String::new(),
            metadata_version: String::new(),
            readable: true,
            writable: true,
            renameable: true,
            reparentable: true,
            deletable: true,
            creatable: false,
            shared: false,
            no_access: false,
            conflict_id: None,
        };
        let (ino, item) = self.intern(item)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(staging.path())
            .map_err(io_errno)?;
        let fh = self.allocate_handle(OpenFile {
            item: item.clone(),
            file,
            staging: Some(staging),
            creation: Some(CreationRequest { request_id }),
            dirty: true,
            revision: 0,
            append: flags & libc::O_APPEND != 0,
            partial: false,
        })?;
        Ok((fh, ino, item))
    }

    fn prepare_flush(&self, fh: u64) -> FsResult<Option<WritebackOperation>> {
        let (item, contents, creation, revision) = {
            let mut state = self.state()?;
            let handle = state.handles.get_mut(&fh).ok_or(libc::EBADF)?;
            handle.file.sync_all().map_err(io_errno)?;
            if !handle.dirty {
                return Ok(None);
            }
            let contents = NamedTempFile::new_in(&self.scratch_dir).map_err(io_errno)?;
            fs::copy(
                handle.staging.as_ref().ok_or(libc::EIO)?.path(),
                contents.path(),
            )
            .map_err(io_errno)?;
            (
                handle.item.clone(),
                contents,
                handle.creation.clone(),
                handle.revision,
            )
        };
        Ok(Some(WritebackOperation::Upload {
            fh,
            item,
            contents,
            creation,
            revision,
        }))
    }

    async fn flush_handle(&self, fh: u64) -> FsResult<()> {
        let Some(operation) = self.prepare_flush(fh)? else {
            return Ok(());
        };
        let WritebackOperation::Upload {
            fh,
            item,
            contents,
            creation,
            revision,
        } = operation
        else {
            unreachable!()
        };
        self.upload_flush(fh, item, contents, creation, revision)
            .await
    }

    async fn upload_flush(
        &self,
        fh: u64,
        item: Item,
        contents: NamedTempFile,
        creation: Option<CreationRequest>,
        revision: u64,
    ) -> FsResult<()> {
        let value = if let Some(creation) = creation {
            self.execute(Operation::Create {
                request_id: creation.request_id,
                parent: item.parent_id.clone(),
                name: item.name.clone(),
                folder: false,
                contents: Some(contents.path().to_path_buf()),
            })
            .await?
        } else {
            self.execute(Operation::Modify {
                id: item.id.clone(),
                content_version: item.content_version.clone(),
                metadata_version: item.metadata_version.clone(),
                name: None,
                parent: None,
                contents: Some(contents.path().to_path_buf()),
            })
            .await?
        };
        let updated = Self::decode_item(value)?;
        self.intern(updated.clone())?;
        let mut state = self.state()?;
        if let Some(handle) = state.handles.get_mut(&fh) {
            handle.item = updated;
            handle.creation = None;
            if handle.revision == revision {
                handle.dirty = false;
            }
        }
        if state.released.remove(&fh) {
            state.handles.remove(&fh);
        }
        crate::shell::notify_refresh();
        Ok(())
    }

    async fn remove(&self, parent: u64, name: &OsStr, directory: bool) -> FsResult<()> {
        let name = name.to_str().ok_or(libc::EINVAL)?;
        let parent_id = self.item_id(parent)?;
        let (_, item) = self
            .list(&parent_id)
            .await?
            .into_iter()
            .find(|(_, item)| item.name == name)
            .ok_or(libc::ENOENT)?;
        if item.folder != directory {
            return Err(if directory {
                libc::ENOTDIR
            } else {
                libc::EISDIR
            });
        }
        if directory && !self.list(&item.id).await?.is_empty() {
            return Err(libc::ENOTEMPTY);
        }
        self.execute(Operation::Delete {
            id: item.id,
            content_version: item.content_version,
            metadata_version: item.metadata_version,
            recursive: false,
        })
        .await?;
        Ok(())
    }

    fn attr(&self, ino: u64, item: &Item) -> FileAttr {
        let modified = timestamp(&item.modified);
        let created = timestamp(&item.created);
        FileAttr {
            ino,
            size: item.size.max(0) as u64,
            blocks: (item.size.max(0) as u64).div_ceil(BLOCK_SIZE),
            atime: modified,
            mtime: modified,
            ctime: modified,
            crtime: created,
            kind: if item.folder {
                FileType::Directory
            } else {
                FileType::RegularFile
            },
            perm: permissions(item),
            nlink: if item.folder { 2 } else { 1 },
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: BLOCK_SIZE as u32,
            flags: 0,
        }
    }

    fn run<T>(&self, future: impl std::future::Future<Output = FsResult<T>>) -> FsResult<T> {
        self.run_with_timeout(future, FUSE_REQUEST_TIMEOUT)
    }

    fn run_with_timeout<T>(
        &self,
        future: impl std::future::Future<Output = FsResult<T>>,
        timeout: Duration,
    ) -> FsResult<T> {
        self.runtime.block_on(async {
            tokio::time::timeout(timeout, future).await.map_err(|_| {
                tracing::warn!(?timeout, "FUSE request timed out");
                libc::ETIMEDOUT
            })?
        })
    }
}

impl CloudreveFs {
    async fn read_data(&self, fh: u64, offset: i64, size: u32) -> FsResult<Vec<u8>> {
        let offset = u64::try_from(offset).map_err(|_| libc::EINVAL)?;
        if size == 0 {
            return Ok(Vec::new());
        }
        let partial = self.state()?.handles.get(&fh).ok_or(libc::EBADF)?.partial;
        if partial {
            loop {
                let (length, complete, error) = {
                    let state = self.state()?;
                    let handle = state.handles.get(&fh).ok_or(libc::EBADF)?;
                    let length = handle.file.metadata().map_err(io_errno)?.len();
                    let complete = !self
                        .engine
                        .partial_content_path(&handle.item)
                        .try_exists()
                        .map_err(|_| libc::EIO)?;
                    let error = state.download_errors.get(&handle.item.id).copied();
                    (length, complete, error)
                };
                if let Some(error) = error {
                    return Err(error);
                }
                if complete || length >= offset + size as u64 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        let mut state = self.state()?;
        let handle = state.handles.get_mut(&fh).ok_or(libc::EBADF)?;
        let mut buffer = vec![0; size as usize];
        let read = handle.file.read_at(&mut buffer, offset).map_err(io_errno)?;
        buffer.truncate(read);
        Ok(buffer)
    }
}

impl Filesystem for CloudreveFs {
    fn lookup(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let result = self.run(async {
            let name = name.to_str().ok_or(libc::EINVAL)?;
            let parent_id = self.item_id(parent)?;
            if name == "." {
                return self.item_for_inode(parent).await;
            }
            if name == ".." {
                let (_, parent_item) = self.item_for_inode(parent).await?;
                if parent_item.id == ROOT {
                    return Ok((FUSE_ROOT_ID, parent_item));
                }
                return self.item_for_id(&parent_item.parent_id).await;
            }
            self.list(&parent_id)
                .await?
                .into_iter()
                .find(|(_, item)| item.name == name)
                .ok_or(libc::ENOENT)
        });
        match result {
            Ok((ino, item)) => reply.entry(&TTL, &self.attr(ino, &item), 0),
            Err(error) => {
                tracing::debug!(pid = req.pid(), parent, ?name, error, "FUSE lookup failed");
                reply.error(error);
            }
        }
    }

    fn getattr(&mut self, req: &Request<'_>, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
        match self.run(self.item_for_inode(ino)) {
            Ok((ino, item)) => reply.attr(&TTL, &self.attr(ino, &item)),
            Err(error) => {
                let id = self.item_id(ino).unwrap_or_default();
                tracing::debug!(pid = req.pid(), ino, %id, error, "FUSE getattr failed");
                reply.error(error);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn setattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        _mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        if mode.is_some() || uid.is_some() || gid.is_some() || flags.is_some() {
            reply.error(libc::EPERM);
            return;
        }
        let Some(size) = size else {
            reply.error(libc::ENOSYS);
            return;
        };
        let result = self.run(async {
            let (fh, temporary) = if let Some(fh) = fh {
                (fh, false)
            } else {
                (self.open_file(ino, libc::O_RDWR).await?.0, true)
            };
            let operation = async {
                {
                    let mut state = self.state()?;
                    let handle = state.handles.get_mut(&fh).ok_or(libc::EBADF)?;
                    handle.file.set_len(size).map_err(io_errno)?;
                    handle.dirty = true;
                }
                self.flush_handle(fh).await
            }
            .await;
            if temporary {
                self.state()?.handles.remove(&fh);
            }
            operation?;
            self.item_for_inode(ino).await
        });
        match result {
            Ok((ino, item)) => reply.attr(&TTL, &self.attr(ino, &item)),
            Err(error) => reply.error(error),
        }
    }

    fn mkdir(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        reply: ReplyEntry,
    ) {
        let result = self.run(async {
            let parent = self.item_id(parent)?;
            let name = name.to_str().ok_or(libc::EINVAL)?.to_owned();
            let value = self
                .execute(Operation::Create {
                    request_id: uuid::Uuid::new_v4().to_string(),
                    parent,
                    name,
                    folder: true,
                    contents: None,
                })
                .await?;
            self.intern(Self::decode_item(value)?)
        });
        match result {
            Ok((ino, item)) => reply.entry(&TTL, &self.attr(ino, &item), 0),
            Err(error) => reply.error(error),
        }
    }

    fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        match self.run(self.remove(parent, name, false)) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(error),
        }
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        match self.run(self.remove(parent, name, true)) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(error),
        }
    }

    fn rename(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        if flags != 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let result = self.run(async {
            let parent_id = self.item_id(parent)?;
            let newparent_id = self.item_id(newparent)?;
            let name = name.to_str().ok_or(libc::EINVAL)?;
            let newname = newname.to_str().ok_or(libc::EINVAL)?.to_owned();
            let (_, item) = self
                .list(&parent_id)
                .await?
                .into_iter()
                .find(|(_, item)| item.name == name)
                .ok_or(libc::ENOENT)?;
            let renamed = newname != item.name;
            let moved = newparent_id != item.parent_id;
            let value = self
                .execute(Operation::Modify {
                    id: item.id,
                    content_version: item.content_version,
                    metadata_version: item.metadata_version,
                    name: renamed.then_some(newname),
                    parent: moved.then_some(newparent_id),
                    contents: None,
                })
                .await?;
            self.intern(Self::decode_item(value)?)?;
            Ok(())
        });
        match result {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(error),
        }
    }

    fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let result = self.run(self.open_file(ino, flags));
        match result {
            Ok((fh, _, _)) => {
                tracing::debug!(ino, fh, "FUSE open returned");
                reply.opened(fh, 0);
            }
            Err(error) => {
                tracing::debug!(ino, error, "FUSE open returned an error");
                reply.error(error);
            }
        }
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        let result = self.run(self.read_data(fh, offset, size));
        match result {
            Ok(data) => {
                tracing::debug!(fh, offset, size, read = data.len(), "FUSE read returned");
                reply.data(&data);
            }
            Err(error) => {
                tracing::debug!(fh, offset, size, error, "FUSE read returned an error");
                reply.error(error);
            }
        }
    }

    fn write(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        let result = (|| {
            let mut state = self.state()?;
            let handle = state.handles.get_mut(&fh).ok_or(libc::EBADF)?;
            if handle.staging.is_none() {
                return Err(libc::EBADF);
            }
            let offset = if handle.append {
                handle.file.metadata().map_err(io_errno)?.len()
            } else {
                u64::try_from(offset).map_err(|_| libc::EINVAL)?
            };
            let written = handle.file.write_at(data, offset).map_err(io_errno)?;
            handle.item.size = handle.item.size.max((offset + written as u64) as i64);
            handle.revision += 1;
            handle.dirty = true;
            Ok(written)
        })();
        match result {
            Ok(written) => reply.written(written as u32),
            Err(error) => reply.error(error),
        }
    }

    fn flush(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _lock_owner: u64,
        reply: ReplyEmpty,
    ) {
        let result = self.flush_in_background(fh);
        match result {
            Ok(()) => {
                tracing::debug!(fh, "FUSE flush returned");
                reply.ok();
            }
            Err(error) => {
                tracing::debug!(fh, error, "FUSE flush returned an error");
                reply.error(error);
            }
        }
    }

    fn fsync(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        match self.flush_in_background(fh) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(error),
        }
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        tracing::debug!(fh, "FUSE release started");
        match self.release_handle(fh) {
            Ok(()) => {
                tracing::debug!(fh, "FUSE release returned");
                reply.ok();
            }
            Err(error) => {
                tracing::debug!(fh, error, "FUSE release returned an error");
                reply.error(error);
            }
        }
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        let result = self.run(async {
            let id = self.item_id(ino)?;
            let (_, directory) = self.item_for_id(&id).await?;
            if !directory.folder {
                return Err(libc::ENOTDIR);
            }
            let parent = if directory.id == ROOT {
                FUSE_ROOT_ID
            } else {
                self.state()?
                    .inodes
                    .get(&directory.parent_id)
                    .copied()
                    .ok_or(libc::EIO)?
            };
            let mut entries = vec![
                (ino, FileType::Directory, ".".to_owned()),
                (parent, FileType::Directory, "..".to_owned()),
            ];
            entries.extend(self.list(&id).await?.into_iter().map(|(ino, item)| {
                (
                    ino,
                    if item.folder {
                        FileType::Directory
                    } else {
                        FileType::RegularFile
                    },
                    item.name,
                )
            }));
            Ok(entries)
        });
        let item_id = self.item_id(ino).unwrap_or_default();
        match result {
            Ok(entries) => {
                for (index, (entry_ino, kind, name)) in
                    entries.into_iter().enumerate().skip(offset.max(0) as usize)
                {
                    if reply.add(entry_ino, (index + 1) as i64, kind, name) {
                        break;
                    }
                }
                reply.ok();
            }
            Err(error) => {
                tracing::debug!(ino, id = %item_id, error, "FUSE readdir failed");
                reply.error(error);
            }
        }
    }

    fn create(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        match self.run(self.create_file(parent, name, flags)) {
            Ok((fh, ino, item)) => reply.created(&TTL, &self.attr(ino, &item), 0, fh, 0),
            Err(error) => reply.error(error),
        }
    }
}

pub struct MountedProvider {
    session: Option<fuser::BackgroundSession>,
    state: Arc<Mutex<FsState>>,
    runtime: Option<Arc<Runtime>>,
    watch_cancel: CancellationToken,
    watch_task: Option<tokio::task::JoinHandle<()>>,
}

impl MountedProvider {
    pub async fn mount(config: DriveConfig, storage_root: PathBuf) -> Result<Self> {
        tokio::task::spawn_blocking(move || Self::mount_blocking(config, storage_root))
            .await
            .context("FUSE mount worker panicked")?
    }

    fn mount_blocking(config: DriveConfig, storage_root: PathBuf) -> Result<Self> {
        ensure_mountpoint(&config.sync_path)?;
        ProviderEngine::new(storage_root.clone(), &config.id).save_config(&config)?;
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .thread_name(format!("cloudreve-fuse-{}", config.id))
                .build()
                .context("Failed to create FUSE runtime")?,
        );
        let filesystem = CloudreveFs::new(storage_root, config.id.clone(), runtime.clone())?;
        let watch_cancel = CancellationToken::new();
        let refresh = !filesystem.engine.has_full_tree_snapshot()?;
        let scan_filesystem = filesystem.clone();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let initial_scan = async move {
            let result = scan_filesystem
                .prefetch_all(refresh)
                .await
                .map_err(|error| {
                    anyhow::anyhow!("Initial recursive scan failed: OS error {error}")
                });
            let _ = ready_tx.send(
                result
                    .as_ref()
                    .map(|_| ())
                    .map_err(|error| format!("{error:#}")),
            );
            result
        };
        let notifier = Arc::new(Mutex::new(None::<fuser::Notifier>));
        let callback_filesystem = filesystem.clone();
        let callback_notifier = notifier.clone();
        let on_change = move || {
            let filesystem = callback_filesystem.clone();
            let notifier = callback_notifier.clone();
            async move {
                if let Err(error) = filesystem.prefetch_all(false).await {
                    tracing::warn!(
                        error,
                        "Failed to apply the local snapshot after a remote event"
                    );
                }
                crate::shell::notify_refresh();
                let inodes = filesystem
                    .state
                    .lock()
                    .map(|state| state.ids.keys().copied().collect::<Vec<_>>())
                    .unwrap_or_default();
                if let Ok(slot) = notifier.lock()
                    && let Some(notifier) = slot.as_ref()
                {
                    for ino in inodes {
                        let _ = notifier.inval_inode(ino, 0, 0);
                    }
                }
            }
        };
        let watch_task = runtime.spawn({
            let engine = filesystem.engine.clone();
            let cancel = watch_cancel.clone();
            async move {
                if let Err(error) = engine.watch(cancel, initial_scan, on_change).await {
                    tracing::warn!(%error, "FUSE event watcher stopped");
                }
            }
        });
        let ready = runtime.block_on(async {
            match ready_rx.await {
                Ok(result) => result.map_err(|error| anyhow::anyhow!(error)),
                Err(_) => Err(anyhow::anyhow!(
                    "FUSE event watcher stopped during initial scan"
                )),
            }
        });
        if let Err(error) = ready {
            watch_cancel.cancel();
            watch_task.abort();
            return Err(error);
        }
        let mounted_state = filesystem.state.clone();
        let session = match fuser::spawn_mount2(
            filesystem,
            &config.sync_path,
            &[
                MountOption::FSName(format!("cloudreve-{}", config.name)),
                MountOption::Subtype("cloudreve".into()),
                MountOption::DefaultPermissions,
                MountOption::NoDev,
                MountOption::NoSuid,
                MountOption::NoExec,
                MountOption::RW,
            ],
        ) {
            Ok(session) => session,
            Err(error) => {
                watch_cancel.cancel();
                watch_task.abort();
                return Err(error)
                    .with_context(|| format!("Failed to mount {}", config.sync_path.display()));
            }
        };
        if let Ok(mut slot) = notifier.lock() {
            *slot = Some(session.notifier());
        } else {
            watch_cancel.cancel();
            watch_task.abort();
            return Err(anyhow::anyhow!("FUSE notifier lock poisoned"));
        }
        Ok(Self {
            session: Some(session),
            state: mounted_state,
            runtime: Some(runtime),
            watch_cancel,
            watch_task: Some(watch_task),
        })
    }

    pub fn is_syncing(&self, item_id: &str) -> bool {
        self.state.lock().is_ok_and(|state| {
            state
                .handles
                .values()
                .any(|handle| handle.item.id == item_id)
        })
    }

    pub async fn unmount(mut self) -> Result<()> {
        self.watch_cancel.cancel();
        if let Some(task) = self.watch_task.take() {
            task.abort();
            let _ = task.await;
        }
        let Some(session) = self.session.take() else {
            return Ok(());
        };
        tokio::task::spawn_blocking(move || drop(session))
            .await
            .context("FUSE session panicked during unmount")?;
        if let Some(runtime) = self.runtime.take()
            && let Ok(runtime) = Arc::try_unwrap(runtime)
        {
            runtime.shutdown_background();
        }
        Ok(())
    }
}

impl Drop for MountedProvider {
    fn drop(&mut self) {
        self.watch_cancel.cancel();
        if let Some(task) = self.watch_task.take() {
            task.abort();
        }
        if let Some(runtime) = self.runtime.take()
            && let Ok(runtime) = Arc::try_unwrap(runtime)
        {
            runtime.shutdown_background();
        }
    }
}

fn ensure_mountpoint(path: &Path) -> Result<()> {
    let metadata = fs::metadata(path).context("FUSE mountpoint is unavailable")?;
    anyhow::ensure!(metadata.is_dir(), "FUSE mountpoint is not a directory");
    anyhow::ensure!(
        fs::read_dir(path)?.next().is_none(),
        "FUSE mountpoint must be empty"
    );
    Ok(())
}

fn permissions(item: &Item) -> u16 {
    if !item.readable {
        return 0;
    }
    match (
        item.folder,
        item.folder && item.creatable || !item.folder && item.writable,
    ) {
        (true, true) => 0o755,
        (true, false) => 0o555,
        (false, true) => 0o644,
        (false, false) => 0o444,
    }
}

fn timestamp(value: &str) -> SystemTime {
    let Ok(value) = chrono::DateTime::parse_from_rfc3339(value) else {
        return UNIX_EPOCH;
    };
    let seconds = value.timestamp();
    let nanos = value.timestamp_subsec_nanos();
    if seconds >= 0 {
        UNIX_EPOCH + Duration::new(seconds as u64, nanos)
    } else {
        UNIX_EPOCH - Duration::new(seconds.unsigned_abs(), nanos)
    }
}

fn io_errno(error: std::io::Error) -> i32 {
    error.raw_os_error().unwrap_or(libc::EIO)
}

fn errno(error: anyhow::Error) -> i32 {
    let error = ProviderError::from_error(&error);
    tracing::debug!(code = %error.code, message = %error.message, "FUSE provider operation failed");
    match error.code.as_str() {
        "no_such_item" => libc::ENOENT,
        "permission" | "not_authenticated" => libc::EACCES,
        "server_unreachable" => libc::ENETUNREACH,
        "collision" => libc::EEXIST,
        "conflict" | "metadata_changed" | "version_unavailable" | "deletion_rejected" => {
            libc::EBUSY
        }
        "unsupported" => libc::EPERM,
        "cancelled" => libc::ECANCELED,
        _ => libc::EIO,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        body::Body,
        extract::{Request, State},
        response::{IntoResponse, Response},
    };
    use cloudreve_api::{
        boolset::Boolset,
        models::explorer::{
            FileEventData, FileEventType, FileResponse, ListResponse, UploadCredential,
        },
    };
    use cloudreve_sync::Credentials;
    use serde_json::{Value, json};
    use std::{collections::VecDeque, sync::Mutex};

    #[derive(Default)]
    struct Mock {
        replies: Mutex<VecDeque<Reply>>,
        live: bool,
        origin: String,
        streams: Mutex<VecDeque<tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>>>,
        files: Mutex<Vec<FileResponse>>,
    }

    struct Reply {
        path: &'static str,
        body: Value,
        raw: Option<Vec<u8>>,
        chunks: Option<Vec<Vec<u8>>>,
    }

    struct Server {
        origin: String,
        state: Arc<Mock>,
        task: tokio::task::JoinHandle<()>,
        event_sender: Option<tokio::sync::mpsc::UnboundedSender<Vec<u8>>>,
    }

    impl Server {
        async fn new() -> Self {
            Self::with_live(false).await
        }

        async fn with_live(live: bool) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let origin = format!("http://{}", listener.local_addr().unwrap());
            let (event_sender, receiver) = tokio::sync::mpsc::unbounded_channel();
            if live {
                event_sender
                    .send(b"event:subscribed\ndata:{}\n\n".to_vec())
                    .unwrap();
            }
            let state = Arc::new(Mock {
                replies: Mutex::default(),
                live,
                origin: origin.clone(),
                streams: Mutex::new(VecDeque::from([receiver])),
                files: Mutex::new(vec![remote_file("file", "file.txt", false)]),
            });
            let router = Router::new()
                .fallback(mock_handler)
                .with_state(state.clone());
            let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            Self {
                origin,
                state,
                task,
                event_sender: live.then_some(event_sender),
            }
        }

        fn create_remote(&self, file: FileResponse) {
            self.state.files.lock().unwrap().push(file.clone());
            let event = FileEventData {
                event_type: FileEventType::Create,
                file_id: file.id,
                from: format!("/{}", file.name),
                to: String::new(),
            };
            let data = serde_json::to_string(&vec![event]).unwrap();
            self.event_sender
                .as_ref()
                .unwrap()
                .send(format!("event:event\ndata:{data}\n\n").into_bytes())
                .unwrap();
        }

        fn reply(&self, path: &'static str, data: impl serde::Serialize) {
            self.state.replies.lock().unwrap().push_back(Reply {
                path,
                body: json!({"code": 0, "msg": "", "data": data}),
                raw: None,
                chunks: None,
            });
        }

        fn raw_chunks(&self, path: &'static str, chunks: &[&[u8]]) {
            self.state.replies.lock().unwrap().push_back(Reply {
                path,
                body: Value::Null,
                raw: None,
                chunks: Some(chunks.iter().map(|chunk| chunk.to_vec()).collect()),
            });
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn mock_handler(State(state): State<Arc<Mock>>, request: Request) -> Response {
        if request.uri().path() == "/api/v4/file/events" {
            let receiver = state.streams.lock().unwrap().pop_front();
            if let Some(receiver) = receiver {
                let stream = futures::stream::unfold(receiver, |mut receiver| async {
                    receiver
                        .recv()
                        .await
                        .map(|bytes| (Ok::<_, std::convert::Infallible>(bytes), receiver))
                });
                return Response::builder()
                    .header("content-type", "text/event-stream")
                    .body(Body::from_stream(stream))
                    .unwrap();
            }
        }
        let reply = state.replies.lock().unwrap().pop_front();
        if let Some(reply) = reply {
            assert_eq!(reply.path, request.uri().path());
            if let Some(chunks) = reply.chunks {
                let stream = futures::stream::unfold(
                    std::collections::VecDeque::from(chunks),
                    |mut chunks| async {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        chunks
                            .pop_front()
                            .map(|chunk| (Ok::<_, std::convert::Infallible>(chunk), chunks))
                    },
                );
                return Response::new(Body::from_stream(stream));
            }
            return if let Some(raw) = reply.raw {
                Response::new(Body::from(raw))
            } else {
                axum::Json(reply.body).into_response()
            };
        }
        assert!(state.live, "unexpected request");
        let url = reqwest::Url::parse(&format!("http://test{}", request.uri())).unwrap();
        match url.path() {
            "/api/v4/file/info" => {
                let query = url.query_pairs().collect::<HashMap<_, _>>();
                let file = if query
                    .get("uri")
                    .is_some_and(|uri| uri == "cloudreve://my/work")
                {
                    remote_file("root", "work", true)
                } else {
                    state
                        .files
                        .lock()
                        .unwrap()
                        .iter()
                        .find(|file| {
                            query.get("id").is_some_and(|id| *id == file.id)
                                || query.get("uri").is_some_and(|uri| *uri == file.path)
                        })
                        .cloned()
                        .unwrap_or_else(|| remote_file("root", "work", true))
                };
                axum::Json(json!({"code": 0, "msg": "", "data": file})).into_response()
            }
            "/api/v4/file" => {
                let query = url.query_pairs().collect::<HashMap<_, _>>();
                let uri = query
                    .get("uri")
                    .map(|value| value.as_ref())
                    .unwrap_or("cloudreve://my/work");
                let (parent_uri, search_type) = uri
                    .split_once("?type=")
                    .map_or((uri, None), |(parent, kind)| (parent, Some(kind)));
                let files = state.files.lock().unwrap().clone();
                let parent = files
                    .iter()
                    .find(|file| file.path == parent_uri)
                    .cloned()
                    .unwrap_or_else(|| remote_file("root", "work", true));
                let files = files
                    .into_iter()
                    .filter(|file| {
                        search_type.is_some_and(|kind| (kind == "folder") == (file.file_type == 1))
                            || search_type.is_none() && file.path.starts_with(parent_uri)
                    })
                    .collect::<Vec<_>>();
                let empty_files = files.is_empty();
                let mut data = serde_json::to_value(ListResponse {
                    files,
                    parent: Some(parent),
                    ..Default::default()
                })
                .unwrap();
                data["props"]["order_by_options"] = Value::Null;
                data["props"]["order_direction_options"] = Value::Null;
                if empty_files {
                    data["files"] = Value::Null;
                }
                axum::Json(json!({
                    "code": 0, "msg": "", "data": data
                }))
                .into_response()
            }
            "/api/v4/file/url" => axum::Json(json!({
                "code": 0, "msg": "", "data": {
                    "urls": [{"url": format!("{}/content", state.origin)}], "expires": ""
                }
            }))
            .into_response(),
            "/content" => Response::new(Body::from(b"data".to_vec())),
            _ => axum::http::StatusCode::NOT_FOUND.into_response(),
        }
    }

    fn live_config(mountpoint: &Path, origin: &str, domain: &str) -> DriveConfig {
        DriveConfig {
            id: domain.into(),
            name: "FUSE test".into(),
            instance_url: origin.into(),
            remote_path: "cloudreve://my/work".into(),
            credentials: Credentials {
                access_token: Some("e30.eyJzY29wZXMiOlsiZmlsZSJdfQ.c2ln".into()),
                access_expires: Some("2999-01-01T00:00:00Z".into()),
                refresh_token: "refresh".into(),
                refresh_expires: "2999-01-01T00:00:00Z".into(),
            },
            sync_path: mountpoint.into(),
            enabled: true,
            ..Default::default()
        }
    }

    fn remote_file(id: &str, name: &str, folder: bool) -> FileResponse {
        let mut capabilities = Boolset::new();
        for bit in [0, 1, 6, 7, 9, 14, 15, 16, 19] {
            capabilities.set(bit, true);
        }
        FileResponse {
            id: id.into(),
            name: name.into(),
            file_type: i32::from(folder),
            path: if id == "root" {
                "cloudreve://my/work".into()
            } else {
                format!("cloudreve://my/work/{name}")
            },
            size: if folder { 0 } else { 4 },
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            primary_entity: Some("v1".into()),
            capability: Some(capabilities.to_base64()),
            ..Default::default()
        }
    }

    fn nested_file(id: &str, name: &str, parent: &str, folder: bool) -> FileResponse {
        let mut file = remote_file(id, name, folder);
        file.path = format!("{parent}/{name}");
        file
    }

    fn configure_engine(root: &Path, domain: &str, origin: &str) {
        ProviderEngine::new(root.into(), domain)
            .save_config(&DriveConfig {
                id: domain.into(),
                name: "Test".into(),
                instance_url: origin.into(),
                remote_path: "cloudreve://my/work".into(),
                credentials: Credentials {
                    access_token: Some("e30.eyJzY29wZXMiOlsiZmlsZSJdfQ.c2ln".into()),
                    access_expires: Some("2999-01-01T00:00:00Z".into()),
                    refresh_token: "refresh".into(),
                    refresh_expires: "2999-01-01T00:00:00Z".into(),
                },
                enabled: true,
                ..Default::default()
            })
            .unwrap();
    }

    fn item(id: &str, name: &str, folder: bool) -> Item {
        Item {
            id: id.into(),
            remote_id: id.into(),
            parent_id: ROOT.into(),
            name: name.into(),
            uri: format!("cloudreve://my/{name}"),
            folder,
            size: 42,
            created: "2026-01-01T00:00:00Z".into(),
            modified: "2026-01-02T00:00:00Z".into(),
            content_version: "v1".into(),
            metadata_version: "m1".into(),
            readable: true,
            writable: !folder,
            renameable: true,
            reparentable: true,
            deletable: true,
            creatable: folder,
            shared: false,
            no_access: false,
            conflict_id: None,
        }
    }

    #[test]
    fn inode_identity_is_stable_and_item_specific() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Arc::new(Runtime::new().unwrap());
        let fs = CloudreveFs::new(root.path().into(), "drive".into(), runtime).unwrap();
        let file = item("0:file", "file.txt", false);
        let first = fs.intern(file.clone()).unwrap().0;
        let second = fs.intern(file).unwrap().0;
        let directory = fs.intern(item("1:directory", "directory", true)).unwrap().0;
        assert_eq!(first, second);
        assert_ne!(first, directory);
        assert_eq!(fs.item_id(first).unwrap(), "0:file");
    }

    #[test]
    fn cache_identity_changes_with_remote_content_version() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Arc::new(Runtime::new().unwrap());
        let fs = CloudreveFs::new(root.path().into(), "drive".into(), runtime).unwrap();
        let mut file = item("0:file", "file.txt", false);
        let original = fs.engine.cached_content_path(&file);
        file.content_version = "v2".into();
        assert_ne!(original, fs.engine.cached_content_path(&file));
        assert_eq!(fs.attr(2, &file).size, 42);
        assert_eq!(fs.attr(2, &file).perm, 0o644);
    }

    #[test]
    fn fuse_request_timeout_returns_an_errno_instead_of_hanging() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Arc::new(Runtime::new().unwrap());
        let fs = CloudreveFs::new(root.path().into(), "drive".into(), runtime).unwrap();
        let result = fs.run_with_timeout(
            std::future::pending::<FsResult<()>>(),
            Duration::from_millis(1),
        );
        assert_eq!(result, Err(libc::ETIMEDOUT));
    }

    #[test]
    fn provider_errors_map_to_useful_errno_values() {
        assert_eq!(
            errno(ProviderError::new("no_such_item", "missing").into()),
            libc::ENOENT
        );
        assert_eq!(
            errno(ProviderError::new("collision", "exists").into()),
            libc::EEXIST
        );
    }

    #[test]
    fn enumerates_and_downloads_through_the_real_provider_backend() {
        let runtime = Arc::new(Runtime::new().unwrap());
        let root = tempfile::tempdir().unwrap();
        runtime.block_on(async {
            let server = Server::new().await;
            let domain = "00000000-0000-0000-0000-000000000001";
            configure_engine(root.path(), domain, &server.origin);
            let fs = CloudreveFs::new(root.path().into(), domain.into(), runtime.clone()).unwrap();
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            fs.fetch_item(ROOT).await.unwrap();

            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            server.reply(
                "/api/v4/file",
                ListResponse {
                    files: vec![remote_file("file", "file.txt", false)],
                    parent: Some(remote_file("root", "work", true)),
                    ..Default::default()
                },
            );
            let entries = fs.list(ROOT).await.unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].1.name, "file.txt");
            let cached = fs.list(ROOT).await.unwrap();
            assert_eq!(cached[0].1.id, entries[0].1.id);

            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            server.reply("/api/v4/file/info", remote_file("file", "file.txt", false));
            server.reply(
                "/api/v4/file/url",
                json!({"urls": [{"url": format!("{}/content", server.origin)}], "expires": ""}),
            );
            server.raw_chunks("/content", &[b"da", b"ta"]);
            let (fh, _, _) = fs.open_file(entries[0].0, libc::O_RDONLY).await.unwrap();
            let mut contents = [0; 4];
            let first = fs.read_data(fh, 0, 2).await.unwrap();
            let second = fs.read_data(fh, 2, 2).await.unwrap();
            contents[..2].copy_from_slice(&first);
            contents[2..].copy_from_slice(&second);
            assert_eq!(&contents, b"data");
            fs.flush_handle(fh).await.unwrap();

            fs.state().unwrap().item_freshness.clear();
            let (second_fh, _, _) = fs.open_file(entries[0].0, libc::O_RDONLY).await.unwrap();
            {
                let mut state = fs.state().unwrap();
                let handle = state.handles.get_mut(&second_fh).unwrap();
                handle.file.read_at(&mut contents, 0).unwrap();
            }
            assert_eq!(&contents, b"data");
            fs.flush_handle(second_fh).await.unwrap();
            assert!(fs.engine.content_is_cached(&entries[0].1));
            assert!(!fs.engine.partial_content_path(&entries[0].1).exists());
            assert!(server.state.replies.lock().unwrap().is_empty());
        });
    }

    #[test]
    fn directory_cache_expires_and_cold_start_uses_the_persistent_snapshot() {
        let runtime = Arc::new(Runtime::new().unwrap());
        let root = tempfile::tempdir().unwrap();
        runtime.block_on(async {
            let server = Server::new().await;
            let domain = "00000000-0000-0000-0000-000000000004";
            configure_engine(root.path(), domain, &server.origin);
            let fs = CloudreveFs::new(root.path().into(), domain.into(), runtime.clone()).unwrap();
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            fs.fetch_item(ROOT).await.unwrap();
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            server.reply(
                "/api/v4/file",
                ListResponse {
                    files: vec![remote_file("old", "old.txt", false)],
                    parent: Some(remote_file("root", "work", true)),
                    ..Default::default()
                },
            );
            assert_eq!(fs.list(ROOT).await.unwrap()[0].1.id, "0:old");
            assert_eq!(fs.list(ROOT).await.unwrap()[0].1.id, "0:old");

            fs.state()
                .unwrap()
                .directories
                .get_mut(ROOT)
                .unwrap()
                .refreshed_at = Instant::now() - DIRECTORY_CACHE_TTL;
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            server.reply(
                "/api/v4/file",
                ListResponse {
                    files: vec![remote_file("new", "new.txt", false)],
                    parent: Some(remote_file("root", "work", true)),
                    ..Default::default()
                },
            );
            server.state.replies.lock().unwrap().push_back(Reply {
                path: "/api/v4/file/info",
                body: json!({"code": 404, "msg": "missing", "data": null}),
                raw: None,
                chunks: None,
            });
            assert_eq!(fs.list(ROOT).await.unwrap()[0].1.id, "0:new");

            let cold =
                CloudreveFs::new(root.path().into(), domain.into(), runtime.clone()).unwrap();
            assert_eq!(cold.list(ROOT).await.unwrap()[0].1.id, "0:new");
            assert!(server.state.replies.lock().unwrap().is_empty());
        });
    }

    #[test]
    fn initial_scan_recursively_enumerates_the_directory_tree() {
        let runtime = Arc::new(Runtime::new().unwrap());
        let root = tempfile::tempdir().unwrap();
        runtime.block_on(async {
            let server = Server::with_live(true).await;
            let domain = "00000000-0000-0000-0000-000000000005";
            configure_engine(root.path(), domain, &server.origin);
            let fs = CloudreveFs::new(root.path().into(), domain.into(), runtime.clone()).unwrap();
            let folder = nested_file("folder", "folder", "cloudreve://my/work", true);
            let child = nested_file("child", "child.txt", &folder.path, false);
            *server.state.files.lock().unwrap() = vec![folder, child];

            fs.prefetch_all(true).await.unwrap();
            {
                let state = fs.state().unwrap();
                assert!(state.directories.contains_key(ROOT));
                assert!(state.directories.contains_key("1:folder"));
                assert_eq!(state.directories["1:folder"].entries[0].1.id, "0:child");
            }
            assert!(fs.engine.has_full_tree_snapshot().unwrap());

            let cold =
                CloudreveFs::new(root.path().into(), domain.into(), runtime.clone()).unwrap();
            cold.prefetch_all(false).await.unwrap();
            assert!(cold.state().unwrap().directories.contains_key("1:folder"));
        });
    }

    #[test]
    fn create_write_and_flush_upload_through_the_real_provider_backend() {
        let runtime = Arc::new(Runtime::new().unwrap());
        let root = tempfile::tempdir().unwrap();
        runtime.block_on(async {
            let server = Server::new().await;
            let domain = "00000000-0000-0000-0000-000000000002";
            configure_engine(root.path(), domain, &server.origin);
            let fs = CloudreveFs::new(root.path().into(), domain.into(), runtime.clone()).unwrap();
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            fs.fetch_item(ROOT).await.unwrap();

            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            server.reply(
                "/api/v4/file/upload",
                UploadCredential {
                    session_id: "create-session".into(),
                    expires: 9_999_999_999,
                    chunk_size: 4,
                    ..Default::default()
                },
            );
            server.reply("/api/v4/file/upload/create-session/0", Value::Null);
            let created = remote_file("created", "new.txt", false);
            server.reply("/api/v4/file/info", created.clone());
            let (fh, _, _) = fs
                .create_file(FUSE_ROOT_ID, OsStr::new("new.txt"), libc::O_RDWR)
                .await
                .unwrap();
            {
                let mut state = fs.state().unwrap();
                let handle = state.handles.get_mut(&fh).unwrap();
                handle.file.write_at(b"edit", 0).unwrap();
                handle.dirty = true;
            }

            fs.flush_handle(fh).await.unwrap();

            {
                let state = fs.state().unwrap();
                let handle = state.handles.get(&fh).unwrap();
                assert!(!handle.dirty);
                assert_eq!(handle.item.content_version, "v1");
            }
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            server.reply("/api/v4/file/info", created.clone());
            server.reply(
                "/api/v4/file/upload",
                UploadCredential {
                    session_id: "modify-session".into(),
                    expires: 9_999_999_999,
                    chunk_size: 4,
                    ..Default::default()
                },
            );
            server.reply("/api/v4/file/upload/modify-session/0", Value::Null);
            server.reply("/api/v4/file/upload/modify-session/1", Value::Null);
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            let mut updated = created;
            updated.primary_entity = Some("v2".into());
            server.reply("/api/v4/file/info", updated);
            {
                let mut state = fs.state().unwrap();
                let handle = state.handles.get_mut(&fh).unwrap();
                handle.file.write_at(b"2", 4).unwrap();
                handle.revision += 1;
                handle.dirty = true;
            }
            fs.flush_handle(fh).await.unwrap();
            let state = fs.state().unwrap();
            let handle = state.handles.get(&fh).unwrap();
            assert!(!handle.dirty);
            assert_eq!(handle.item.content_version, "v2");
            drop(state);
            assert!(server.state.replies.lock().unwrap().is_empty());
        });
    }

    #[test]
    fn dirty_release_returns_while_upload_finishes_in_the_background() {
        let runtime = Arc::new(Runtime::new().unwrap());
        let root = tempfile::tempdir().unwrap();
        runtime.block_on(async {
            let server = Server::new().await;
            let domain = "00000000-0000-0000-0000-000000000005";
            configure_engine(root.path(), domain, &server.origin);
            let fs = CloudreveFs::new(root.path().into(), domain.into(), runtime.clone()).unwrap();
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            fs.fetch_item(ROOT).await.unwrap();
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            server.reply(
                "/api/v4/file/upload",
                UploadCredential {
                    session_id: "release-session".into(),
                    expires: 9_999_999_999,
                    chunk_size: 4,
                    ..Default::default()
                },
            );
            server.reply("/api/v4/file/upload/release-session/0", Value::Null);
            server.reply(
                "/api/v4/file/info",
                remote_file("created", "lock.docx", false),
            );
            let (fh, _, _) = fs
                .create_file(FUSE_ROOT_ID, OsStr::new("lock.docx"), libc::O_RDWR)
                .await
                .unwrap();
            {
                let mut state = fs.state().unwrap();
                let handle = state.handles.get_mut(&fh).unwrap();
                handle.file.write_at(b"lock", 0).unwrap();
                handle.dirty = true;
            }

            let release_fs = fs.clone();
            let (released, result) = std::sync::mpsc::channel();
            let worker = std::thread::spawn(move || {
                released.send(release_fs.release_handle(fh)).unwrap();
            });
            result
                .recv_timeout(Duration::from_secs(1))
                .expect("dirty release deadlocked instead of returning")
                .unwrap();
            worker.join().unwrap();

            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if !fs.state().unwrap().handles.contains_key(&fh) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("background upload did not release the file handle");
            assert!(server.state.replies.lock().unwrap().is_empty());
        });
    }

    #[test]
    #[ignore = "requires /dev/fuse and permission to mount"]
    fn mounts_and_reads_through_the_linux_kernel() {
        let runtime = Arc::new(Runtime::new().unwrap());
        let root = tempfile::tempdir().unwrap();
        let mountpoint = root.path().join("mount");
        fs::create_dir(&mountpoint).unwrap();
        runtime.block_on(async {
            let server = Server::with_live(true).await;
            let domain = "00000000-0000-0000-0000-000000000003";
            let folder = nested_file("folder", "folder", "cloudreve://my/work", true);
            let child = nested_file("child", "child.txt", &folder.path, false);
            *server.state.files.lock().unwrap() =
                vec![remote_file("file", "file.txt", false), folder, child];
            let mounted = MountedProvider::mount(
                live_config(&mountpoint, &server.origin, domain),
                root.path().join("provider"),
            )
            .await
            .unwrap();

            let entries = fs::read_dir(&mountpoint)
                .unwrap()
                .collect::<std::io::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(entries.len(), 2);
            assert_eq!(fs::read(mountpoint.join("file.txt")).unwrap(), b"data");
            assert_eq!(
                fs::read(mountpoint.join("folder/child.txt")).unwrap(),
                b"data"
            );
            assert_eq!(fs::read_dir(mountpoint.join("folder")).unwrap().count(), 1);

            server.create_remote(remote_file("new", "new.txt", false));
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if mountpoint.join("new.txt").exists() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(fs::read(mountpoint.join("new.txt")).unwrap(), b"data");
            mounted.unmount().await.unwrap();
            assert_eq!(fs::read_dir(&mountpoint).unwrap().count(), 0);
        });
    }

    #[test]
    #[ignore = "requires /dev/fuse and permission to mount"]
    fn offline_mount_uses_cached_tree_and_content() {
        let runtime = Arc::new(Runtime::new().unwrap());
        let root = tempfile::tempdir().unwrap();
        let first_mount = root.path().join("first");
        let offline_mount = root.path().join("offline");
        fs::create_dir(&first_mount).unwrap();
        fs::create_dir(&offline_mount).unwrap();
        runtime.block_on(async {
            let domain = "00000000-0000-0000-0000-000000000006";
            let storage = root.path().join("provider");
            let server = Server::with_live(true).await;
            configure_engine(&storage, domain, &server.origin);
            let fs = CloudreveFs::new(storage.clone(), domain.into(), runtime.clone()).unwrap();
            fs.prefetch_all(true).await.unwrap();
            let entries = fs.list(ROOT).await.unwrap();
            let (fh, _, _) = fs.open_file(entries[0].0, libc::O_RDONLY).await.unwrap();
            assert_eq!(fs.read_data(fh, 0, 4).await.unwrap(), b"data");
            fs.flush_handle(fh).await.unwrap();
            let origin = server.origin.clone();
            drop(server);

            let mut config = live_config(&offline_mount, &origin, domain);
            config.instance_url = "http://127.0.0.1:1".into();
            let mounted = MountedProvider::mount(config, storage).await.unwrap();
            assert!(offline_mount.join("file.txt").exists());
            assert_eq!(fs::read(offline_mount.join("file.txt")).unwrap(), b"data");
            drop(fs);
            mounted.unmount().await.unwrap();
        });
    }
}
