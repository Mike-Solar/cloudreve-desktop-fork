use anyhow::{Context, Result};
use cloudreve_file_provider::{Item, Operation, ProviderEngine, ProviderError, ROOT};
use cloudreve_sync::DriveConfig;
use fuser::{
    FUSE_ROOT_ID, FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate, ReplyData,
    ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyWrite, Request, TimeOrNow,
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    ffi::OsStr,
    fs::{self, File, OpenOptions},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tempfile::NamedTempFile;
use tokio::runtime::Runtime;

const TTL: Duration = Duration::from_secs(1);
const BLOCK_SIZE: u64 = 512;

type FsResult<T> = std::result::Result<T, i32>;

struct OpenFile {
    item: Item,
    file: File,
    staging: Option<NamedTempFile>,
    dirty: bool,
    append: bool,
}

#[derive(Default)]
struct FsState {
    ids: HashMap<u64, String>,
    inodes: HashMap<String, u64>,
    items: HashMap<String, Item>,
    handles: HashMap<u64, OpenFile>,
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
            self.inodes.insert(item.id.clone(), ino);
            ino
        };
        self.ids.insert(ino, item.id.clone());
        self.items.insert(item.id.clone(), item.clone());
        (ino, item)
    }
}

struct CloudreveFs {
    engine: ProviderEngine,
    runtime: Arc<Runtime>,
    state: Mutex<FsState>,
    backend_lock: tokio::sync::Mutex<()>,
    cache_dir: PathBuf,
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
        Ok(Self {
            engine: ProviderEngine::new(storage_root, domain),
            runtime,
            state: Mutex::new(FsState::new()),
            backend_lock: tokio::sync::Mutex::new(()),
            cache_dir,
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
        let _guard = self.backend_lock.lock().await;
        self.engine.execute(operation).await.map_err(errno)
    }

    async fn fetch_item(&self, id: &str) -> FsResult<(u64, Item)> {
        let value = self.execute(Operation::Item { id: id.into() }).await?;
        self.intern(Self::decode_item(value)?)
    }

    async fn item_for_inode(&self, ino: u64) -> FsResult<(u64, Item)> {
        let id = self.item_id(ino)?;
        self.fetch_item(&id).await
    }

    async fn list(&self, id: &str) -> FsResult<Vec<(u64, Item)>> {
        let value = self
            .execute(Operation::Enumerate {
                container: id.into(),
                refresh: true,
            })
            .await?;
        let items: Vec<Item> =
            serde_json::from_value(value.get("items").cloned().ok_or(libc::EIO)?)
                .map_err(|_| libc::EIO)?;
        items.into_iter().map(|item| self.intern(item)).collect()
    }

    fn cache_path(&self, item: &Item) -> PathBuf {
        let mut digest = Sha256::new();
        digest.update(item.id.as_bytes());
        digest.update([0]);
        digest.update(item.content_version.as_bytes());
        self.cache_dir.join(format!("{:x}.data", digest.finalize()))
    }

    async fn download(&self, item: &Item) -> FsResult<PathBuf> {
        let destination = self.cache_path(item);
        if fs::metadata(&destination)
            .is_ok_and(|metadata| metadata.is_file() && metadata.len() == item.size as u64)
        {
            return Ok(destination);
        }
        if destination.try_exists().map_err(|_| libc::EIO)? {
            fs::remove_file(&destination).map_err(io_errno)?;
        }
        let value = self
            .execute(Operation::Fetch {
                id: item.id.clone(),
                version: Some(item.content_version.clone()),
                destination: destination.clone(),
            })
            .await?;
        let updated = Self::decode_item(value)?;
        self.intern(updated)?;
        Ok(destination)
    }

    fn allocate_handle(&self, file: OpenFile) -> FsResult<u64> {
        let mut state = self.state()?;
        let fh = state.next_handle;
        state.next_handle += 1;
        state.handles.insert(fh, file);
        Ok(fh)
    }

    async fn open_file(&self, ino: u64, flags: i32) -> FsResult<(u64, u64, Item)> {
        let (ino, item) = self.item_for_inode(ino).await?;
        if item.folder {
            return Err(libc::EISDIR);
        }
        if !item.readable {
            return Err(libc::EACCES);
        }
        let access = flags & libc::O_ACCMODE;
        let writable = access != libc::O_RDONLY;
        if writable && !item.writable {
            return Err(libc::EACCES);
        }
        let cached = self.download(&item).await?;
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
            dirty: false,
            append: flags & libc::O_APPEND != 0,
        };
        if writable && flags & libc::O_TRUNC != 0 {
            handle.file.set_len(0).map_err(io_errno)?;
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
        let parent = self.item_id(parent)?;
        let name = name.to_str().ok_or(libc::EINVAL)?.to_owned();
        let staging = NamedTempFile::new_in(&self.scratch_dir).map_err(io_errno)?;
        let value = self
            .execute(Operation::Create {
                request_id: uuid::Uuid::new_v4().to_string(),
                parent,
                name,
                folder: false,
                contents: Some(staging.path().to_path_buf()),
            })
            .await?;
        let (ino, item) = self.intern(Self::decode_item(value)?)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(staging.path())
            .map_err(io_errno)?;
        let fh = self.allocate_handle(OpenFile {
            item: item.clone(),
            file,
            staging: Some(staging),
            dirty: false,
            append: flags & libc::O_APPEND != 0,
        })?;
        Ok((fh, ino, item))
    }

    async fn flush_handle(&self, fh: u64) -> FsResult<()> {
        let (item, contents) = {
            let mut state = self.state()?;
            let handle = state.handles.get_mut(&fh).ok_or(libc::EBADF)?;
            handle.file.sync_all().map_err(io_errno)?;
            if !handle.dirty {
                return Ok(());
            }
            (
                handle.item.clone(),
                handle
                    .staging
                    .as_ref()
                    .ok_or(libc::EIO)?
                    .path()
                    .to_path_buf(),
            )
        };
        let value = self
            .execute(Operation::Modify {
                id: item.id.clone(),
                content_version: item.content_version.clone(),
                metadata_version: item.metadata_version.clone(),
                name: None,
                parent: None,
                contents: Some(contents),
            })
            .await?;
        let updated = Self::decode_item(value)?;
        self.intern(updated.clone())?;
        let mut state = self.state()?;
        let handle = state.handles.get_mut(&fh).ok_or(libc::EBADF)?;
        handle.item = updated;
        handle.dirty = false;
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
        self.runtime.block_on(future)
    }
}

impl Filesystem for CloudreveFs {
    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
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
                return self.fetch_item(&parent_item.parent_id).await;
            }
            self.list(&parent_id)
                .await?
                .into_iter()
                .find(|(_, item)| item.name == name)
                .ok_or(libc::ENOENT)
        });
        match result {
            Ok((ino, item)) => reply.entry(&TTL, &self.attr(ino, &item), 0),
            Err(error) => reply.error(error),
        }
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
        match self.run(self.item_for_inode(ino)) {
            Ok((ino, item)) => reply.attr(&TTL, &self.attr(ino, &item)),
            Err(error) => reply.error(error),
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
        match self.run(self.open_file(ino, flags)) {
            Ok((fh, _, _)) => reply.opened(fh, 0),
            Err(error) => reply.error(error),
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
        let result = (|| {
            let offset = u64::try_from(offset).map_err(|_| libc::EINVAL)?;
            let mut state = self.state()?;
            let handle = state.handles.get_mut(&fh).ok_or(libc::EBADF)?;
            let mut buffer = vec![0; size as usize];
            let read = handle.file.read_at(&mut buffer, offset).map_err(io_errno)?;
            buffer.truncate(read);
            Ok(buffer)
        })();
        match result {
            Ok(data) => reply.data(&data),
            Err(error) => reply.error(error),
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
        match self.run(self.flush_handle(fh)) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(error),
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
        match self.run(self.flush_handle(fh)) {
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
        let result = self.run(self.flush_handle(fh));
        if let Ok(mut state) = self.state() {
            state.handles.remove(&fh);
        }
        match result {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(error),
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
            let (_, directory) = self.fetch_item(&id).await?;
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
            Err(error) => reply.error(error),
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
        runtime
            .block_on(filesystem.fetch_item(ROOT))
            .map_err(|error| anyhow::anyhow!("Failed to initialize FUSE root: OS error {error}"))?;
        let session = fuser::spawn_mount2(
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
        )
        .with_context(|| format!("Failed to mount {}", config.sync_path.display()))?;
        Ok(Self {
            session: Some(session),
        })
    }

    pub async fn unmount(mut self) -> Result<()> {
        let Some(session) = self.session.take() else {
            return Ok(());
        };
        tokio::task::spawn_blocking(move || drop(session))
            .await
            .context("FUSE session panicked during unmount")?;
        Ok(())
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
        models::explorer::{FileResponse, ListResponse, UploadCredential},
    };
    use cloudreve_sync::Credentials;
    use serde_json::{Value, json};
    use std::{collections::VecDeque, sync::Mutex};

    #[derive(Default)]
    struct Mock {
        replies: Mutex<VecDeque<Reply>>,
        live: bool,
        origin: String,
    }

    struct Reply {
        path: &'static str,
        body: Value,
        raw: Option<Vec<u8>>,
    }

    struct Server {
        origin: String,
        state: Arc<Mock>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Server {
        async fn new() -> Self {
            Self::with_live(false).await
        }

        async fn with_live(live: bool) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let origin = format!("http://{}", listener.local_addr().unwrap());
            let state = Arc::new(Mock {
                replies: Mutex::default(),
                live,
                origin: origin.clone(),
            });
            let router = Router::new()
                .fallback(mock_handler)
                .with_state(state.clone());
            let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            Self {
                origin,
                state,
                task,
            }
        }

        fn reply(&self, path: &'static str, data: impl serde::Serialize) {
            self.state.replies.lock().unwrap().push_back(Reply {
                path,
                body: json!({"code": 0, "msg": "", "data": data}),
                raw: None,
            });
        }

        fn raw(&self, path: &'static str, data: &[u8]) {
            self.state.replies.lock().unwrap().push_back(Reply {
                path,
                body: Value::Null,
                raw: Some(data.to_vec()),
            });
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn mock_handler(State(state): State<Arc<Mock>>, request: Request) -> Response {
        let reply = state.replies.lock().unwrap().pop_front();
        if let Some(reply) = reply {
            assert_eq!(reply.path, request.uri().path());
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
                let file = if url.query_pairs().any(|(key, value)| {
                    (key == "id" && value == "file")
                        || (key == "uri" && value.ends_with("/file.txt"))
                }) {
                    remote_file("file", "file.txt", false)
                } else {
                    remote_file("root", "work", true)
                };
                axum::Json(json!({"code": 0, "msg": "", "data": file})).into_response()
            }
            "/api/v4/file" => axum::Json(json!({
                "code": 0, "msg": "", "data": ListResponse {
                    files: vec![remote_file("file", "file.txt", false)],
                    parent: Some(remote_file("root", "work", true)),
                    ..Default::default()
                }
            }))
            .into_response(),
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
        let original = fs.cache_path(&file);
        file.content_version = "v2".into();
        assert_ne!(original, fs.cache_path(&file));
        assert_eq!(fs.attr(2, &file).size, 42);
        assert_eq!(fs.attr(2, &file).perm, 0o644);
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

            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            server.reply("/api/v4/file/info", remote_file("file", "file.txt", false));
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            server.reply("/api/v4/file/info", remote_file("file", "file.txt", false));
            server.reply(
                "/api/v4/file/url",
                json!({"urls": [{"url": format!("{}/content", server.origin)}], "expires": ""}),
            );
            server.raw("/content", b"data");
            let (fh, _, _) = fs.open_file(entries[0].0, libc::O_RDONLY).await.unwrap();
            let mut contents = [0; 4];
            {
                let mut state = fs.state().unwrap();
                let handle = state.handles.get_mut(&fh).unwrap();
                handle.file.read_at(&mut contents, 0).unwrap();
            }
            assert_eq!(&contents, b"data");
            fs.flush_handle(fh).await.unwrap();
            assert!(server.state.replies.lock().unwrap().is_empty());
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
            server.reply("/api/v4/file/info", remote_file("root", "work", true));
            let mut updated = created;
            updated.primary_entity = Some("v2".into());
            server.reply("/api/v4/file/info", updated);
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
    #[ignore = "requires /dev/fuse and permission to mount"]
    fn mounts_and_reads_through_the_linux_kernel() {
        let runtime = Arc::new(Runtime::new().unwrap());
        let root = tempfile::tempdir().unwrap();
        let mountpoint = root.path().join("mount");
        fs::create_dir(&mountpoint).unwrap();
        runtime.block_on(async {
            let server = Server::with_live(true).await;
            let domain = "00000000-0000-0000-0000-000000000003";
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
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].file_name(), "file.txt");
            assert_eq!(fs::read(mountpoint.join("file.txt")).unwrap(), b"data");
            mounted.unmount().await.unwrap();
            assert_eq!(fs::read_dir(&mountpoint).unwrap().count(), 0);
        });
    }
}
