//! Transactional page store: namespaces, quotas, metadata, atomic batches,
//! savepoints/rollback, WAL/checkpoint persistence, and the public `PageStore`
//! / `PageSpace` / `PageLease` data paths.

use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use super::format::{
    Snapshot, SnapshotNamespace, SnapshotSpace, WAL_MAGIC, WalEvent, WalFrame, decode_snapshot,
    encode_frame, encode_snapshot, scan_wal,
};
use super::metrics::Metrics;
use super::space::{EpochGuard, PageLease, SpaceInner};
use super::{
    BatchOp, ClassStats, Durability, PageClass, PageError, PageId, PageLeaseMode, PageSpaceStats,
    PageStoreOptions, PageStoreStats, Quota, SavepointId,
};

// ---------------------------------------------------------------------------
// File lock and WAL runtime
// ---------------------------------------------------------------------------

struct LockFile {
    _file: File,
}

impl LockFile {
    fn acquire(path: &Path) -> Result<Self, PageError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            // Lock file and WAL are opened for append/recovery: never truncate
            // an existing file (the WAL may hold committed frames to replay).
            .truncate(false)
            .open(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: valid fd from an open File.
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc != 0 {
                let err = std::io::Error::last_os_error();
                let would_block = matches!(
                    err.raw_os_error(),
                    Some(code) if code == libc::EWOULDBLOCK || code == libc::EAGAIN
                );
                if would_block {
                    return Err(PageError::Locked(path.display().to_string()));
                }
                return Err(PageError::Io(err));
            }
        }
        Ok(Self { _file: file })
    }
}

struct WalRuntime {
    wal_path: Option<PathBuf>,
    file: Option<File>,
    needs_header: bool,
    buffer: Vec<u8>,
    buffer_frames: u64,
    last_lsn: u64,
}

impl WalRuntime {
    fn ephemeral() -> Self {
        Self {
            wal_path: None,
            file: None,
            needs_header: false,
            buffer: Vec::new(),
            buffer_frames: 0,
            last_lsn: 0,
        }
    }

    fn persistent(wal_path: PathBuf) -> Self {
        Self {
            wal_path: Some(wal_path),
            file: None,
            needs_header: true,
            buffer: Vec::new(),
            buffer_frames: 0,
            last_lsn: 0,
        }
    }
}

fn ensure_wal_file(wal: &mut WalRuntime) -> Result<&mut File, PageError> {
    if wal.file.is_none() {
        let path = wal
            .wal_path
            .as_ref()
            .ok_or_else(|| PageError::Internal("WAL path missing for persistent store".into()))?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            // Lock file and WAL are opened for append/recovery: never truncate
            // an existing file (the WAL may hold committed frames to replay).
            .truncate(false)
            .open(path)?;
        if wal.needs_header {
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&WAL_MAGIC)?;
            file.seek(SeekFrom::End(0))?;
            wal.needs_header = false;
        }
        file.seek(SeekFrom::End(0))?;
        wal.file = Some(file);
    }
    Ok(wal.file.as_mut().expect("WAL file opened"))
}

fn wal_write_frame(
    wal: &mut WalRuntime,
    durability: Durability,
    metrics: &Metrics,
    namespace: &str,
    generation: u64,
    events: Vec<WalEvent>,
) -> Result<(), PageError> {
    if durability == Durability::Ephemeral {
        return Ok(());
    }
    let lsn = wal.last_lsn + 1;
    let frame = encode_frame(&WalFrame {
        lsn,
        namespace: namespace.to_string(),
        generation,
        events,
    });
    let len = frame.len() as u64;
    match durability {
        Durability::Ephemeral => unreachable!(),
        Durability::Relaxed => {
            wal.buffer.extend_from_slice(&frame);
            wal.buffer_frames += 1;
            wal.last_lsn = lsn;
            Metrics::inc(&metrics.wal_bytes_total, len);
            Metrics::inc(&metrics.wal_bytes_buffered, len);
            Ok(())
        }
        Durability::Strict => {
            let file = ensure_wal_file(wal)?;
            let prev_len = file.metadata().map(|m| m.len()).unwrap_or(0);
            let res = (|| -> std::io::Result<()> {
                file.seek(SeekFrom::End(0))?;
                file.write_all(&frame)?;
                file.sync_all()
            })();
            if let Err(err) = res {
                // Best-effort truncate of a partial tail; the WAL scanner would
                // ignore it too, but keeping the file clean is nicer.
                let _ = file.set_len(prev_len);
                return Err(PageError::Io(err));
            }
            wal.last_lsn = lsn;
            Metrics::inc(&metrics.wal_bytes_total, len);
            Metrics::inc(&metrics.wal_bytes_written, len);
            Metrics::inc(&metrics.wal_frames_written, 1);
            Metrics::inc(&metrics.disk_write_calls, 1);
            Metrics::inc(&metrics.fsync_count, 1);
            Ok(())
        }
    }
}

fn flush_wal_locked(wal: &mut WalRuntime, metrics: &Metrics) -> Result<(), PageError> {
    if wal.buffer.is_empty() {
        return Ok(());
    }
    let buffer = std::mem::take(&mut wal.buffer);
    let frames = wal.buffer_frames;
    let len = buffer.len() as u64;
    let file = ensure_wal_file(wal)?;
    let res = (|| -> std::io::Result<()> {
        file.seek(SeekFrom::End(0))?;
        file.write_all(&buffer)?;
        file.sync_all()
    })();
    if let Err(err) = res {
        // Keep the buffer for a later retry; it was never counted as written.
        wal.buffer = buffer;
        return Err(PageError::Io(err));
    }
    wal.buffer_frames = 0;
    wal.needs_header = false;
    Metrics::inc(&metrics.wal_bytes_written, len);
    Metrics::inc(&metrics.wal_frames_written, frames);
    Metrics::inc(&metrics.disk_write_calls, 1);
    Metrics::inc(&metrics.fsync_count, 1);
    Metrics::dec(&metrics.wal_bytes_buffered, len);
    Ok(())
}

fn fsync_dir(dir: &Path) -> Result<(), PageError> {
    let file = File::open(dir)?;
    match file.sync_all() {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::InvalidInput => Ok(()),
        Err(err) => Err(PageError::Io(err)),
    }
}

// ---------------------------------------------------------------------------
// Store state and helpers
// ---------------------------------------------------------------------------

pub(crate) struct StoreShared {
    pub(crate) metrics: Arc<Metrics>,
    durability: Durability,
    global_quota: Quota,
    default_namespace_quota: Quota,
    closed: AtomicBool,
    state: Mutex<StoreState>,
}

impl StoreShared {
    fn lock_state(&self) -> MutexGuard<'_, StoreState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

struct StoreState {
    namespaces: HashMap<String, NamespaceState>,
    savepoints: HashMap<u64, SavepointRef>,
    next_savepoint: u64,
    global_used_pages: u64,
    global_used_bytes: u64,
    wal: WalRuntime,
    lock: Option<LockFile>,
    checkpoint_path: Option<PathBuf>,
    data_dir: Option<PathBuf>,
    closed: bool,
}

#[derive(Clone)]
struct SavepointRef {
    namespace: String,
    undo_len: usize,
}

struct NamespaceState {
    quota: Quota,
    generation: u64,
    used_pages: u64,
    used_bytes: u64,
    meta: BTreeMap<Vec<u8>, Vec<u8>>,
    spaces: HashMap<String, Arc<SpaceInner>>,
    savepoint_order: Vec<u64>,
    undo: Vec<UndoEntry>,
}

impl NamespaceState {
    fn new(quota: Quota) -> Self {
        Self {
            quota,
            generation: 0,
            used_pages: 0,
            used_bytes: 0,
            meta: BTreeMap::new(),
            spaces: HashMap::new(),
            savepoint_order: Vec::new(),
            undo: Vec::new(),
        }
    }
}

#[derive(Clone)]
enum UndoEntry {
    MetaPut {
        key: Vec<u8>,
        old: Option<Vec<u8>>,
    },
    MetaDelete {
        key: Vec<u8>,
        old: Vec<u8>,
    },
    PageAlloc {
        space: String,
        index: u32,
        generation: u64,
    },
    PageFree {
        space: String,
        index: u32,
        generation: u64,
        old_data: Vec<u8>,
    },
    PageWrite {
        space: String,
        index: u32,
        generation: u64,
        old_data: Vec<u8>,
    },
}

fn track<T>(metrics: &Metrics, result: Result<T, PageError>) -> Result<T, PageError> {
    if result.is_err() {
        Metrics::inc(&metrics.errors, 1);
    }
    result
}

fn check_quota(
    scope: &str,
    quota: Quota,
    used_pages: u64,
    used_bytes: u64,
    add_pages: u64,
    add_bytes: u64,
) -> Result<(), PageError> {
    if let Some(max_pages) = quota.max_pages
        && used_pages.saturating_add(add_pages) > max_pages
    {
        return Err(PageError::QuotaExceeded {
            scope: scope.to_string(),
            requested_pages: add_pages,
            requested_bytes: add_bytes,
            used_pages,
            used_bytes,
            limit_pages: quota.max_pages,
            limit_bytes: quota.max_bytes,
        });
    }
    if let Some(max_bytes) = quota.max_bytes
        && used_bytes.saturating_add(add_bytes) > max_bytes
    {
        return Err(PageError::QuotaExceeded {
            scope: scope.to_string(),
            requested_pages: add_pages,
            requested_bytes: add_bytes,
            used_pages,
            used_bytes,
            limit_pages: quota.max_pages,
            limit_bytes: quota.max_bytes,
        });
    }
    Ok(())
}

fn check_alloc_quota(
    shared: &StoreShared,
    state: &StoreState,
    ns_name: &str,
    ns: &NamespaceState,
    page_size: usize,
) -> Result<(), PageError> {
    let bytes = page_size as u64;
    check_quota(
        "global",
        shared.global_quota,
        state.global_used_pages,
        state.global_used_bytes,
        1,
        bytes,
    )?;
    check_quota(
        &format!("namespace:{ns_name}"),
        ns.quota,
        ns.used_pages,
        ns.used_bytes,
        1,
        bytes,
    )
}

// ---------------------------------------------------------------------------
// PageStore
// ---------------------------------------------------------------------------

/// An owned transactional page store with namespaces, page spaces, metadata,
/// quotas, savepoints and optional Relaxed/Strict persistence.
pub struct PageStore {
    shared: Arc<StoreShared>,
    data_dir: Option<PathBuf>,
    durability: Durability,
}

/// Result of an explicit checkpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointInfo {
    pub snapshot_bytes: u64,
    pub wal_bytes_truncated: u64,
    pub buffered_bytes_discarded: u64,
    pub fsync_calls: u64,
    pub last_lsn: u64,
}

/// Token returned by a successful atomic batch commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitToken {
    pub namespace_generation: u64,
    pub allocated: Vec<PageId>,
    pub ops_applied: usize,
}

/// Report returned by dropping a namespace or page space.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DropReport {
    pub namespace: String,
    pub space: Option<String>,
    pub spaces_dropped: u32,
    pub pages_freed: u32,
    pub bytes_freed: u64,
    pub pages_deferred: u32,
    pub meta_entries_removed: u64,
}

/// Current accounting for one namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NamespaceUsage {
    pub spaces: u32,
    pub used_pages: u64,
    pub used_bytes: u64,
    pub meta_entries: u64,
    pub meta_bytes: u64,
    pub generation: u64,
    pub quota: Quota,
}

impl PageStore {
    /// Open a store. `Ephemeral` creates no files and acquires no lock;
    /// `Relaxed`/`Strict` require `data_dir`.
    pub fn open(options: PageStoreOptions) -> Result<Self, PageError> {
        let durability = options.durability;
        let metrics = Arc::new(Metrics::default());
        let (state, data_dir) = match durability {
            Durability::Ephemeral => {
                let state = StoreState {
                    namespaces: HashMap::new(),
                    savepoints: HashMap::new(),
                    next_savepoint: 1,
                    global_used_pages: 0,
                    global_used_bytes: 0,
                    wal: WalRuntime::ephemeral(),
                    lock: None,
                    checkpoint_path: None,
                    data_dir: None,
                    closed: false,
                };
                (state, None)
            }
            Durability::Relaxed | Durability::Strict => {
                let data_dir = options
                    .data_dir
                    .clone()
                    .ok_or(PageError::MissingDataDir(durability))?;
                std::fs::create_dir_all(&data_dir)?;
                let lock = LockFile::acquire(&data_dir.join("nexusdb.lock"))?;
                let wal_path = data_dir.join("wal.log");
                let checkpoint_path = data_dir.join("checkpoint.bin");
                let mut state = StoreState {
                    namespaces: HashMap::new(),
                    savepoints: HashMap::new(),
                    next_savepoint: 1,
                    global_used_pages: 0,
                    global_used_bytes: 0,
                    wal: WalRuntime::persistent(wal_path.clone()),
                    lock: None,
                    checkpoint_path: Some(checkpoint_path.clone()),
                    data_dir: Some(data_dir.clone()),
                    closed: false,
                };
                if checkpoint_path.exists() {
                    let bytes = std::fs::read(&checkpoint_path)?;
                    let snapshot = decode_snapshot(&bytes)?;
                    apply_snapshot(&mut state, &metrics, snapshot)?;
                }
                if wal_path.exists() {
                    let bytes = std::fs::read(&wal_path)?;
                    let (frames, valid_len) = scan_wal(&bytes)?;
                    if valid_len < bytes.len() {
                        let file = OpenOptions::new().write(true).open(&wal_path)?;
                        file.set_len(valid_len as u64)?;
                        file.sync_all()?;
                    }
                    for frame in frames {
                        if frame.lsn <= state.wal.last_lsn {
                            continue;
                        }
                        replay_frame(&mut state, &metrics, &frame)?;
                        state.wal.last_lsn = frame.lsn;
                    }
                    state.wal.needs_header = valid_len == 0;
                } else {
                    state.wal.needs_header = true;
                }
                state.lock = Some(lock);
                (state, Some(data_dir))
            }
        };
        Ok(Self {
            shared: Arc::new(StoreShared {
                metrics,
                durability,
                global_quota: options.global_quota,
                default_namespace_quota: options.default_namespace_quota,
                closed: AtomicBool::new(false),
                state: Mutex::new(state),
            }),
            data_dir,
            durability,
        })
    }

    pub fn durability(&self) -> Durability {
        self.durability
    }

    pub fn data_dir(&self) -> Option<&Path> {
        self.data_dir.as_deref()
    }

    pub fn metrics(&self) -> super::StoreMetrics {
        self.shared.metrics.snapshot()
    }

    pub fn create_namespace(
        &self,
        name: impl Into<String>,
        quota: Option<Quota>,
    ) -> Result<(), PageError> {
        let metrics = self.shared.metrics.clone();
        track(&metrics, self.create_namespace_inner(name.into(), quota))
    }

    fn create_namespace_inner(&self, name: String, quota: Option<Quota>) -> Result<(), PageError> {
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        if state.namespaces.contains_key(&name) {
            return Err(PageError::NamespaceAlreadyExists(name));
        }
        let quota = quota.unwrap_or(self.shared.default_namespace_quota);
        let events = vec![WalEvent::CreateNamespace {
            name: name.clone(),
            max_pages: quota.max_pages,
            max_bytes: quota.max_bytes,
        }];
        let generation = 1u64;
        let durability = self.durability;
        let metrics = self.shared.metrics.clone();
        if durability != Durability::Ephemeral {
            wal_write_frame(
                &mut state.wal,
                durability,
                &metrics,
                &name,
                generation,
                events,
            )?;
        }
        state.namespaces.insert(name.clone(), {
            let mut ns = NamespaceState::new(quota);
            ns.generation = generation;
            ns
        });
        Metrics::inc(&metrics.ops, 1);
        Ok(())
    }

    pub fn ensure_namespace(
        &self,
        name: impl Into<String>,
        quota: Option<Quota>,
    ) -> Result<(), PageError> {
        let name = name.into();
        {
            let state = self.shared.lock_state();
            if state.namespaces.contains_key(&name) {
                return Ok(());
            }
        }
        match self.create_namespace(name.clone(), quota) {
            Ok(()) => Ok(()),
            Err(PageError::NamespaceAlreadyExists(_)) => Ok(()),
            Err(err) => Err(err),
        }
    }

    pub fn list_namespaces(&self) -> Vec<String> {
        let state = self.shared.lock_state();
        let mut names: Vec<String> = state.namespaces.keys().cloned().collect();
        names.sort();
        names
    }

    pub fn namespace_usage(&self, name: &str) -> Result<NamespaceUsage, PageError> {
        let metrics = self.shared.metrics.clone();
        track(
            &metrics,
            (|| {
                let state = self.shared.lock_state();
                let ns = state
                    .namespaces
                    .get(name)
                    .ok_or_else(|| PageError::NamespaceNotFound(name.to_string()))?;
                let meta_bytes = ns
                    .meta
                    .iter()
                    .map(|(k, v)| (k.len() + v.len()) as u64)
                    .sum();
                Ok(NamespaceUsage {
                    spaces: ns.spaces.len() as u32,
                    used_pages: ns.used_pages,
                    used_bytes: ns.used_bytes,
                    meta_entries: ns.meta.len() as u64,
                    meta_bytes,
                    generation: ns.generation,
                    quota: ns.quota,
                })
            })(),
        )
    }

    pub fn set_namespace_quota(&self, name: &str, quota: Quota) -> Result<(), PageError> {
        let metrics = self.shared.metrics.clone();
        track(&metrics, self.set_namespace_quota_inner(name, quota))
    }

    fn set_namespace_quota_inner(&self, name: &str, quota: Quota) -> Result<(), PageError> {
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        let (old_quota, old_gen, new_gen) = {
            let ns = state
                .namespaces
                .get_mut(name)
                .ok_or_else(|| PageError::NamespaceNotFound(name.to_string()))?;
            let old_quota = ns.quota;
            let old_gen = ns.generation;
            let new_gen = old_gen + 1;
            ns.generation = new_gen;
            ns.quota = quota;
            (old_quota, old_gen, new_gen)
        };
        let events = vec![WalEvent::SetNamespaceQuota {
            max_pages: quota.max_pages,
            max_bytes: quota.max_bytes,
        }];
        let durability = self.durability;
        let metrics = self.shared.metrics.clone();
        if let Err(err) = (|| {
            if durability != Durability::Ephemeral {
                wal_write_frame(&mut state.wal, durability, &metrics, name, new_gen, events)?;
            }
            Ok(())
        })() {
            if let Some(ns) = state.namespaces.get_mut(name) {
                ns.quota = old_quota;
                ns.generation = old_gen;
            }
            return Err(err);
        }
        Metrics::inc(&metrics.ops, 1);
        Ok(())
    }

    pub fn create_page_space(
        &self,
        namespace: &str,
        name: &str,
        class: PageClass,
        capacity_pages: u32,
    ) -> Result<PageSpace, PageError> {
        let metrics = self.shared.metrics.clone();
        track(
            &metrics,
            self.create_page_space_inner(namespace, name, class, capacity_pages),
        )
    }

    fn create_page_space_inner(
        &self,
        namespace: &str,
        name: &str,
        class: PageClass,
        capacity_pages: u32,
    ) -> Result<PageSpace, PageError> {
        if capacity_pages == 0 {
            return Err(PageError::InvalidCapacity(
                "capacity_pages must be > 0".into(),
            ));
        }
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        if !state.namespaces.contains_key(namespace) {
            return Err(PageError::NamespaceNotFound(namespace.to_string()));
        }
        if state
            .namespaces
            .get(namespace)
            .is_some_and(|ns| ns.spaces.contains_key(name))
        {
            return Err(PageError::SpaceAlreadyExists {
                namespace: namespace.to_string(),
                space: name.to_string(),
            });
        }
        let metrics = self.shared.metrics.clone();
        let inner = SpaceInner::new(
            Arc::from(namespace),
            Arc::from(name),
            class,
            capacity_pages,
            metrics.clone(),
            None,
            &[],
        )?;
        let (old_gen, new_gen) = {
            let ns = state.namespaces.get_mut(namespace).expect("checked");
            let old = ns.generation;
            let new = old + 1;
            ns.generation = new;
            ns.spaces.insert(name.to_string(), inner.clone());
            (old, new)
        };
        let events = vec![WalEvent::CreateSpace {
            name: name.to_string(),
            class,
            capacity: capacity_pages,
        }];
        let durability = self.durability;
        if let Err(err) = (|| {
            if durability != Durability::Ephemeral {
                wal_write_frame(
                    &mut state.wal,
                    durability,
                    &metrics,
                    namespace,
                    new_gen,
                    events,
                )?;
            }
            Ok(())
        })() {
            if let Some(ns) = state.namespaces.get_mut(namespace) {
                ns.spaces.remove(name);
                ns.generation = old_gen;
            }
            return Err(err);
        }
        Metrics::inc(&metrics.ops, 1);
        Ok(PageSpace {
            shared: self.shared.clone(),
            inner,
        })
    }

    pub fn page_space(&self, namespace: &str, name: &str) -> Result<PageSpace, PageError> {
        let metrics = self.shared.metrics.clone();
        track(
            &metrics,
            (|| {
                let state = self.shared.lock_state();
                if state.closed || self.shared.closed.load(Ordering::Acquire) {
                    return Err(PageError::StoreClosed);
                }
                let ns = state
                    .namespaces
                    .get(namespace)
                    .ok_or_else(|| PageError::NamespaceNotFound(namespace.to_string()))?;
                let inner =
                    ns.spaces
                        .get(name)
                        .cloned()
                        .ok_or_else(|| PageError::SpaceNotFound {
                            namespace: namespace.to_string(),
                            space: name.to_string(),
                        })?;
                if inner.dropped.load(Ordering::Acquire) {
                    return Err(PageError::SpaceDropped {
                        namespace: namespace.to_string(),
                        space: name.to_string(),
                    });
                }
                Ok(PageSpace {
                    shared: self.shared.clone(),
                    inner,
                })
            })(),
        )
    }

    pub fn list_page_spaces(&self, namespace: &str) -> Result<Vec<String>, PageError> {
        let metrics = self.shared.metrics.clone();
        track(
            &metrics,
            (|| {
                let state = self.shared.lock_state();
                let ns = state
                    .namespaces
                    .get(namespace)
                    .ok_or_else(|| PageError::NamespaceNotFound(namespace.to_string()))?;
                let mut names: Vec<String> = ns.spaces.keys().cloned().collect();
                names.sort();
                Ok(names)
            })(),
        )
    }

    pub fn drop_page_space(&self, namespace: &str, name: &str) -> Result<DropReport, PageError> {
        let metrics = self.shared.metrics.clone();
        track(&metrics, self.drop_page_space_inner(namespace, name))
    }

    fn drop_page_space_inner(&self, namespace: &str, name: &str) -> Result<DropReport, PageError> {
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        let (space, old_gen, new_gen) = {
            let ns = state
                .namespaces
                .get(namespace)
                .ok_or_else(|| PageError::NamespaceNotFound(namespace.to_string()))?;
            if !ns.savepoint_order.is_empty() {
                return Err(PageError::SavepointActive);
            }
            let space = ns
                .spaces
                .get(name)
                .cloned()
                .ok_or_else(|| PageError::SpaceNotFound {
                    namespace: namespace.to_string(),
                    space: name.to_string(),
                })?;
            (space, ns.generation, ns.generation + 1)
        };
        let stats = space.stats();
        let durability = self.durability;
        let metrics = self.shared.metrics.clone();
        if durability != Durability::Ephemeral {
            wal_write_frame(
                &mut state.wal,
                durability,
                &metrics,
                namespace,
                new_gen,
                vec![WalEvent::DropSpace {
                    name: name.to_string(),
                }],
            )?;
        }
        let ns = state.namespaces.get_mut(namespace).expect("checked");
        ns.spaces.remove(name);
        ns.generation = new_gen;
        ns.used_pages = ns
            .used_pages
            .saturating_sub(u64::from(stats.allocated_pages));
        ns.used_bytes = ns
            .used_bytes
            .saturating_sub(u64::from(stats.allocated_pages) * stats.page_bytes as u64);
        state.global_used_pages = state
            .global_used_pages
            .saturating_sub(u64::from(stats.allocated_pages));
        state.global_used_bytes = state
            .global_used_bytes
            .saturating_sub(u64::from(stats.allocated_pages) * stats.page_bytes as u64);
        space.dropped.store(true, Ordering::Release);
        let _ = old_gen;
        Metrics::inc(&metrics.ops, 1);
        Ok(DropReport {
            namespace: namespace.to_string(),
            space: Some(name.to_string()),
            spaces_dropped: 1,
            pages_freed: stats.allocated_pages,
            bytes_freed: u64::from(stats.allocated_pages) * stats.page_bytes as u64,
            pages_deferred: stats.leased_pages,
            meta_entries_removed: 0,
        })
    }

    pub fn drop_namespace(&self, name: &str) -> Result<DropReport, PageError> {
        let metrics = self.shared.metrics.clone();
        track(&metrics, self.drop_namespace_inner(name))
    }

    fn drop_namespace_inner(&self, name: &str) -> Result<DropReport, PageError> {
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        let (spaces, meta_entries, old_gen, new_gen, dropped_pages, deferred_pages, spaces_dropped) = {
            let ns = state
                .namespaces
                .get(name)
                .ok_or_else(|| PageError::NamespaceNotFound(name.to_string()))?;
            if !ns.savepoint_order.is_empty() {
                return Err(PageError::SavepointActive);
            }
            let spaces: Vec<Arc<SpaceInner>> = ns.spaces.values().cloned().collect();
            let spaces_dropped = spaces.len() as u32;
            let mut dropped_pages = 0u64;
            let mut deferred_pages = 0u64;
            for sp in &spaces {
                let st = sp.stats();
                dropped_pages += u64::from(st.allocated_pages);
                deferred_pages += u64::from(st.leased_pages);
            }
            (
                spaces,
                ns.meta.len() as u64,
                ns.generation,
                ns.generation + 1,
                dropped_pages,
                deferred_pages,
                spaces_dropped,
            )
        };
        let bytes_freed: u64 = spaces
            .iter()
            .map(|sp| {
                let st = sp.stats();
                u64::from(st.allocated_pages) * st.page_bytes as u64
            })
            .sum();
        let durability = self.durability;
        let metrics = self.shared.metrics.clone();
        if durability != Durability::Ephemeral {
            wal_write_frame(
                &mut state.wal,
                durability,
                &metrics,
                name,
                new_gen,
                vec![WalEvent::DropNamespace],
            )?;
        }
        let ns = state.namespaces.remove(name).expect("checked");
        for sp in &spaces {
            sp.dropped.store(true, Ordering::Release);
        }
        state.global_used_pages = state.global_used_pages.saturating_sub(ns.used_pages);
        state.global_used_bytes = state.global_used_bytes.saturating_sub(ns.used_bytes);
        // remove savepoint bookkeeping for this namespace (should be empty)
        let ids: Vec<u64> = state
            .savepoints
            .iter()
            .filter_map(|(id, sp)| (sp.namespace == name).then_some(*id))
            .collect();
        for id in ids {
            state.savepoints.remove(&id);
        }
        let _ = (old_gen, dropped_pages);
        Metrics::inc(&metrics.ops, 1);
        Ok(DropReport {
            namespace: name.to_string(),
            space: None,
            spaces_dropped,
            pages_freed: dropped_pages as u32,
            bytes_freed,
            pages_deferred: deferred_pages as u32,
            meta_entries_removed: meta_entries,
        })
    }

    // ---------------------------------------------------------------------
    // Metadata
    // ---------------------------------------------------------------------

    pub fn meta_get(&self, namespace: &str, key: &[u8]) -> Result<Option<Vec<u8>>, PageError> {
        let metrics = self.shared.metrics.clone();
        let result = (|| {
            let state = self.shared.lock_state();
            if state.closed || self.shared.closed.load(Ordering::Acquire) {
                return Err(PageError::StoreClosed);
            }
            let ns = state
                .namespaces
                .get(namespace)
                .ok_or_else(|| PageError::NamespaceNotFound(namespace.to_string()))?;
            Ok(ns.meta.get(key).cloned())
        })();
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.read_ops, 1);
            Metrics::inc(&metrics.metadata_ops, 1);
        }
        track(&metrics, result)
    }

    pub fn meta_put(&self, namespace: &str, key: &[u8], value: &[u8]) -> Result<(), PageError> {
        let metrics = self.shared.metrics.clone();
        let result = self.meta_put_inner(namespace, key, value);
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.write_ops, 1);
            Metrics::inc(&metrics.metadata_ops, 1);
        }
        track(&metrics, result)
    }

    fn meta_put_inner(&self, namespace: &str, key: &[u8], value: &[u8]) -> Result<(), PageError> {
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        let (old, old_gen, new_gen, savepoint_active) = {
            let ns = state
                .namespaces
                .get_mut(namespace)
                .ok_or_else(|| PageError::NamespaceNotFound(namespace.to_string()))?;
            let old = ns.meta.insert(key.to_vec(), value.to_vec());
            let old_gen = ns.generation;
            let new_gen = old_gen + 1;
            ns.generation = new_gen;
            (old, old_gen, new_gen, !ns.savepoint_order.is_empty())
        };
        let events = vec![WalEvent::MetaPut {
            key: key.to_vec(),
            value: value.to_vec(),
        }];
        let durability = self.durability;
        let metrics = self.shared.metrics.clone();
        if let Err(err) = (|| {
            if durability != Durability::Ephemeral {
                wal_write_frame(
                    &mut state.wal,
                    durability,
                    &metrics,
                    namespace,
                    new_gen,
                    events,
                )?;
            }
            Ok(())
        })() {
            // Roll back metadata and generation.
            if let Some(ns) = state.namespaces.get_mut(namespace) {
                match old {
                    Some(v) => {
                        ns.meta.insert(key.to_vec(), v);
                    }
                    None => {
                        ns.meta.remove(key);
                    }
                }
                ns.generation = old_gen;
            }
            return Err(err);
        }
        if savepoint_active && let Some(ns) = state.namespaces.get_mut(namespace) {
            ns.undo.push(UndoEntry::MetaPut {
                key: key.to_vec(),
                old,
            });
        }
        Ok(())
    }

    pub fn meta_delete(&self, namespace: &str, key: &[u8]) -> Result<bool, PageError> {
        let metrics = self.shared.metrics.clone();
        let result = self.meta_delete_inner(namespace, key);
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.write_ops, 1);
            Metrics::inc(&metrics.metadata_ops, 1);
        }
        track(&metrics, result)
    }

    fn meta_delete_inner(&self, namespace: &str, key: &[u8]) -> Result<bool, PageError> {
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        let (old, old_gen, new_gen, savepoint_active) = {
            let ns = state
                .namespaces
                .get_mut(namespace)
                .ok_or_else(|| PageError::NamespaceNotFound(namespace.to_string()))?;
            let old = ns.meta.remove(key);
            let had_old = old.is_some();
            let old_gen = ns.generation;
            let new_gen = old_gen + 1;
            if had_old {
                ns.generation = new_gen;
            }
            (
                old,
                old_gen,
                if had_old { new_gen } else { old_gen },
                !ns.savepoint_order.is_empty(),
            )
        };
        let Some(old_value) = old else {
            return Ok(false);
        };
        let events = vec![WalEvent::MetaDelete { key: key.to_vec() }];
        let durability = self.durability;
        let metrics = self.shared.metrics.clone();
        if let Err(err) = (|| {
            if durability != Durability::Ephemeral {
                wal_write_frame(
                    &mut state.wal,
                    durability,
                    &metrics,
                    namespace,
                    new_gen,
                    events,
                )?;
            }
            Ok(())
        })() {
            if let Some(ns) = state.namespaces.get_mut(namespace) {
                ns.meta.insert(key.to_vec(), old_value);
                ns.generation = old_gen;
            }
            return Err(err);
        }
        if savepoint_active && let Some(ns) = state.namespaces.get_mut(namespace) {
            ns.undo.push(UndoEntry::MetaDelete {
                key: key.to_vec(),
                old: old_value,
            });
        }
        Ok(true)
    }

    // ---------------------------------------------------------------------
    // Savepoints
    // ---------------------------------------------------------------------

    pub fn savepoint(&self, namespace: &str) -> Result<SavepointId, PageError> {
        let metrics = self.shared.metrics.clone();
        let result = (|| {
            let mut state = self.shared.lock_state();
            if state.closed || self.shared.closed.load(Ordering::Acquire) {
                return Err(PageError::StoreClosed);
            }
            let id = state.next_savepoint;
            let undo_len = {
                let ns = state
                    .namespaces
                    .get_mut(namespace)
                    .ok_or_else(|| PageError::NamespaceNotFound(namespace.to_string()))?;
                ns.savepoint_order.push(id);
                ns.undo.len()
            };
            state.next_savepoint += 1;
            state.savepoints.insert(
                id,
                SavepointRef {
                    namespace: namespace.to_string(),
                    undo_len,
                },
            );
            Ok(SavepointId::new(id))
        })();
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.savepoints_created, 1);
        }
        track(&metrics, result)
    }

    pub fn release_savepoint(&self, savepoint: SavepointId) -> Result<(), PageError> {
        let metrics = self.shared.metrics.clone();
        let result = (|| {
            let mut state = self.shared.lock_state();
            if state.closed || self.shared.closed.load(Ordering::Acquire) {
                return Err(PageError::StoreClosed);
            }
            let info = state
                .savepoints
                .get(&savepoint.get())
                .cloned()
                .ok_or(PageError::SavepointNotFound(savepoint))?;
            let ns_name = info.namespace.clone();
            let (pos, ids_to_remove) = {
                let ns = state
                    .namespaces
                    .get_mut(&ns_name)
                    .ok_or_else(|| PageError::NamespaceNotFound(ns_name.clone()))?;
                let pos = ns
                    .savepoint_order
                    .iter()
                    .position(|id| *id == savepoint.get())
                    .ok_or(PageError::SavepointNotFound(savepoint))?;
                let removed: Vec<u64> = ns.savepoint_order[pos..].to_vec();
                ns.savepoint_order.truncate(pos);
                if ns.savepoint_order.is_empty() {
                    ns.undo.clear();
                }
                (pos, removed)
            };
            let _ = pos;
            for id in ids_to_remove {
                state.savepoints.remove(&id);
            }
            Ok(())
        })();
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
        }
        track(&metrics, result)
    }

    pub fn release(&self, savepoint: SavepointId) -> Result<(), PageError> {
        self.release_savepoint(savepoint)
    }

    pub fn rollback_to(&self, savepoint: SavepointId) -> Result<(), PageError> {
        let metrics = self.shared.metrics.clone();
        let result = self.rollback_to_inner(savepoint, &metrics);
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.rollbacks, 1);
            Metrics::inc(&metrics.write_ops, 1);
        }
        track(&metrics, result)
    }

    fn rollback_to_inner(
        &self,
        savepoint: SavepointId,
        metrics: &Metrics,
    ) -> Result<(), PageError> {
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        let info = state
            .savepoints
            .get(&savepoint.get())
            .cloned()
            .ok_or(PageError::SavepointNotFound(savepoint))?;
        let ns_name = info.namespace.clone();
        let pos = state
            .namespaces
            .get(&ns_name)
            .and_then(|ns| {
                ns.savepoint_order
                    .iter()
                    .position(|id| *id == savepoint.get())
            })
            .ok_or(PageError::SavepointNotFound(savepoint))?;
        let (old_gen, target_len, mut entries) = {
            let ns = state
                .namespaces
                .get(&ns_name)
                .ok_or_else(|| PageError::NamespaceNotFound(ns_name.clone()))?;
            let entries = ns.undo[info.undo_len..].to_vec();
            (ns.generation, info.undo_len, entries)
        };
        // Pre-check leases/active access so rollback cannot fail halfway.
        for entry in &entries {
            let (space, index, generation_id) = match entry {
                UndoEntry::PageAlloc {
                    space,
                    index,
                    generation,
                } => (space, *index, *generation),
                UndoEntry::PageFree {
                    space,
                    index,
                    generation,
                    ..
                } => (space, *index, *generation),
                UndoEntry::PageWrite {
                    space,
                    index,
                    generation,
                    ..
                } => (space, *index, *generation),
                _ => continue,
            };
            let arc = state
                .namespaces
                .get(&ns_name)
                .and_then(|ns| ns.spaces.get(space))
                .cloned()
                .ok_or_else(|| PageError::SpaceNotFound {
                    namespace: ns_name.clone(),
                    space: space.clone(),
                })?;
            if let Some(leases) = arc.active_lease_count_for_rollback(index) {
                return Err(PageError::PageLeased {
                    page: PageId::new(index, generation_id),
                    leases,
                });
            }
        }
        let new_gen = old_gen + 1;
        // Build compensation WAL events in apply order (reverse undo order).
        let mut events = Vec::new();
        if self.durability != Durability::Ephemeral {
            for entry in entries.iter().rev() {
                match entry {
                    UndoEntry::MetaPut { key, old } => match old {
                        Some(v) => events.push(WalEvent::MetaPut {
                            key: key.clone(),
                            value: v.clone(),
                        }),
                        None => events.push(WalEvent::MetaDelete { key: key.clone() }),
                    },
                    UndoEntry::MetaDelete { key, old } => events.push(WalEvent::MetaPut {
                        key: key.clone(),
                        value: old.clone(),
                    }),
                    UndoEntry::PageAlloc { space, index, .. } => events.push(WalEvent::PageFree {
                        space: space.clone(),
                        index: *index,
                    }),
                    UndoEntry::PageFree {
                        space,
                        index,
                        generation,
                        old_data,
                    } => events.push(WalEvent::PageAlloc {
                        space: space.clone(),
                        index: *index,
                        generation: *generation,
                        init: Some(old_data.clone()),
                    }),
                    UndoEntry::PageWrite {
                        space,
                        index,
                        generation,
                        old_data,
                    } => events.push(WalEvent::PageWrite {
                        space: space.clone(),
                        index: *index,
                        generation: *generation,
                        data: old_data.clone(),
                    }),
                }
            }
        }
        // Persist compensation before mutating memory (Strict failure leaves state unchanged).
        if self.durability != Durability::Ephemeral {
            wal_write_frame(
                &mut state.wal,
                self.durability,
                metrics,
                &ns_name,
                new_gen,
                events,
            )?;
        }
        apply_undo_entries(&mut state, &ns_name, &mut entries)?;
        let remove_ids: Vec<u64> = {
            let ns = state.namespaces.get_mut(&ns_name).expect("exists");
            let removed = ns.savepoint_order[pos + 1..].to_vec();
            ns.savepoint_order.truncate(pos + 1);
            ns.undo.truncate(target_len);
            ns.generation = new_gen;
            removed
        };
        for id in remove_ids {
            state.savepoints.remove(&id);
        }
        Ok(())
    }

    // ---------------------------------------------------------------------
    // Atomic batches
    // ---------------------------------------------------------------------

    pub fn atomic_batch(&self, namespace: &str, ops: &[BatchOp]) -> Result<CommitToken, PageError> {
        self.atomic_batch_impl(namespace, None, ops, None)
    }

    pub fn atomic_batch_if(
        &self,
        namespace: &str,
        expected_generation: u64,
        ops: &[BatchOp],
    ) -> Result<CommitToken, PageError> {
        self.atomic_batch_impl(namespace, Some(expected_generation), ops, None)
    }

    #[doc(hidden)]
    pub fn atomic_batch_with_fault(
        &self,
        namespace: &str,
        ops: &[BatchOp],
        fail_after_op: Option<usize>,
    ) -> Result<CommitToken, PageError> {
        self.atomic_batch_impl(namespace, None, ops, fail_after_op)
    }

    fn atomic_batch_impl(
        &self,
        namespace: &str,
        expected: Option<u64>,
        ops: &[BatchOp],
        fail_after: Option<usize>,
    ) -> Result<CommitToken, PageError> {
        let metrics = self.shared.metrics.clone();
        let result = self.atomic_batch_inner(namespace, expected, ops, fail_after, &metrics);
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.write_ops, 1);
            Metrics::inc(&metrics.batches_committed, 1);
        } else {
            Metrics::inc(&metrics.batches_failed, 1);
        }
        track(&metrics, result)
    }

    fn atomic_batch_inner(
        &self,
        namespace: &str,
        expected: Option<u64>,
        ops: &[BatchOp],
        fail_after: Option<usize>,
        metrics: &Metrics,
    ) -> Result<CommitToken, PageError> {
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        let (old_gen, savepoint_active) = {
            let ns = state
                .namespaces
                .get(namespace)
                .ok_or_else(|| PageError::NamespaceNotFound(namespace.to_string()))?;
            if let Some(expected) = expected
                && ns.generation != expected
            {
                return Err(PageError::Conflict {
                    expected,
                    actual: ns.generation,
                });
            }
            (ns.generation, !ns.savepoint_order.is_empty())
        };
        let mut undos: Vec<UndoEntry> = Vec::new();
        let mut events: Vec<WalEvent> = Vec::new();
        let mut allocated: Vec<PageId> = Vec::new();
        let mut alloc_count = 0u64;
        let mut free_count = 0u64;
        let mut meta_count = 0u64;
        let mut page_write_count = 0u64;
        let durability = self.durability;

        for (op_index, op) in ops.iter().enumerate() {
            if fail_after == Some(op_index) {
                let _ = rollback_undos(&mut state, namespace, &mut undos);
                return Err(PageError::InjectedFault { after_op: op_index });
            }
            let op_result: Result<(), PageError> = (|| {
                match op {
                    BatchOp::MetaPut { key, value } => {
                        let old = {
                            let ns = state.namespaces.get_mut(namespace).expect("ns exists");
                            ns.meta.insert(key.clone(), value.clone())
                        };
                        if durability != Durability::Ephemeral {
                            events.push(WalEvent::MetaPut {
                                key: key.clone(),
                                value: value.clone(),
                            });
                        }
                        undos.push(UndoEntry::MetaPut {
                            key: key.clone(),
                            old,
                        });
                        meta_count += 1;
                    }
                    BatchOp::MetaDelete { key } => {
                        let old = {
                            let ns = state.namespaces.get_mut(namespace).expect("ns exists");
                            ns.meta.remove(key)
                        };
                        if let Some(old) = old {
                            if durability != Durability::Ephemeral {
                                events.push(WalEvent::MetaDelete { key: key.clone() });
                            }
                            undos.push(UndoEntry::MetaDelete {
                                key: key.clone(),
                                old,
                            });
                            meta_count += 1;
                        }
                    }
                    BatchOp::PageAlloc { space, init } => {
                        let arc = state
                            .namespaces
                            .get(namespace)
                            .and_then(|ns| ns.spaces.get(space))
                            .cloned()
                            .ok_or_else(|| PageError::SpaceNotFound {
                                namespace: namespace.to_string(),
                                space: space.clone(),
                            })?;
                        if let Some(data) = init
                            && data.len() != arc.page_size
                        {
                            return Err(PageError::InvalidBufferLen {
                                page: PageId::new(0, 0),
                                expected: arc.page_size,
                                actual: data.len(),
                            });
                        }
                        check_alloc_quota(
                            &self.shared,
                            &state,
                            namespace,
                            state.namespaces.get(namespace).expect("ns exists"),
                            arc.page_size,
                        )?;
                        let (index, generation) = arc.alloc_slot()?;
                        let page = PageId::new(index, generation);
                        if let Some(data) = init {
                            let data_owned = data.clone();
                            arc.with_page_write(page, |bytes| bytes.copy_from_slice(&data_owned))
                                .map_err(|err| {
                                    PageError::Internal(format!("init new page: {err}"))
                                })?;
                        }
                        undos.push(UndoEntry::PageAlloc {
                            space: space.clone(),
                            index,
                            generation,
                        });
                        if durability != Durability::Ephemeral {
                            events.push(WalEvent::PageAlloc {
                                space: space.clone(),
                                index,
                                generation,
                                init: init.clone(),
                            });
                        }
                        allocated.push(page);
                        {
                            let ns = state.namespaces.get_mut(namespace).expect("ns exists");
                            ns.used_pages += 1;
                            ns.used_bytes += arc.page_size as u64;
                        }
                        state.global_used_pages += 1;
                        state.global_used_bytes += arc.page_size as u64;
                        alloc_count += 1;
                    }
                    BatchOp::PageFree { space, page } => {
                        let arc = state
                            .namespaces
                            .get(namespace)
                            .and_then(|ns| ns.spaces.get(space))
                            .cloned()
                            .ok_or_else(|| PageError::SpaceNotFound {
                                namespace: namespace.to_string(),
                                space: space.clone(),
                            })?;
                        if arc.dropped.load(Ordering::Acquire) {
                            return Err(PageError::SpaceDropped {
                                namespace: namespace.to_string(),
                                space: space.clone(),
                            });
                        }
                        let old_data = arc.with_page_read(*page, |bytes| bytes.to_vec())?;
                        arc.free_slot(*page)?;
                        undos.push(UndoEntry::PageFree {
                            space: space.clone(),
                            index: page.index(),
                            generation: page.generation(),
                            old_data,
                        });
                        if durability != Durability::Ephemeral {
                            events.push(WalEvent::PageFree {
                                space: space.clone(),
                                index: page.index(),
                            });
                        }
                        {
                            let ns = state.namespaces.get_mut(namespace).expect("ns exists");
                            ns.used_pages = ns.used_pages.saturating_sub(1);
                            ns.used_bytes = ns.used_bytes.saturating_sub(arc.page_size as u64);
                        }
                        state.global_used_pages = state.global_used_pages.saturating_sub(1);
                        state.global_used_bytes =
                            state.global_used_bytes.saturating_sub(arc.page_size as u64);
                        free_count += 1;
                    }
                    BatchOp::PageWrite { space, page, data } => {
                        let arc = state
                            .namespaces
                            .get(namespace)
                            .and_then(|ns| ns.spaces.get(space))
                            .cloned()
                            .ok_or_else(|| PageError::SpaceNotFound {
                                namespace: namespace.to_string(),
                                space: space.clone(),
                            })?;
                        if data.len() != arc.page_size {
                            return Err(PageError::InvalidBufferLen {
                                page: *page,
                                expected: arc.page_size,
                                actual: data.len(),
                            });
                        }
                        let old_data = arc.with_page_read(*page, |bytes| bytes.to_vec())?;
                        let new_data = data.clone();
                        arc.with_page_write(*page, |bytes| bytes.copy_from_slice(&new_data))?;
                        undos.push(UndoEntry::PageWrite {
                            space: space.clone(),
                            index: page.index(),
                            generation: page.generation(),
                            old_data,
                        });
                        if durability != Durability::Ephemeral {
                            events.push(WalEvent::PageWrite {
                                space: space.clone(),
                                index: page.index(),
                                generation: page.generation(),
                                data: data.clone(),
                            });
                        }
                        page_write_count += 1;
                    }
                }
                Ok(())
            })();
            if let Err(err) = op_result {
                let _ = rollback_undos(&mut state, namespace, &mut undos);
                return Err(PageError::BatchOpFailed {
                    index: op_index,
                    source: Box::new(err),
                });
            }
        }
        if fail_after == Some(ops.len()) {
            let _ = rollback_undos(&mut state, namespace, &mut undos);
            return Err(PageError::InjectedFault {
                after_op: ops.len(),
            });
        }
        let new_gen = old_gen + 1;
        {
            let ns = state.namespaces.get_mut(namespace).expect("ns exists");
            ns.generation = new_gen;
        }
        if durability != Durability::Ephemeral
            && let Err(err) = wal_write_frame(
                &mut state.wal,
                durability,
                metrics,
                namespace,
                new_gen,
                events,
            )
        {
            let _ = rollback_undos(&mut state, namespace, &mut undos);
            if let Some(ns) = state.namespaces.get_mut(namespace) {
                ns.generation = old_gen;
            }
            return Err(err);
        }
        if savepoint_active {
            let ns = state.namespaces.get_mut(namespace).expect("ns exists");
            ns.undo.extend(undos);
        }
        Metrics::inc(&metrics.allocs, alloc_count);
        Metrics::inc(&metrics.frees, free_count);
        Metrics::inc(&metrics.metadata_ops, meta_count);
        Metrics::inc(&metrics.write_ops, page_write_count);
        Ok(CommitToken {
            namespace_generation: new_gen,
            allocated,
            ops_applied: ops.len(),
        })
    }

    // ---------------------------------------------------------------------
    // Flush / checkpoint / close
    // ---------------------------------------------------------------------

    pub fn flush(&self) -> Result<(), PageError> {
        let metrics = self.shared.metrics.clone();
        let result = (|| {
            let mut state = self.shared.lock_state();
            if state.closed || self.shared.closed.load(Ordering::Acquire) {
                return Err(PageError::StoreClosed);
            }
            if self.durability == Durability::Ephemeral {
                return Ok(());
            }
            flush_wal_locked(&mut state.wal, &metrics)
        })();
        if result.is_ok() {
            Metrics::inc(&metrics.flushes, 1);
        }
        track(&metrics, result)
    }

    pub fn checkpoint(&self) -> Result<CheckpointInfo, PageError> {
        let metrics = self.shared.metrics.clone();
        track(&metrics, self.checkpoint_inner(&metrics))
    }

    fn checkpoint_inner(&self, metrics: &Metrics) -> Result<CheckpointInfo, PageError> {
        let mut state = self.shared.lock_state();
        if state.closed || self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        if self.durability == Durability::Ephemeral {
            return Ok(CheckpointInfo {
                snapshot_bytes: 0,
                wal_bytes_truncated: 0,
                buffered_bytes_discarded: 0,
                fsync_calls: 0,
                last_lsn: 0,
            });
        }
        let data_dir = state
            .data_dir
            .clone()
            .ok_or_else(|| PageError::Internal("persistent store missing data_dir".into()))?;
        let checkpoint_path = state.checkpoint_path.clone().ok_or_else(|| {
            PageError::Internal("persistent store missing checkpoint_path".into())
        })?;
        let snapshot = build_snapshot(&state);
        let bytes = encode_snapshot(&snapshot);
        let snapshot_bytes = bytes.len() as u64;
        let tmp_path = data_dir.join("checkpoint.bin.tmp");
        let write_res = (|| -> Result<(), PageError> {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_path)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            Ok(())
        })();
        if let Err(err) = write_res {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(err);
        }
        std::fs::rename(&tmp_path, &checkpoint_path)?;
        fsync_dir(&data_dir)?;
        let mut fsync_calls = 2u64; // snapshot file + parent dir
        Metrics::inc(&metrics.disk_write_calls, 1);
        let mut wal_bytes_truncated = 0u64;
        let wal_path = state.wal.wal_path.clone();
        if let Some(wal_path) = wal_path
            && wal_path.exists()
        {
            let file = OpenOptions::new().read(true).write(true).open(&wal_path)?;
            let old_len = file.metadata().map(|m| m.len()).unwrap_or(0);
            file.set_len(0)?;
            file.sync_all()?;
            wal_bytes_truncated = old_len;
            fsync_calls += 1;
            Metrics::inc(&metrics.fsync_count, 1);
        }
        let buffered = state.wal.buffer.len() as u64;
        state.wal.buffer.clear();
        state.wal.buffer_frames = 0;
        state.wal.file = None;
        state.wal.needs_header = true;
        Metrics::dec(&metrics.wal_bytes_buffered, buffered);
        Metrics::inc(&metrics.fsync_count, 2);
        Metrics::inc(&metrics.checkpoints, 1);
        Ok(CheckpointInfo {
            snapshot_bytes,
            wal_bytes_truncated,
            buffered_bytes_discarded: buffered,
            fsync_calls,
            last_lsn: snapshot.last_lsn,
        })
    }

    pub fn stats(&self) -> PageStoreStats {
        let state = self.shared.lock_state();
        let mut classes = [
            ClassStats::empty(PageClass::Page4K),
            ClassStats::empty(PageClass::Page8K),
            ClassStats::empty(PageClass::Page16K),
            ClassStats::empty(PageClass::Page32K),
        ];
        let mut spaces_count = 0u32;
        let mut allocated_pages = 0u64;
        let mut free_pages = 0u64;
        let mut retired_pages = 0u64;
        let mut leased_pages = 0u64;
        let mut allocated_bytes = 0u64;
        let mut capacity_bytes = 0u64;
        for ns in state.namespaces.values() {
            for sp in ns.spaces.values() {
                let st = sp.stats();
                spaces_count += 1;
                allocated_pages += u64::from(st.allocated_pages);
                free_pages += u64::from(st.free_pages);
                retired_pages += u64::from(st.retired_pages);
                leased_pages += u64::from(st.leased_pages);
                allocated_bytes += st.allocated_bytes;
                capacity_bytes += st.capacity_bytes;
                let idx = st.class.code() as usize;
                let c = &mut classes[idx];
                c.spaces += 1;
                c.allocated_pages += u64::from(st.allocated_pages);
                c.free_pages += u64::from(st.free_pages);
                c.retired_pages += u64::from(st.retired_pages);
                c.leased_pages += u64::from(st.leased_pages);
                c.allocated_bytes += st.allocated_bytes;
                c.capacity_bytes += st.capacity_bytes;
            }
        }
        PageStoreStats {
            durability: self.durability,
            namespaces: state.namespaces.len() as u32,
            spaces: spaces_count,
            allocated_pages,
            free_pages,
            retired_pages,
            leased_pages,
            allocated_bytes,
            capacity_bytes,
            global_used_pages: state.global_used_pages,
            global_used_bytes: state.global_used_bytes,
            classes,
        }
    }

    pub fn close(&self) -> Result<(), PageError> {
        let metrics = self.shared.metrics.clone();
        track(&metrics, self.close_inner())
    }

    fn close_inner(&self) -> Result<(), PageError> {
        let mut state = self.shared.lock_state();
        if state.closed {
            return Ok(());
        }
        for ns in state.namespaces.values() {
            for sp in ns.spaces.values() {
                if Arc::strong_count(sp) > 1 {
                    return Err(PageError::ActiveHandles);
                }
            }
        }
        state.closed = true;
        self.shared.closed.store(true, Ordering::Release);
        state.namespaces.clear();
        state.savepoints.clear();
        state.wal.buffer.clear();
        state.wal.buffer_frames = 0;
        state.wal.file = None;
        state.lock = None;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// PageSpace
// ---------------------------------------------------------------------------

/// Handle to one fixed-class page space inside a namespace. Independent from
/// the BTree/Table value keyspace; pages are raw fixed-size byte blocks.
#[derive(Clone)]
pub struct PageSpace {
    pub(crate) shared: Arc<StoreShared>,
    pub(crate) inner: Arc<SpaceInner>,
}

impl std::fmt::Debug for PageSpace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageSpace")
            .field("namespace", &self.inner.namespace)
            .field("name", &self.inner.name)
            .field("class", &self.inner.class)
            .field("capacity_pages", &self.inner.capacity)
            .finish()
    }
}

impl PageSpace {
    pub fn namespace(&self) -> &str {
        &self.inner.namespace
    }

    pub fn name(&self) -> &str {
        &self.inner.name
    }

    pub fn page_class(&self) -> PageClass {
        self.inner.class
    }

    pub fn page_size(&self) -> usize {
        self.inner.page_size
    }

    pub fn capacity_pages(&self) -> u32 {
        self.inner.capacity
    }

    pub fn is_dropped(&self) -> bool {
        self.inner.dropped.load(Ordering::Acquire)
    }

    pub fn stats(&self) -> PageSpaceStats {
        self.inner.stats()
    }

    pub fn reclaim(&self) -> usize {
        self.inner.reclaim()
    }

    pub fn pin_epoch(&self) -> EpochGuard {
        self.inner.pin_epoch(self.shared.clone())
    }

    fn check_open(&self) -> Result<(), PageError> {
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(PageError::StoreClosed);
        }
        if self.inner.dropped.load(Ordering::Acquire) {
            return Err(PageError::SpaceDropped {
                namespace: self.inner.namespace.to_string(),
                space: self.inner.name.to_string(),
            });
        }
        Ok(())
    }

    pub fn alloc(&self) -> Result<PageId, PageError> {
        let metrics = self.shared.metrics.clone();
        let result = self.alloc_inner(&metrics);
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.write_ops, 1);
            Metrics::inc(&metrics.allocs, 1);
        }
        track(&metrics, result)
    }

    fn alloc_inner(&self, metrics: &Metrics) -> Result<PageId, PageError> {
        let mut state = self.shared.lock_state();
        self.check_open()?;
        let ns_name = self.inner.namespace.to_string();
        let space_name = self.inner.name.to_string();
        let page_size = self.inner.page_size;
        let durability = self.durability();
        {
            let ns = state
                .namespaces
                .get(&ns_name)
                .ok_or_else(|| PageError::NamespaceDropped(ns_name.clone()))?;
            check_alloc_quota(&self.shared, &state, &ns_name, ns, page_size)?;
        }
        let (index, generation) = self.inner.alloc_slot()?;
        let page = PageId::new(index, generation);
        let (old_gen, new_gen, savepoint_active) = {
            let ns = state.namespaces.get_mut(&ns_name).expect("checked");
            let old_gen = ns.generation;
            let new_gen = old_gen + 1;
            ns.generation = new_gen;
            ns.used_pages += 1;
            ns.used_bytes += page_size as u64;
            (old_gen, new_gen, !ns.savepoint_order.is_empty())
        };
        state.global_used_pages += 1;
        state.global_used_bytes += page_size as u64;
        if durability != Durability::Ephemeral {
            let events = vec![WalEvent::PageAlloc {
                space: space_name.clone(),
                index,
                generation,
                init: None,
            }];
            if let Err(err) = wal_write_frame(
                &mut state.wal,
                durability,
                metrics,
                &ns_name,
                new_gen,
                events,
            ) {
                let _ = self.inner.undo_alloc_slot(index, generation);
                let ns = state.namespaces.get_mut(&ns_name).expect("checked");
                ns.generation = old_gen;
                ns.used_pages = ns.used_pages.saturating_sub(1);
                ns.used_bytes = ns.used_bytes.saturating_sub(page_size as u64);
                state.global_used_pages = state.global_used_pages.saturating_sub(1);
                state.global_used_bytes = state.global_used_bytes.saturating_sub(page_size as u64);
                return Err(err);
            }
        }
        if savepoint_active {
            let ns = state.namespaces.get_mut(&ns_name).expect("checked");
            ns.undo.push(UndoEntry::PageAlloc {
                space: space_name,
                index,
                generation,
            });
        }
        Ok(page)
    }

    fn durability(&self) -> Durability {
        self.shared.durability
    }

    pub fn free(&self, page: PageId) -> Result<(), PageError> {
        let metrics = self.shared.metrics.clone();
        let result = self.free_inner(page, &metrics);
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.write_ops, 1);
            Metrics::inc(&metrics.frees, 1);
        }
        track(&metrics, result)
    }

    fn free_inner(&self, page: PageId, metrics: &Metrics) -> Result<(), PageError> {
        let mut state = self.shared.lock_state();
        self.check_open()?;
        let ns_name = self.inner.namespace.to_string();
        let space_name = self.inner.name.to_string();
        let page_size = self.inner.page_size;
        let durability = self.durability();
        let savepoint_active = !state
            .namespaces
            .get(&ns_name)
            .ok_or_else(|| PageError::NamespaceDropped(ns_name.clone()))?
            .savepoint_order
            .is_empty();
        let need_old = durability == Durability::Strict || savepoint_active;
        let old_data = if need_old {
            self.inner.with_page_read(page, |bytes| bytes.to_vec())?
        } else {
            Vec::new()
        };
        self.inner.free_slot(page)?;
        let (old_gen, new_gen) = {
            let ns = state.namespaces.get_mut(&ns_name).expect("checked");
            let old_gen = ns.generation;
            let new_gen = old_gen + 1;
            ns.generation = new_gen;
            ns.used_pages = ns.used_pages.saturating_sub(1);
            ns.used_bytes = ns.used_bytes.saturating_sub(page_size as u64);
            (old_gen, new_gen)
        };
        state.global_used_pages = state.global_used_pages.saturating_sub(1);
        state.global_used_bytes = state.global_used_bytes.saturating_sub(page_size as u64);
        if durability != Durability::Ephemeral {
            let events = vec![WalEvent::PageFree {
                space: space_name.clone(),
                index: page.index(),
            }];
            if let Err(err) = wal_write_frame(
                &mut state.wal,
                durability,
                metrics,
                &ns_name,
                new_gen,
                events,
            ) {
                // Strict WAL failure: restore page/quota/generation.
                let restore =
                    self.inner
                        .install_allocated(page.index(), page.generation(), &old_data);
                let ns = state.namespaces.get_mut(&ns_name).expect("checked");
                ns.generation = old_gen;
                ns.used_pages += 1;
                ns.used_bytes += page_size as u64;
                state.global_used_pages += 1;
                state.global_used_bytes += page_size as u64;
                return match restore {
                    Ok(()) => Err(err),
                    Err(restore_err) => Err(PageError::Internal(format!(
                        "WAL failure rollback failed: {err}; restore error: {restore_err}"
                    ))),
                };
            }
        }
        if savepoint_active {
            let ns = state.namespaces.get_mut(&ns_name).expect("checked");
            ns.undo.push(UndoEntry::PageFree {
                space: space_name,
                index: page.index(),
                generation: page.generation(),
                old_data,
            });
        }
        Ok(())
    }

    pub fn lease_page(&self, page: PageId, mode: PageLeaseMode) -> Result<PageLease, PageError> {
        let metrics = self.shared.metrics.clone();
        let result = (|| {
            let state = self.shared.lock_state();
            self.check_open()?;
            if !state.namespaces.contains_key(self.inner.namespace.as_ref()) {
                return Err(PageError::NamespaceDropped(
                    self.inner.namespace.to_string(),
                ));
            }
            let lease = self.inner.acquire_lease(self.shared.clone(), page, mode)?;
            drop(state);
            Ok(lease)
        })();
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            match mode {
                PageLeaseMode::Read => Metrics::inc(&metrics.read_ops, 1),
                PageLeaseMode::Write => Metrics::inc(&metrics.write_ops, 1),
            }
        }
        track(&metrics, result)
    }

    pub fn with_page<R>(&self, page: PageId, f: impl FnOnce(&[u8]) -> R) -> Result<R, PageError> {
        let metrics = self.shared.metrics.clone();
        let result = (|| {
            self.check_open()?;
            self.inner.with_page_read(page, f)
        })();
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.read_ops, 1);
        }
        track(&metrics, result)
    }

    pub fn read_into(&self, page: PageId, dst: &mut [u8]) -> Result<usize, PageError> {
        let metrics = self.shared.metrics.clone();
        let result = self.read_into_inner(page, dst);
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.read_ops, 1);
        }
        track(&metrics, result)
    }

    fn read_into_inner(&self, page: PageId, dst: &mut [u8]) -> Result<usize, PageError> {
        self.check_open()?;
        let page_size = self.inner.page_size;
        if dst.len() < page_size {
            return Err(PageError::InvalidBufferLen {
                page,
                expected: page_size,
                actual: dst.len(),
            });
        }
        self.inner.with_page_read(page, |bytes| {
            dst[..page_size].copy_from_slice(bytes);
            page_size
        })
    }

    pub fn write_from(&self, page: PageId, src: &[u8]) -> Result<(), PageError> {
        let metrics = self.shared.metrics.clone();
        let result = self.write_from_inner(page, src, &metrics);
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.write_ops, 1);
        }
        track(&metrics, result)
    }

    fn write_from_inner(
        &self,
        page: PageId,
        src: &[u8],
        metrics: &Metrics,
    ) -> Result<(), PageError> {
        let mut state = self.shared.lock_state();
        self.check_open()?;
        let page_size = self.inner.page_size;
        if src.len() != page_size {
            return Err(PageError::InvalidBufferLen {
                page,
                expected: page_size,
                actual: src.len(),
            });
        }
        let ns_name = self.inner.namespace.to_string();
        let space_name = self.inner.name.to_string();
        let durability = self.durability();
        let savepoint_active = !state
            .namespaces
            .get(&ns_name)
            .ok_or_else(|| PageError::NamespaceDropped(ns_name.clone()))?
            .savepoint_order
            .is_empty();
        let need_old = durability == Durability::Strict || savepoint_active;
        let mut old_data: Option<Vec<u8>> = None;
        self.inner.with_page_write(page, |bytes| {
            if need_old {
                old_data = Some(bytes.to_vec());
            }
            bytes.copy_from_slice(src);
        })?;
        let changed = match &old_data {
            Some(old) => old.as_slice() != src,
            None => true,
        };
        if !changed {
            return Ok(());
        }
        let (old_gen, new_gen) = {
            let ns = state.namespaces.get_mut(&ns_name).expect("checked");
            let old_gen = ns.generation;
            let new_gen = old_gen + 1;
            ns.generation = new_gen;
            (old_gen, new_gen)
        };
        if durability != Durability::Ephemeral {
            let events = vec![WalEvent::PageWrite {
                space: space_name.clone(),
                index: page.index(),
                generation: page.generation(),
                data: src.to_vec(),
            }];
            if let Err(err) = wal_write_frame(
                &mut state.wal,
                durability,
                metrics,
                &ns_name,
                new_gen,
                events,
            ) {
                if let Some(old) = &old_data {
                    let restore_old = old.clone();
                    let _ = self
                        .inner
                        .with_page_write(page, |bytes| bytes.copy_from_slice(&restore_old));
                }
                if let Some(ns) = state.namespaces.get_mut(&ns_name) {
                    ns.generation = old_gen;
                }
                return Err(err);
            }
        }
        if savepoint_active && let Some(ns) = state.namespaces.get_mut(&ns_name) {
            ns.undo.push(UndoEntry::PageWrite {
                space: space_name,
                index: page.index(),
                generation: page.generation(),
                old_data: old_data.expect("old data captured for savepoint"),
            });
        }
        Ok(())
    }

    pub fn with_page_mut<R>(
        &self,
        page: PageId,
        f: impl FnOnce(&mut [u8]) -> R,
    ) -> Result<R, PageError> {
        let metrics = self.shared.metrics.clone();
        let result = self.with_page_mut_inner(page, f, &metrics);
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.write_ops, 1);
        }
        track(&metrics, result)
    }

    fn with_page_mut_inner<R>(
        &self,
        page: PageId,
        f: impl FnOnce(&mut [u8]) -> R,
        metrics: &Metrics,
    ) -> Result<R, PageError> {
        let mut state = self.shared.lock_state();
        self.check_open()?;
        let ns_name = self.inner.namespace.to_string();
        let space_name = self.inner.name.to_string();
        let durability = self.durability();
        let savepoint_active = !state
            .namespaces
            .get(&ns_name)
            .ok_or_else(|| PageError::NamespaceDropped(ns_name.clone()))?
            .savepoint_order
            .is_empty();
        let need_old = durability == Durability::Strict || savepoint_active;
        let mut old_data: Option<Vec<u8>> = None;
        let mut new_data: Option<Vec<u8>> = None;
        let value = self.inner.with_page_write(page, |bytes| {
            if need_old {
                old_data = Some(bytes.to_vec());
            }
            let value = f(bytes);
            if durability != Durability::Ephemeral || savepoint_active {
                new_data = Some(bytes.to_vec());
            }
            value
        })?;
        let changed = match (&old_data, &new_data) {
            (Some(old), Some(new)) => old != new,
            (None, None) => true,
            _ => true,
        };
        if !changed {
            return Ok(value);
        }
        let (old_gen, new_gen) = {
            let ns = state.namespaces.get_mut(&ns_name).expect("checked");
            let old_gen = ns.generation;
            let new_gen = old_gen + 1;
            ns.generation = new_gen;
            (old_gen, new_gen)
        };
        if durability != Durability::Ephemeral {
            let data = new_data
                .clone()
                .expect("new data captured for persistent store");
            let events = vec![WalEvent::PageWrite {
                space: space_name.clone(),
                index: page.index(),
                generation: page.generation(),
                data,
            }];
            if let Err(err) = wal_write_frame(
                &mut state.wal,
                durability,
                metrics,
                &ns_name,
                new_gen,
                events,
            ) {
                if let Some(old) = &old_data {
                    let restore_old = old.clone();
                    let _ = self
                        .inner
                        .with_page_write(page, |bytes| bytes.copy_from_slice(&restore_old));
                }
                if let Some(ns) = state.namespaces.get_mut(&ns_name) {
                    ns.generation = old_gen;
                }
                return Err(err);
            }
        }
        if savepoint_active && let Some(ns) = state.namespaces.get_mut(&ns_name) {
            ns.undo.push(UndoEntry::PageWrite {
                space: space_name,
                index: page.index(),
                generation: page.generation(),
                old_data: old_data.expect("old data captured for savepoint"),
            });
        }
        Ok(value)
    }

    pub fn read_pages_into(
        &self,
        pages: &[PageId],
        buffers: &mut [&mut [u8]],
    ) -> Result<Vec<Result<usize, PageError>>, PageError> {
        let metrics = self.shared.metrics.clone();
        if pages.len() != buffers.len() {
            let err = PageError::Internal(format!(
                "read_pages_into: {} pages vs {} buffers",
                pages.len(),
                buffers.len()
            ));
            return track(&metrics, Err(err));
        }
        let result = (|| {
            let state = self.shared.lock_state();
            self.check_open()?;
            if !state.namespaces.contains_key(self.inner.namespace.as_ref()) {
                return Err(PageError::NamespaceDropped(
                    self.inner.namespace.to_string(),
                ));
            }
            let mut out = Vec::with_capacity(pages.len());
            for (page, buffer) in pages.iter().zip(buffers.iter_mut()) {
                if buffer.len() < self.inner.page_size {
                    let err = PageError::InvalidBufferLen {
                        page: *page,
                        expected: self.inner.page_size,
                        actual: buffer.len(),
                    };
                    Metrics::inc(&metrics.errors, 1); // per-item error accounting
                    out.push(Err(err));
                    continue;
                }
                let res = self.read_into_locked(*page, buffer);
                if res.is_err() {
                    Metrics::inc(&metrics.errors, 1);
                }
                out.push(res);
            }
            Ok(out)
        })();
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.read_ops, pages.len() as u64);
        }
        track(&metrics, result)
    }

    fn read_into_locked(&self, page: PageId, dst: &mut [u8]) -> Result<usize, PageError> {
        let page_size = self.inner.page_size;
        self.inner.with_page_read(page, |bytes| {
            dst[..page_size].copy_from_slice(bytes);
            page_size
        })
    }

    pub fn write_pages(&self, items: &[(PageId, &[u8])]) -> Vec<Result<(), PageError>> {
        let metrics = self.shared.metrics.clone();
        let mut results: Vec<Result<(), PageError>> = Vec::with_capacity(items.len());
        let mut state = self.shared.lock_state();
        if self.check_open().is_err()
            || !state.namespaces.contains_key(self.inner.namespace.as_ref())
        {
            let err = if self.shared.closed.load(Ordering::Acquire) {
                PageError::StoreClosed
            } else if self.inner.dropped.load(Ordering::Acquire) {
                PageError::SpaceDropped {
                    namespace: self.inner.namespace.to_string(),
                    space: self.inner.name.to_string(),
                }
            } else {
                PageError::NamespaceDropped(self.inner.namespace.to_string())
            };
            for _ in items {
                Metrics::inc(&metrics.errors, 1);
                results.push(Err(PageError::Internal(err.to_string())));
            }
            return results;
        }
        let ns_name = self.inner.namespace.to_string();
        let space_name = self.inner.name.to_string();
        let page_size = self.inner.page_size;
        let durability = self.durability();
        let savepoint_active = state
            .namespaces
            .get(&ns_name)
            .map(|ns| !ns.savepoint_order.is_empty())
            .unwrap_or(false);
        let need_old = durability == Durability::Strict || savepoint_active;
        let mut undos: Vec<UndoEntry> = Vec::new();
        let mut events: Vec<WalEvent> = Vec::new();
        let mut success_count = 0usize;
        for (page, data) in items {
            if data.len() != page_size {
                let err = PageError::InvalidBufferLen {
                    page: *page,
                    expected: page_size,
                    actual: data.len(),
                };
                Metrics::inc(&metrics.errors, 1);
                results.push(Err(err));
                continue;
            }
            let mut old_data: Option<Vec<u8>> = None;
            let write_res = self.inner.with_page_write(*page, |bytes| {
                if need_old {
                    old_data = Some(bytes.to_vec());
                }
                bytes.copy_from_slice(data);
            });
            if let Err(err) = write_res {
                Metrics::inc(&metrics.errors, 1);
                results.push(Err(err));
                continue;
            }
            let changed = match &old_data {
                Some(old) => old.as_slice() != *data,
                None => true,
            };
            if changed {
                undos.push(UndoEntry::PageWrite {
                    space: space_name.clone(),
                    index: page.index(),
                    generation: page.generation(),
                    old_data: old_data.unwrap_or_default(),
                });
                if durability != Durability::Ephemeral {
                    events.push(WalEvent::PageWrite {
                        space: space_name.clone(),
                        index: page.index(),
                        generation: page.generation(),
                        data: data.to_vec(),
                    });
                }
                success_count += 1;
            } else if savepoint_active {
                // Data unchanged: still record an undo snapshot so rollback is
                // conservative even if later writes in the same batch occur.
                undos.push(UndoEntry::PageWrite {
                    space: space_name.clone(),
                    index: page.index(),
                    generation: page.generation(),
                    old_data: old_data.unwrap_or_default(),
                });
            }
            results.push(Ok(()));
        }
        if success_count > 0 {
            let (old_gen, new_gen) = {
                let ns = state.namespaces.get_mut(&ns_name).expect("checked");
                let old_gen = ns.generation;
                let new_gen = old_gen + 1;
                ns.generation = new_gen;
                (old_gen, new_gen)
            };
            if durability != Durability::Ephemeral
                && let Err(err) = wal_write_frame(
                    &mut state.wal,
                    durability,
                    &metrics,
                    &ns_name,
                    new_gen,
                    events,
                )
            {
                rollback_undos_locked(&self.shared, &mut state, &ns_name, &mut undos);
                if let Some(ns) = state.namespaces.get_mut(&ns_name) {
                    ns.generation = old_gen;
                }
                let message = err.to_string();
                for entry in results.iter_mut() {
                    if entry.is_ok() {
                        Metrics::inc(&metrics.errors, 1);
                        *entry = Err(PageError::Io(std::io::Error::other(message.clone())));
                    }
                }
                return results;
            }
            if savepoint_active && let Some(ns) = state.namespaces.get_mut(&ns_name) {
                ns.undo.extend(undos);
            }
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.write_ops, success_count as u64);
        }
        results
    }
}

impl PageLease {
    /// Borrow the leased page mutably under the Write lease. Savepoint undo
    /// and Relaxed/Strict WAL logging are applied using the same rules as
    /// [`PageSpace::with_page_mut`].
    pub fn with_bytes_mut<R>(&mut self, f: impl FnOnce(&mut [u8]) -> R) -> Result<R, PageError> {
        if self.mode != PageLeaseMode::Write {
            return Err(PageError::LeaseConflict {
                page: self.page,
                mode: PageLeaseMode::Write,
            });
        }
        let shared = self.shared.clone();
        let metrics = shared.metrics.clone();
        let result = (|| {
            let mut state = shared.lock_state();
            if state.closed || shared.closed.load(Ordering::Acquire) {
                return Err(PageError::StoreClosed);
            }
            let ns_name = self.inner.namespace.to_string();
            let space_name = self.inner.name.to_string();
            if self.inner.dropped.load(Ordering::Acquire)
                || !state.namespaces.contains_key(&ns_name)
            {
                return Err(PageError::NamespaceDropped(ns_name.clone()));
            }
            let durability = shared.durability;
            let savepoint_active = state
                .namespaces
                .get(&ns_name)
                .map(|ns| !ns.savepoint_order.is_empty())
                .unwrap_or(false);
            let need_old = durability == Durability::Strict || savepoint_active;
            let mut old_data: Option<Vec<u8>> = None;
            let mut new_data: Option<Vec<u8>> = None;
            let index = self.index;
            let value = self.inner.with_lease_write_raw(index, |bytes| {
                if need_old {
                    old_data = Some(bytes.to_vec());
                }
                let value = f(bytes);
                if durability != Durability::Ephemeral || savepoint_active {
                    new_data = Some(bytes.to_vec());
                }
                value
            });
            let changed = match (&old_data, &new_data) {
                (Some(old), Some(new)) => old != new,
                _ => true,
            };
            if !changed {
                return Ok(value);
            }
            let (old_gen, new_gen) = {
                let ns = state.namespaces.get_mut(&ns_name).expect("checked");
                let old_gen = ns.generation;
                let new_gen = old_gen + 1;
                ns.generation = new_gen;
                (old_gen, new_gen)
            };
            if durability != Durability::Ephemeral {
                let data = new_data
                    .clone()
                    .expect("new data captured for persistent store");
                let events = vec![WalEvent::PageWrite {
                    space: space_name.clone(),
                    index: self.page.index(),
                    generation: self.page.generation(),
                    data,
                }];
                if let Err(err) = wal_write_frame(
                    &mut state.wal,
                    durability,
                    &metrics,
                    &ns_name,
                    new_gen,
                    events,
                ) {
                    if let Some(old) = &old_data {
                        let restore = old.clone();
                        self.inner.with_lease_write_raw(index, |bytes| {
                            bytes.copy_from_slice(&restore);
                        });
                    }
                    if let Some(ns) = state.namespaces.get_mut(&ns_name) {
                        ns.generation = old_gen;
                    }
                    return Err(err);
                }
            }
            if savepoint_active && let Some(ns) = state.namespaces.get_mut(&ns_name) {
                ns.undo.push(UndoEntry::PageWrite {
                    space: space_name,
                    index: self.page.index(),
                    generation: self.page.generation(),
                    old_data: old_data.expect("old data captured for savepoint"),
                });
            }
            Ok(value)
        })();
        if result.is_ok() {
            Metrics::inc(&metrics.ops, 1);
            Metrics::inc(&metrics.write_ops, 1);
        }
        track(&metrics, result)
    }
}

// ---------------------------------------------------------------------------
// Undo rollback and persistence replay
// ---------------------------------------------------------------------------

fn rollback_undos_locked(
    shared: &StoreShared,
    state: &mut StoreState,
    ns_name: &str,
    undos: &mut Vec<UndoEntry>,
) {
    let _ = apply_undo_entries(state, ns_name, undos);
    let _ = shared;
}

fn rollback_undos(
    state: &mut StoreState,
    ns_name: &str,
    undos: &mut Vec<UndoEntry>,
) -> Result<(), PageError> {
    apply_undo_entries(state, ns_name, undos)
}

fn apply_undo_entries(
    state: &mut StoreState,
    ns_name: &str,
    undos: &mut Vec<UndoEntry>,
) -> Result<(), PageError> {
    while let Some(entry) = undos.pop() {
        match entry {
            UndoEntry::MetaPut { key, old } => {
                let ns = state
                    .namespaces
                    .get_mut(ns_name)
                    .ok_or_else(|| PageError::NamespaceNotFound(ns_name.to_string()))?;
                match old {
                    Some(v) => {
                        ns.meta.insert(key, v);
                    }
                    None => {
                        ns.meta.remove(&key);
                    }
                }
            }
            UndoEntry::MetaDelete { key, old } => {
                let ns = state
                    .namespaces
                    .get_mut(ns_name)
                    .ok_or_else(|| PageError::NamespaceNotFound(ns_name.to_string()))?;
                ns.meta.insert(key, old);
            }
            UndoEntry::PageAlloc {
                space,
                index,
                generation,
            } => {
                let (arc, page_size) =
                    {
                        let ns = state
                            .namespaces
                            .get(ns_name)
                            .ok_or_else(|| PageError::NamespaceNotFound(ns_name.to_string()))?;
                        let arc = ns.spaces.get(&space).cloned().ok_or_else(|| {
                            PageError::SpaceNotFound {
                                namespace: ns_name.to_string(),
                                space: space.clone(),
                            }
                        })?;
                        let size = arc.page_size;
                        (arc, size)
                    };
                arc.undo_alloc_slot(index, generation)?;
                let ns = state.namespaces.get_mut(ns_name).expect("checked");
                ns.used_pages = ns.used_pages.saturating_sub(1);
                ns.used_bytes = ns.used_bytes.saturating_sub(page_size as u64);
                state.global_used_pages = state.global_used_pages.saturating_sub(1);
                state.global_used_bytes = state.global_used_bytes.saturating_sub(page_size as u64);
            }
            UndoEntry::PageFree {
                space,
                index,
                generation,
                old_data,
            } => {
                let (arc, page_size) =
                    {
                        let ns = state
                            .namespaces
                            .get(ns_name)
                            .ok_or_else(|| PageError::NamespaceNotFound(ns_name.to_string()))?;
                        let arc = ns.spaces.get(&space).cloned().ok_or_else(|| {
                            PageError::SpaceNotFound {
                                namespace: ns_name.to_string(),
                                space: space.clone(),
                            }
                        })?;
                        let size = arc.page_size;
                        (arc, size)
                    };
                arc.install_allocated(index, generation, &old_data)?;
                let ns = state.namespaces.get_mut(ns_name).expect("checked");
                ns.used_pages += 1;
                ns.used_bytes += page_size as u64;
                state.global_used_pages += 1;
                state.global_used_bytes += page_size as u64;
            }
            UndoEntry::PageWrite {
                space,
                index,
                generation,
                old_data,
            } => {
                let arc = state
                    .namespaces
                    .get(ns_name)
                    .and_then(|ns| ns.spaces.get(&space))
                    .cloned()
                    .ok_or_else(|| PageError::SpaceNotFound {
                        namespace: ns_name.to_string(),
                        space: space.clone(),
                    })?;
                let page = PageId::new(index, generation);
                arc.with_page_write(page, |bytes| bytes.copy_from_slice(&old_data))
                    .map_err(|err| PageError::Internal(format!("undo PageWrite failed: {err}")))?;
            }
        }
    }
    Ok(())
}

fn build_snapshot(state: &StoreState) -> Snapshot {
    let mut names: Vec<&String> = state.namespaces.keys().collect();
    names.sort();
    let mut namespaces = Vec::with_capacity(names.len());
    for name in names {
        let ns = &state.namespaces[name];
        let mut space_names: Vec<&String> = ns.spaces.keys().collect();
        space_names.sort();
        let mut spaces = Vec::with_capacity(space_names.len());
        for sname in space_names {
            let sp = &ns.spaces[sname];
            let (generation_seqs, allocated) = sp.snapshot_state();
            spaces.push(SnapshotSpace {
                name: sname.clone(),
                class: sp.class,
                capacity: sp.capacity,
                generation_seqs,
                allocated,
            });
        }
        namespaces.push(SnapshotNamespace {
            name: name.clone(),
            generation: ns.generation,
            max_pages: ns.quota.max_pages,
            max_bytes: ns.quota.max_bytes,
            meta: ns
                .meta
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            spaces,
        });
    }
    Snapshot {
        last_lsn: state.wal.last_lsn,
        namespaces,
    }
}

fn apply_snapshot(
    state: &mut StoreState,
    metrics: &Arc<Metrics>,
    snapshot: Snapshot,
) -> Result<(), PageError> {
    state.wal.last_lsn = snapshot.last_lsn;
    for ns_snap in snapshot.namespaces {
        let quota = Quota {
            max_pages: ns_snap.max_pages,
            max_bytes: ns_snap.max_bytes,
        };
        let mut ns = NamespaceState::new(quota);
        ns.generation = ns_snap.generation;
        for (k, v) in ns_snap.meta {
            ns.meta.insert(k, v);
        }
        for sp_snap in ns_snap.spaces {
            let inner = SpaceInner::new(
                Arc::from(ns_snap.name.as_str()),
                Arc::from(sp_snap.name.as_str()),
                sp_snap.class,
                sp_snap.capacity,
                metrics.clone(),
                Some(sp_snap.generation_seqs),
                &sp_snap.allocated,
            )?;
            let st = inner.stats();
            ns.used_pages += u64::from(st.allocated_pages);
            ns.used_bytes += st.allocated_bytes;
            state.global_used_pages += u64::from(st.allocated_pages);
            state.global_used_bytes += st.allocated_bytes;
            ns.spaces.insert(sp_snap.name, inner);
        }
        state.namespaces.insert(ns_snap.name, ns);
    }
    let _ = metrics;
    Ok(())
}

fn replay_frame(
    state: &mut StoreState,
    metrics: &Arc<Metrics>,
    frame: &WalFrame,
) -> Result<(), PageError> {
    for event in &frame.events {
        match event {
            WalEvent::CreateNamespace {
                name,
                max_pages,
                max_bytes,
            } => {
                if name != &frame.namespace {
                    return Err(PageError::Corrupt(
                        "CreateNamespace frame namespace mismatch".into(),
                    ));
                }
                if state.namespaces.contains_key(name) {
                    return Err(PageError::Corrupt(format!(
                        "WAL CreateNamespace duplicate: {name}"
                    )));
                }
                let mut ns = NamespaceState::new(Quota {
                    max_pages: *max_pages,
                    max_bytes: *max_bytes,
                });
                ns.generation = frame.generation;
                state.namespaces.insert(name.clone(), ns);
            }
            WalEvent::DropNamespace => {
                if let Some(ns) = state.namespaces.remove(&frame.namespace) {
                    state.global_used_pages = state.global_used_pages.saturating_sub(ns.used_pages);
                    state.global_used_bytes = state.global_used_bytes.saturating_sub(ns.used_bytes);
                }
            }
            WalEvent::CreateSpace {
                name,
                class,
                capacity,
            } => {
                let ns_name = frame.namespace.clone();
                let exists = state
                    .namespaces
                    .get(&ns_name)
                    .is_some_and(|ns| ns.spaces.contains_key(name));
                if exists {
                    return Err(PageError::Corrupt(format!(
                        "WAL CreateSpace duplicate: {ns_name}/{name}"
                    )));
                }
                let inner = SpaceInner::new(
                    Arc::from(ns_name.as_str()),
                    Arc::from(name.as_str()),
                    *class,
                    *capacity,
                    metrics.clone(),
                    None,
                    &[],
                )?;
                state
                    .namespaces
                    .get_mut(&ns_name)
                    .ok_or_else(|| PageError::Corrupt(format!("WAL namespace missing: {ns_name}")))?
                    .spaces
                    .insert(name.clone(), inner);
            }
            WalEvent::DropSpace { name } => {
                let ns = state.namespaces.get_mut(&frame.namespace).ok_or_else(|| {
                    PageError::Corrupt(format!("WAL namespace missing: {}", frame.namespace))
                })?;
                if let Some(sp) = ns.spaces.remove(name) {
                    let st = sp.stats();
                    ns.used_pages = ns.used_pages.saturating_sub(u64::from(st.allocated_pages));
                    ns.used_bytes = ns.used_bytes.saturating_sub(st.allocated_bytes);
                    state.global_used_pages = state
                        .global_used_pages
                        .saturating_sub(u64::from(st.allocated_pages));
                    state.global_used_bytes =
                        state.global_used_bytes.saturating_sub(st.allocated_bytes);
                }
            }
            WalEvent::SetNamespaceQuota {
                max_pages,
                max_bytes,
            } => {
                let ns = state.namespaces.get_mut(&frame.namespace).ok_or_else(|| {
                    PageError::Corrupt(format!("WAL namespace missing: {}", frame.namespace))
                })?;
                ns.quota = Quota {
                    max_pages: *max_pages,
                    max_bytes: *max_bytes,
                };
            }
            WalEvent::MetaPut { key, value } => {
                let ns = state.namespaces.get_mut(&frame.namespace).ok_or_else(|| {
                    PageError::Corrupt(format!("WAL namespace missing: {}", frame.namespace))
                })?;
                ns.meta.insert(key.clone(), value.clone());
            }
            WalEvent::MetaDelete { key } => {
                let ns = state.namespaces.get_mut(&frame.namespace).ok_or_else(|| {
                    PageError::Corrupt(format!("WAL namespace missing: {}", frame.namespace))
                })?;
                ns.meta.remove(key);
            }
            WalEvent::PageAlloc {
                space,
                index,
                generation,
                init,
            } => {
                let (arc, page_size) = {
                    let ns = state.namespaces.get(&frame.namespace).ok_or_else(|| {
                        PageError::Corrupt(format!("WAL namespace missing: {}", frame.namespace))
                    })?;
                    let arc = ns.spaces.get(space).cloned().ok_or_else(|| {
                        PageError::Corrupt(format!(
                            "WAL space missing: {}/{space}",
                            frame.namespace
                        ))
                    })?;
                    let size = arc.page_size;
                    (arc, size)
                };
                arc.replay_alloc(*index, *generation, init.as_deref())
                    .map_err(|err| PageError::Corrupt(format!("WAL PageAlloc replay: {err}")))?;
                let ns = state.namespaces.get_mut(&frame.namespace).expect("checked");
                ns.used_pages += 1;
                ns.used_bytes += page_size as u64;
                state.global_used_pages += 1;
                state.global_used_bytes += page_size as u64;
            }
            WalEvent::PageFree { space, index } => {
                let (arc, page_size) = {
                    let ns = state.namespaces.get(&frame.namespace).ok_or_else(|| {
                        PageError::Corrupt(format!("WAL namespace missing: {}", frame.namespace))
                    })?;
                    let arc = ns.spaces.get(space).cloned().ok_or_else(|| {
                        PageError::Corrupt(format!(
                            "WAL space missing: {}/{space}",
                            frame.namespace
                        ))
                    })?;
                    let size = arc.page_size;
                    (arc, size)
                };
                arc.replay_free(*index)
                    .map_err(|err| PageError::Corrupt(format!("WAL PageFree replay: {err}")))?;
                let ns = state.namespaces.get_mut(&frame.namespace).expect("checked");
                ns.used_pages = ns.used_pages.saturating_sub(1);
                ns.used_bytes = ns.used_bytes.saturating_sub(page_size as u64);
                state.global_used_pages = state.global_used_pages.saturating_sub(1);
                state.global_used_bytes = state.global_used_bytes.saturating_sub(page_size as u64);
            }
            WalEvent::PageWrite {
                space,
                index,
                generation,
                data,
            } => {
                let (arc, page_size) = {
                    let ns = state.namespaces.get(&frame.namespace).ok_or_else(|| {
                        PageError::Corrupt(format!("WAL namespace missing: {}", frame.namespace))
                    })?;
                    let arc = ns.spaces.get(space).cloned().ok_or_else(|| {
                        PageError::Corrupt(format!(
                            "WAL space missing: {}/{space}",
                            frame.namespace
                        ))
                    })?;
                    let size = arc.page_size;
                    (arc, size)
                };
                if data.len() != page_size {
                    return Err(PageError::Corrupt(format!(
                        "WAL PageWrite data len {} != page_size {page_size}",
                        data.len()
                    )));
                }
                let page = PageId::new(*index, *generation);
                arc.with_page_write(page, |bytes| bytes.copy_from_slice(data))
                    .map_err(|err| PageError::Corrupt(format!("WAL PageWrite replay: {err}")))?;
            }
        }
    }
    if let Some(ns) = state.namespaces.get_mut(&frame.namespace) {
        ns.generation = frame.generation;
    }
    Ok(())
}
