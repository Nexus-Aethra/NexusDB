//! Per-shard, per-scope vector index lifecycle and B+Tree directory access.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use storage::vector_cache::{HostVectorCache, VectorBudget};
use storage::vector_manifest::ArenaManifest;
use storage::wal::WalMode;
use storage::{StorageEngine, vector};

use crate::manager::block_on_io;
use crate::vector_index::{
    CpuComputeBackend, FlatIndex, IndexError, IndexMetadata, IndexSearchRequest, VectorId,
    VectorIndex, VectorRef,
};

const VECTOR_DIRECTORY_PREFIX: &[u8] = b"vec:";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ScopeKey {
    db: String,
    table: String,
    scope: String,
}

/// Owns all vector scopes on one shard thread.
///
/// Canonical bodies live in `storage::VectorArena`. The ordinary B+Tree is
/// used only as a fixed 16B `VectorRef` directory under `vec:{scope}:`, so a
/// legacy TAG_VEC value at the user key is never read or overwritten here.
pub struct VectorIndexManager {
    scopes: HashMap<ScopeKey, FlatIndex>,
    next_vector_id: VectorId,
    root: PathBuf,
    wal_mode: WalMode,
    backend: Arc<dyn crate::vector_index::ComputeBackend>,
    epoch: Arc<AtomicU64>,
    cache: HostVectorCache,
}

/// Concise alias for callers that already know the index is vector-specific.
pub type IndexManager = VectorIndexManager;

impl Default for VectorIndexManager {
    fn default() -> Self {
        Self::new(PathBuf::from("./data/vector_arena"), WalMode::default())
    }
}

impl VectorIndexManager {
    pub fn new(root: PathBuf, wal_mode: WalMode) -> Self {
        Self::with_backend(root, wal_mode, Arc::new(CpuComputeBackend))
    }

    pub fn with_backend(
        root: PathBuf,
        wal_mode: WalMode,
        backend: Arc<dyn crate::vector_index::ComputeBackend>,
    ) -> Self {
        Self::with_backend_and_epoch(root, wal_mode, backend, Arc::new(AtomicU64::new(0)))
    }

    /// Creates a manager with a caller-owned epoch clock. This is useful for
    /// deterministic stale-search tests and for sharing the shard CommitEpoch.
    pub fn with_backend_and_epoch(
        root: PathBuf,
        wal_mode: WalMode,
        backend: Arc<dyn crate::vector_index::ComputeBackend>,
        epoch: Arc<AtomicU64>,
    ) -> Self {
        Self {
            scopes: HashMap::new(),
            next_vector_id: 1,
            root,
            wal_mode,
            backend,
            epoch,
            cache: HostVectorCache::with_budget(VectorBudget::default()),
        }
    }

    pub fn epoch_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.epoch)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    pub fn scope_count(&self) -> usize {
        self.scopes.len()
    }

    pub fn cache_stats(&self) -> storage::vector_cache::VectorCacheStats {
        self.cache.stats()
    }

    /// Syncs Periodic arena WAL records without a full manifest rewrite.
    pub fn sync_wal(&mut self) -> Result<(), IndexError> {
        for index in self.scopes.values_mut() {
            index.sync_wal()?;
        }
        Ok(())
    }

    /// Checkpoints every arena WAL after its manifest is durable.
    pub fn checkpoint(&mut self) -> Result<(), IndexError> {
        for index in self.scopes.values_mut() {
            index.checkpoint_wal()?;
        }
        Ok(())
    }

    /// Syncs all canonical extents and checkpoints their WALs.
    pub fn flush(&mut self) -> Result<(), IndexError> {
        for index in self.scopes.values_mut() {
            index.flush()?;
        }
        Ok(())
    }

    /// Compacts scopes whose tombstone/extent shape reclaims meaningful space.
    pub fn compact(&mut self) -> Result<(), IndexError> {
        for index in self.scopes.values_mut() {
            if index.can_compact() {
                index.compact()?;
            }
        }
        Ok(())
    }

    /// Rebuilds every in-memory scope/key mapping from the persisted B+Tree
    /// VectorRef directory and canonical arena manifests.
    pub fn rebuild(&mut self, engine: &mut StorageEngine) -> Result<(), IndexError> {
        self.scopes.clear();
        self.next_vector_id = 1;
        let (dimensions, arena_next_id) = self.arena_dimensions()?;
        self.next_vector_id = arena_next_id;

        for db in engine.list_dbs() {
            let tables = engine
                .list_tables(&db)
                .map_err(|error| IndexError::Storage(error.to_string()))?;
            for table in tables {
                let refs = block_on_io(engine.scan_vector_refs(&db, &table, b"vec:"))
                    .map_err(|error| IndexError::Storage(error.to_string()))?;
                let mut by_scope: HashMap<String, Vec<(Vec<u8>, VectorRef)>> = HashMap::new();
                for (directory_key, vector_ref) in refs {
                    let (scope, key) = Self::split_directory_key(&directory_key)?;
                    let scope = std::str::from_utf8(scope)
                        .map_err(|error| IndexError::Arena(error.to_string()))?
                        .to_owned();
                    self.next_vector_id = self.next_vector_id.max(
                        vector_ref
                            .vector_id
                            .checked_add(1)
                            .ok_or_else(|| IndexError::Arena("vector id overflow".into()))?,
                    );
                    by_scope
                        .entry(scope.clone())
                        .or_default()
                        .push((key.to_vec(), vector_ref));
                }

                for (scope, entries) in by_scope {
                    let arena_scope = Self::arena_scope(&db, &table, &scope);
                    let dim = dimensions.get(&arena_scope).copied().ok_or_else(|| {
                        IndexError::Arena(format!(
                            "missing arena manifest for {db}.{table} scope {scope}"
                        ))
                    })?;
                    let mut index = FlatIndex::open_with_arena_scope_and_cache(
                        &scope,
                        &arena_scope,
                        dim,
                        &self.root,
                        self.wal_mode,
                        Arc::clone(&self.backend),
                        Arc::clone(&self.epoch),
                        self.cache.clone(),
                    )?;
                    for (key, vector_ref) in entries {
                        match index.arena().locate(vector_ref.vector_id) {
                            Ok(location) if location.generation == vector_ref.generation => {
                                index.restore_key(&key, vector_ref)?;
                            }
                            Ok(location) if location.generation > vector_ref.generation => {
                                let repaired = VectorRef {
                                    vector_id: vector_ref.vector_id,
                                    generation: location.generation,
                                };
                                block_on_io(engine.put_vector_ref(
                                    &db,
                                    &table,
                                    &Self::directory_key(&scope, &key),
                                    repaired,
                                ))
                                .map_err(|error| IndexError::Storage(error.to_string()))?;
                                index.restore_key(&key, repaired)?;
                            }
                            Ok(location) => {
                                return Err(IndexError::Arena(format!(
                                    "directory generation {} is newer than arena generation {}",
                                    vector_ref.generation, location.generation
                                )));
                            }
                            Err(storage::VectorArenaError::NotFound { .. }) => {
                                block_on_io(engine.delete_vector_ref(
                                    &db,
                                    &table,
                                    &Self::directory_key(&scope, &key),
                                ))
                                .map_err(|error| IndexError::Storage(error.to_string()))?;
                            }
                            Err(error) => return Err(IndexError::Arena(error.to_string())),
                        }
                    }
                    let _ = index.prune_orphans()?;
                    self.scopes.insert(
                        ScopeKey {
                            db: db.clone(),
                            table: table.clone(),
                            scope: scope.clone(),
                        },
                        index,
                    );
                }
            }
        }
        self.sync_epoch(engine.commit_epoch().get());
        Ok(())
    }

    fn arena_dimensions(&self) -> Result<(HashMap<String, u32>, VectorId), IndexError> {
        let mut dimensions = HashMap::new();
        let mut next_vector_id = 1;
        let root = self.root.join("vector_arena");
        if !root.exists() {
            return Ok((dimensions, next_vector_id));
        }
        for entry in fs::read_dir(root).map_err(|error| IndexError::Storage(error.to_string()))? {
            let entry = entry.map_err(|error| IndexError::Storage(error.to_string()))?;
            let manifest_path = entry.path().join("manifest.bin");
            if !manifest_path.exists() {
                continue;
            }
            let manifest = ArenaManifest::load(&manifest_path)
                .map_err(|error| IndexError::Arena(error.to_string()))?;
            for vector_id in manifest.vectors.keys().chain(manifest.tombstones.keys()) {
                next_vector_id = next_vector_id.max(
                    vector_id
                        .checked_add(1)
                        .ok_or_else(|| IndexError::Arena("vector id overflow".into()))?,
                );
            }
            if let Some(previous) = dimensions.insert(manifest.key.scope.clone(), manifest.key.dim)
                && previous != manifest.key.dim
            {
                return Err(IndexError::Arena(format!(
                    "scope {} has multiple arena dimensions: {previous} and {}",
                    manifest.key.scope, manifest.key.dim
                )));
            }
        }
        Ok((dimensions, next_vector_id))
    }

    fn split_directory_key(key: &[u8]) -> Result<(&[u8], &[u8]), IndexError> {
        let rest = key
            .strip_prefix(b"vec:")
            .ok_or_else(|| IndexError::Arena("vector directory key lacks vec: prefix".into()))?;
        let split = rest
            .iter()
            .position(|&byte| byte == b':')
            .ok_or_else(|| IndexError::Arena("vector directory key lacks scope".into()))?;
        let scope = &rest[..split];
        let id = &rest[split + 1..];
        if scope.is_empty() || id.is_empty() {
            return Err(IndexError::Arena(
                "vector directory key is incomplete".into(),
            ));
        }
        Ok((scope, id))
    }

    pub fn metadata(&self, db: &str, table: &str, scope: &str) -> Option<IndexMetadata> {
        self.scopes
            .get(&ScopeKey {
                db: db.into(),
                table: table.into(),
                scope: scope.into(),
            })
            .map(|index| index.metadata())
    }

    /// Validates and stores a canonical vector body, then publishes its ref.
    pub fn put(
        &mut self,
        engine: &mut StorageEngine,
        db: &str,
        table: &str,
        scope: &str,
        key: &[u8],
        payload: &[u8],
    ) -> Result<VectorRef, IndexError> {
        let decoded =
            vector::decode(payload).map_err(|error| IndexError::InvalidCodec(error.to_string()))?;
        if decoded.values().any(|value| !value.is_finite()) {
            return Err(IndexError::NonFiniteInput);
        }

        block_on_io(engine.ensure_table(db, table))
            .map_err(|error| IndexError::Storage(error.to_string()))?;
        let directory_key = Self::directory_key(scope, key);
        let old_ref = Self::read_ref(engine, db, table, &directory_key)?;

        // Validate against the scope schema before publishing the B+Tree ref.
        {
            let index = self.scope_index(db, table, scope, decoded.meta.dim)?;
            index.validate_payload(payload)?;
        }

        let vector_ref = match old_ref {
            Some(old) => VectorRef {
                vector_id: old.vector_id,
                generation: old
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| IndexError::Arena("vector generation overflow".into()))?,
            },
            None => VectorRef {
                vector_id: self.allocate_vector_id()?,
                generation: 1,
            },
        };

        let old_location = old_ref.and_then(|old| {
            self.scopes
                .get(&ScopeKey {
                    db: db.into(),
                    table: table.into(),
                    scope: scope.into(),
                })
                .and_then(|index| index.arena().locate(old.vector_id).ok())
        });
        let put_result = {
            let index = self.scope_index(db, table, scope, decoded.meta.dim)?;
            index.put(key, vector_ref, payload)
        };
        put_result?;
        if let Err(error) =
            block_on_io(engine.put_vector_ref(db, table, &directory_key, vector_ref))
        {
            let current = Self::read_ref(engine, db, table, &directory_key)
                .ok()
                .flatten();
            if current == Some(vector_ref) {
                // The B+Tree commit succeeded even if WAL/root publication
                // reported an error. Keep the canonical body and ref aligned.
                self.sync_epoch(engine.commit_epoch().get());
                return Ok(vector_ref);
            }
            if let Some(index) = self.scopes.get_mut(&ScopeKey {
                db: db.into(),
                table: table.into(),
                scope: scope.into(),
            }) {
                match (old_ref, old_location, current) {
                    (Some(old), Some(location), Some(_)) => {
                        index.restore_location(old.vector_id, location)?;
                    }
                    _ => index.forget_key(vector_ref.vector_id),
                }
            }
            return Err(IndexError::Storage(error.to_string()));
        }
        self.sync_epoch(engine.commit_epoch().get());
        Ok(vector_ref)
    }

    /// Reads a canonical vector body by user key.
    pub fn get(
        &self,
        engine: &mut StorageEngine,
        db: &str,
        table: &str,
        scope: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, IndexError> {
        let directory_key = Self::directory_key(scope, key);
        let Some(vector_ref) = Self::read_ref(engine, db, table, &directory_key)? else {
            return Ok(None);
        };
        let index = self.scopes.get(&ScopeKey {
            db: db.into(),
            table: table.into(),
            scope: scope.into(),
        });
        let Some(index) = index else {
            return Err(IndexError::NotFound(
                vector_ref.vector_id,
                vector_ref.generation,
            ));
        };
        index.get(vector_ref)
    }

    /// Deletes both the B+Tree ref and the arena tombstone.
    pub fn delete(
        &mut self,
        engine: &mut StorageEngine,
        db: &str,
        table: &str,
        scope: &str,
        key: &[u8],
    ) -> Result<bool, IndexError> {
        let directory_key = Self::directory_key(scope, key);
        let Some(vector_ref) = Self::read_ref(engine, db, table, &directory_key)? else {
            return Ok(false);
        };
        // Remove the directory ref first. A crash before the arena tombstone
        // leaves only an unreachable orphan, never a ref to a deleted body.
        let existed = match block_on_io(engine.delete_vector_ref(db, table, &directory_key)) {
            Ok(existed) => existed,
            Err(error) => match Self::read_ref(engine, db, table, &directory_key) {
                Ok(None) => true,
                Ok(Some(_)) => return Err(IndexError::Storage(error.to_string())),
                Err(read_error) => {
                    return Err(IndexError::Storage(format!(
                        "{error}; directory verification failed: {read_error}"
                    )));
                }
            },
        };
        if !existed {
            return Ok(false);
        }
        if let Some(index) = self.scopes.get_mut(&ScopeKey {
            db: db.into(),
            table: table.into(),
            scope: scope.into(),
        }) && let Err(error) = index.delete(vector_ref)
        {
            let restore = block_on_io(engine.put_vector_ref(db, table, &directory_key, vector_ref));
            return Err(match restore {
                Ok(()) => error,
                Err(restore_error) => IndexError::Storage(format!(
                    "{error}; directory restore failed: {restore_error}"
                )),
            });
        }
        self.sync_epoch(engine.commit_epoch().get());
        Ok(existed)
    }

    /// Searches one scope, retrying once if its epoch watermark changes.
    pub fn search(
        &self,
        engine: &StorageEngine,
        db: &str,
        table: &str,
        request: &IndexSearchRequest,
    ) -> Result<Vec<crate::vector_index::Candidate>, IndexError> {
        self.sync_epoch(engine.commit_epoch().get());
        let Some(index) = self.scopes.get(&ScopeKey {
            db: db.into(),
            table: table.into(),
            scope: request.scope.clone(),
        }) else {
            return Ok(Vec::new());
        };
        index.search_stable(request)
    }

    /// Creates an owned search future for the shard scheduler. The returned
    /// future does not borrow the manager or engine, so NVMe waits can yield
    /// without blocking the shard loop.
    pub fn search_future(
        &self,
        engine: &StorageEngine,
        db: &str,
        table: &str,
        request: &IndexSearchRequest,
    ) -> impl std::future::Future<Output = Result<Vec<crate::vector_index::Candidate>, IndexError>>
    + 'static {
        self.sync_epoch(engine.commit_epoch().get());
        let index = self
            .scopes
            .get(&ScopeKey {
                db: db.into(),
                table: table.into(),
                scope: request.scope.clone(),
            })
            .cloned();
        let request = request.clone();
        async move {
            let Some(index) = index else {
                return Ok(Vec::new());
            };
            index.search_stable_async(&request).await
        }
    }

    /// Releases every arena belonging to a dropped table.
    pub fn drop_table(&mut self, db: &str, table: &str) {
        let directories: Vec<std::path::PathBuf> = self
            .scopes
            .iter()
            .filter(|(key, _)| key.db == db && key.table == table)
            .map(|(_, index)| index.arena().directory().to_path_buf())
            .collect();
        for directory in directories {
            let _ = std::fs::remove_dir_all(directory);
        }
        self.scopes
            .retain(|key, _| key.db != db || key.table != table);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    fn scope_index(
        &mut self,
        db: &str,
        table: &str,
        scope: &str,
        dim: u32,
    ) -> Result<&mut FlatIndex, IndexError> {
        let key = ScopeKey {
            db: db.into(),
            table: table.into(),
            scope: scope.into(),
        };
        if !self.scopes.contains_key(&key) {
            let arena_scope = Self::arena_scope(db, table, scope);
            let index = FlatIndex::open_with_arena_scope_and_cache(
                scope,
                &arena_scope,
                dim,
                &self.root,
                self.wal_mode,
                Arc::clone(&self.backend),
                Arc::clone(&self.epoch),
                self.cache.clone(),
            )?;
            self.scopes.insert(key.clone(), index);
        }
        Ok(self.scopes.get_mut(&key).expect("scope inserted above"))
    }

    fn arena_scope(db: &str, table: &str, scope: &str) -> String {
        format!("{}:{}:{}:{}:{}", db.len(), db, table.len(), table, scope)
    }

    fn allocate_vector_id(&mut self) -> Result<VectorId, IndexError> {
        let vector_id = self.next_vector_id;
        self.next_vector_id = self
            .next_vector_id
            .checked_add(1)
            .ok_or_else(|| IndexError::Arena("vector id overflow".into()))?;
        Ok(vector_id)
    }

    fn read_ref(
        engine: &mut StorageEngine,
        db: &str,
        table: &str,
        directory_key: &[u8],
    ) -> Result<Option<VectorRef>, IndexError> {
        match block_on_io(engine.get_vector_ref(db, table, directory_key)) {
            Ok(found) => Ok(found),
            Err(error) => Err(IndexError::Storage(error.to_string())),
        }
    }

    fn sync_epoch(&self, epoch: u64) {
        let _ = self.epoch.fetch_max(epoch, Ordering::AcqRel);
    }

    pub(crate) fn directory_key(scope: &str, key: &[u8]) -> Vec<u8> {
        let mut out =
            Vec::with_capacity(VECTOR_DIRECTORY_PREFIX.len() + scope.len() + 1 + key.len());
        out.extend_from_slice(VECTOR_DIRECTORY_PREFIX);
        out.extend_from_slice(scope.as_bytes());
        out.push(b':');
        out.extend_from_slice(key);
        out
    }
}
