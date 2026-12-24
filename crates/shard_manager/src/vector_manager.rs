//! Per-shard vector table facade.
//!
//! The canonical single-layer vector table now lives in `StorageEngine`.
//! This manager validates request schema/errors and builds owned search
//! futures over `VectorTableSnapshot` without borrowing the engine.

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use storage::registry::RegistryError;
use storage::vector_cache::{HostVectorCache, VectorBudget};
use storage::wal::WalMode;
use storage::{StorageEngine, vector, vector_table::VectorIndexType};

use crate::manager::block_on_io;
use crate::vector_index::{
    CpuComputeBackend, IndexError, IndexMetadata, IndexSearchRequest, VectorRef,
};
use crate::vector_table_index::search_snapshot;

const FLAT_ALGORITHM: &str = "flat";
const FLAT_INDEX_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ScopeKey {
    db: String,
    table: String,
    scope: String,
}

/// Owns per-shard vector metadata/search helpers.
pub struct VectorIndexManager {
    backend: Arc<dyn crate::vector_index::ComputeBackend>,
    epoch: Arc<AtomicU64>,
    cache: HostVectorCache,
    metadata: HashMap<ScopeKey, IndexMetadata>,
}

impl VectorIndexManager {
    /// Compatibility constructor; WAL/root ownership lives in StorageEngine.
    pub fn new(_root: PathBuf, _wal_mode: WalMode) -> Self {
        Self::with_backend(_root, _wal_mode, Arc::new(CpuComputeBackend))
    }

    pub fn with_backend(
        _root: PathBuf,
        _wal_mode: WalMode,
        backend: Arc<dyn crate::vector_index::ComputeBackend>,
    ) -> Self {
        Self::with_backend_and_epoch(_root, _wal_mode, backend, Arc::new(AtomicU64::new(0)))
    }

    pub fn with_backend_and_epoch(
        _root: PathBuf,
        _wal_mode: WalMode,
        backend: Arc<dyn crate::vector_index::ComputeBackend>,
        epoch: Arc<AtomicU64>,
    ) -> Self {
        Self {
            backend,
            epoch,
            cache: HostVectorCache::with_budget(VectorBudget::default()),
            metadata: HashMap::new(),
        }
    }

    pub fn epoch_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.epoch)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    pub fn sync_epoch(&self, epoch: u64) {
        let _ = self.epoch.fetch_max(epoch, Ordering::AcqRel);
    }

    pub fn scope_count(&self) -> usize {
        self.metadata.len()
    }

    pub fn cache_stats(&self) -> storage::vector_cache::VectorCacheStats {
        self.cache.stats()
    }

    /// Train (or retrain) a static IVF index over the table's live vectors.
    pub fn train_ivf(
        &mut self,
        engine: &mut StorageEngine,
        db: &str,
        table: &str,
        nlist: u32,
        nprobe: u32,
    ) -> Result<storage::IvfTrainSummary, IndexError> {
        let summary = block_on_io(engine.train_vector_ivf(db, table, nlist, nprobe))
            .map_err(storage_error)?;
        self.epoch.fetch_add(1, Ordering::AcqRel);
        Ok(summary)
    }

    /// Perform a real idle-time vector checkpoint against the shared storage
    /// engine and release obsolete WAL segments. Returns true when work ran.
    pub fn checkpoint_with_engine(
        &mut self,
        engine: &mut StorageEngine,
    ) -> Result<bool, IndexError> {
        block_on_io(engine.checkpoint_vector_tables()).map_err(storage_error)
    }

    pub fn compact(&mut self, engine: &mut StorageEngine) -> Result<(), IndexError> {
        block_on_io(engine.compact_vector_tables(20)).map_err(storage_error)?;
        self.epoch.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    pub fn rebuild(&mut self, engine: &mut StorageEngine) -> Result<(), IndexError> {
        block_on_io(engine.load_all_vector_tables()).map_err(storage_error)?;
        self.metadata.clear();
        self.sync_epoch(engine.commit_epoch().get());
        Ok(())
    }

    pub fn metadata(&self, db: &str, table: &str, scope: &str) -> Option<IndexMetadata> {
        self.metadata
            .get(&ScopeKey {
                db: db.into(),
                table: table.into(),
                scope: scope.into(),
            })
            .cloned()
    }

    /// Validates and stores a canonical vector body in the single-layer table.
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
        if decoded.meta.dim == 0 {
            return Err(IndexError::InvalidQuery(
                "vector dimension must be greater than zero".into(),
            ));
        }
        if decoded.values().any(|value| !value.is_finite()) {
            return Err(IndexError::NonFiniteInput);
        }
        let metric = decoded
            .meta
            .metric
            .ok_or_else(|| IndexError::SchemaMismatch("vector metric is required".into()))?;

        block_on_io(engine.ensure_vector_table_loaded(db, table, VectorIndexType::Flat))
            .map_err(storage_error)?;
        if let Some(meta) = engine.vector_table_meta(db, table)
            && meta.dim != 0
        {
            if meta.dim != decoded.meta.dim {
                return Err(IndexError::DimensionMismatch {
                    expected: meta.dim as usize,
                    actual: decoded.meta.dim as usize,
                });
            }
            if let Some(expected) = meta.metric
                && expected != metric
            {
                return Err(IndexError::MetricMismatch {
                    expected,
                    actual: metric,
                });
            }
        }

        let full_key = Self::directory_key(scope, key);
        let reference = block_on_io(engine.vector_table_put(db, table, &full_key, payload))
            .map_err(storage_error)?;
        self.epoch.fetch_add(1, Ordering::AcqRel);
        self.record_metadata(db, table, scope, engine);
        Ok(reference)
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
        let full_key = Self::directory_key(scope, key);
        block_on_io(engine.vector_table_get(db, table, &full_key)).map_err(storage_error)
    }

    /// Deletes one vector key using a persistent tombstone.
    pub fn delete(
        &mut self,
        engine: &mut StorageEngine,
        db: &str,
        table: &str,
        scope: &str,
        key: &[u8],
    ) -> Result<bool, IndexError> {
        let full_key = Self::directory_key(scope, key);
        let deleted = block_on_io(engine.vector_table_delete(db, table, &full_key))
            .map_err(storage_error)?
            .is_some();
        if deleted {
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
        Ok(deleted)
    }

    /// Searches one scope synchronously with a stable-epoch retry.
    pub fn search(
        &self,
        engine: &mut StorageEngine,
        db: &str,
        table: &str,
        request: &IndexSearchRequest,
    ) -> Result<Vec<crate::vector_index::Candidate>, IndexError> {
        self.sync_epoch(engine.commit_epoch().get());
        let prefix = format!("vec:{}:", request.scope).into_bytes();
        let mut attempt = 0u8;
        loop {
            let start_epoch = self.epoch();
            let snapshot = block_on_io(engine.vector_table_snapshot(db, table, &prefix))
                .map_err(storage_error)?;
            let result = match snapshot {
                Some(snapshot) => block_on_io(search_snapshot(
                    &snapshot,
                    request,
                    Arc::clone(&self.backend),
                    self.cache.clone(),
                ))?,
                None => Vec::new(),
            };
            let end_epoch = self.epoch();
            if start_epoch == end_epoch {
                return Ok(result);
            }
            attempt += 1;
            if attempt == 2 {
                return Err(IndexError::Stale {
                    start_epoch,
                    end_epoch,
                });
            }
        }
    }

    /// Creates an owned async search future for the shard scheduler.
    pub fn search_future(
        &self,
        engine: &mut StorageEngine,
        db: &str,
        table: &str,
        request: &IndexSearchRequest,
    ) -> impl Future<Output = Result<Vec<crate::vector_index::Candidate>, IndexError>> + 'static
    {
        self.sync_epoch(engine.commit_epoch().get());
        let prefix = format!("vec:{}:", request.scope).into_bytes();
        let start_epoch = self.epoch();
        let snapshot_result = block_on_io(engine.vector_table_snapshot(db, table, &prefix));
        let request = request.clone();
        let backend = Arc::clone(&self.backend);
        let cache = self.cache.clone();
        let epoch = Arc::clone(&self.epoch);
        async move {
            let snapshot = snapshot_result.map_err(storage_error)?;
            let Some(snapshot) = snapshot else {
                let end_epoch = epoch.load(Ordering::Acquire);
                if start_epoch != end_epoch {
                    return Err(IndexError::Stale {
                        start_epoch,
                        end_epoch,
                    });
                }
                return Ok(Vec::new());
            };
            let result = search_snapshot(&snapshot, &request, backend, cache).await?;
            let end_epoch = epoch.load(Ordering::Acquire);
            if start_epoch != end_epoch {
                return Err(IndexError::Stale {
                    start_epoch,
                    end_epoch,
                });
            }
            Ok(result)
        }
    }

    /// Removes in-memory scope metadata for a dropped table.
    pub fn drop_table(&mut self, db: &str, table: &str) {
        self.metadata
            .retain(|key, _| key.db != db || key.table != table);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    fn record_metadata(&mut self, db: &str, table: &str, scope: &str, engine: &StorageEngine) {
        let algorithm = engine
            .vector_table_meta(db, table)
            .map(|meta| meta.index_type.as_str())
            .unwrap_or(FLAT_ALGORITHM)
            .to_owned();
        self.metadata.insert(
            ScopeKey {
                db: db.into(),
                table: table.into(),
                scope: scope.into(),
            },
            IndexMetadata {
                scope: scope.into(),
                algorithm,
                indexed_epoch: self.epoch(),
                version: FLAT_INDEX_VERSION,
            },
        );
    }

    fn directory_key(scope: &str, key: &[u8]) -> Vec<u8> {
        let mut full = Vec::with_capacity(4 + scope.len() + 1 + key.len());
        full.extend_from_slice(b"vec:");
        full.extend_from_slice(scope.as_bytes());
        full.push(b':');
        full.extend_from_slice(key);
        full
    }
}

fn storage_error(error: RegistryError) -> IndexError {
    IndexError::Storage(error.to_string())
}
