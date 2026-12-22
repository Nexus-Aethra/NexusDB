//! Canonical vector index primitives.
//!
//! `FlatIndex` reads the packed pages owned by `storage::VectorArena`
//! directly. Vector bodies never pass through the ordinary TAG_VEC/segment
//! value path; the B+Tree directory in `vector_manager` stores only refs.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use storage::vector::{self, DTYPE_F32, LAYOUT_ID_CODE, VectorDtype, VectorMetric};
use storage::vector_arena::{VectorArena, VectorArenaError};
use storage::wal::WalMode;

pub use storage::vector::{ArenaLocation, VectorId, VectorRef};

static NEXT_CACHE_NAMESPACE: AtomicU64 = AtomicU64::new(1);

/// Version of the flat index implementation.
pub const FLAT_INDEX_VERSION: u32 = 1;

/// Human-readable algorithm name stored in `IndexMetadata`.
pub const FLAT_ALGORITHM: &str = "flat";

/// Encodes the fixed 16B B+Tree directory value.
pub fn encode_vector_ref(vector_ref: VectorRef) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&vector_ref.vector_id.to_le_bytes());
    out[8..].copy_from_slice(&vector_ref.generation.to_le_bytes());
    out
}

/// Decodes a fixed 16B B+Tree directory value.
pub fn decode_vector_ref(bytes: &[u8]) -> Result<VectorRef, IndexError> {
    if bytes.len() != 16 {
        return Err(IndexError::InvalidVectorRef {
            actual: bytes.len(),
        });
    }
    Ok(VectorRef {
        vector_id: u64::from_le_bytes(bytes[..8].try_into().expect("8B vector id")),
        generation: u64::from_le_bytes(bytes[8..].try_into().expect("8B generation")),
    })
}

/// One search hit, including the backend distance/score.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub vector_id: VectorId,
    pub generation: u64,
    pub key: Vec<u8>,
    pub distance: f32,
    /// Client-facing score: L2 distance, positive dot product, or cosine similarity.
    pub score: f32,
}

/// Metadata describing one scope index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexMetadata {
    pub scope: String,
    pub algorithm: String,
    pub indexed_epoch: u64,
    pub version: u32,
}

/// A single-query exact search request.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexSearchRequest {
    pub scope: String,
    pub query: Vec<f32>,
    pub metric: VectorMetric,
    pub k: usize,
}

impl IndexSearchRequest {
    pub fn new(scope: String, query: Vec<f32>, metric: VectorMetric, k: usize) -> Self {
        Self {
            scope,
            query,
            metric,
            k,
        }
    }
}

/// Errors returned by index and arena operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    #[error("invalid vector codec: {0}")]
    InvalidCodec(String),
    #[error("invalid vector ref: expected 16 bytes, got {actual}")]
    InvalidVectorRef { actual: usize },
    #[error("vector dimension mismatch: expected {expected}, got {actual}")]
    DimensionMismatch { expected: usize, actual: usize },
    #[error("vector schema mismatch: {0}")]
    SchemaMismatch(String),
    #[error("vector metric mismatch: expected {expected:?}, got {actual:?}")]
    MetricMismatch {
        expected: VectorMetric,
        actual: VectorMetric,
    },
    #[error("invalid vector query: {0}")]
    InvalidQuery(String),
    #[error("vector contains a non-finite value")]
    NonFiniteInput,
    #[error("compute backend produced a non-finite distance")]
    NonFiniteDistance,
    #[error("cosine distance is undefined for a zero-norm vector")]
    ZeroNormCosine,
    #[error("invalid compute request: {0}")]
    InvalidComputeRequest(String),
    #[error("vector not found: id={0} generation={1}")]
    NotFound(VectorId, u64),
    #[error("vector arena is inconsistent: {0}")]
    Arena(String),
    #[error("stale index epoch: start={start_epoch}, end={end_epoch}")]
    Stale { start_epoch: u64, end_epoch: u64 },
    #[error("storage error: {0}")]
    Storage(String),
}

/// A scored candidate index returned by a compute backend.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TopKMatch {
    pub candidate_index: usize,
    pub distance: f32,
}

/// Storage-independent distance/Top-K contract.
///
/// The default Top-K implementation uses `distance`, so a hardware backend
/// only needs to provide its distance kernel (and may override Top-K for a
/// fused implementation).
pub trait ComputeBackend: Send + Sync {
    fn distance(
        &self,
        left: &[f32],
        right: &[f32],
        metric: VectorMetric,
    ) -> Result<f32, IndexError>;

    fn top_k(
        &self,
        query: &[f32],
        candidates: &[f32],
        dim: usize,
        k: usize,
        metric: VectorMetric,
    ) -> Result<Vec<TopKMatch>, IndexError> {
        if dim == 0 {
            return Err(IndexError::InvalidComputeRequest("dim is zero".into()));
        }
        if query.len() != dim {
            return Err(IndexError::InvalidComputeRequest(format!(
                "query length {} does not match dim {dim}",
                query.len()
            )));
        }
        if !candidates.len().is_multiple_of(dim) {
            return Err(IndexError::InvalidComputeRequest(format!(
                "candidate length {} is not a multiple of dim {dim}",
                candidates.len()
            )));
        }
        let candidate_count = candidates.len() / dim;
        let limit = k.min(candidate_count);
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut matches = Vec::with_capacity(candidate_count);
        for candidate_index in 0..candidate_count {
            let start = candidate_index * dim;
            let candidate = &candidates[start..start + dim];
            let distance = self.distance(query, candidate, metric)?;
            if !distance.is_finite() {
                return Err(IndexError::NonFiniteDistance);
            }
            matches.push(TopKMatch {
                candidate_index,
                distance,
            });
        }
        matches.sort_by(|left, right| {
            left.distance
                .partial_cmp(&right.distance)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| left.candidate_index.cmp(&right.candidate_index))
        });
        matches.truncate(limit);
        Ok(matches)
    }
}

/// Built-in scalar CPU reference backend.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CpuComputeBackend;

impl CpuComputeBackend {
    pub const fn new() -> Self {
        Self
    }
}

impl ComputeBackend for CpuComputeBackend {
    fn distance(
        &self,
        left: &[f32],
        right: &[f32],
        metric: VectorMetric,
    ) -> Result<f32, IndexError> {
        if left.len() != right.len() {
            return Err(IndexError::InvalidComputeRequest(format!(
                "vector lengths differ: {} != {}",
                left.len(),
                right.len()
            )));
        }
        if left.iter().chain(right).any(|value| !value.is_finite()) {
            return Err(IndexError::NonFiniteInput);
        }

        let value = match metric {
            VectorMetric::L2 => {
                let mut squared = 0.0_f32;
                for (&left, &right) in left.iter().zip(right) {
                    let delta = left - right;
                    squared += delta * delta;
                }
                squared.sqrt()
            }
            VectorMetric::InnerProduct => {
                let mut dot = 0.0_f32;
                for (&left, &right) in left.iter().zip(right) {
                    dot += left * right;
                }
                -dot
            }
            VectorMetric::Cosine => {
                let mut dot = 0.0_f32;
                let mut left_squared = 0.0_f32;
                let mut right_squared = 0.0_f32;
                for (&left, &right) in left.iter().zip(right) {
                    dot += left * right;
                    left_squared += left * left;
                    right_squared += right * right;
                }
                let denominator = left_squared.sqrt() * right_squared.sqrt();
                if denominator == 0.0 {
                    return Err(IndexError::ZeroNormCosine);
                }
                let similarity = (dot / denominator).clamp(-1.0, 1.0);
                1.0 - similarity
            }
        };
        if value.is_finite() {
            Ok(value)
        } else {
            Err(IndexError::NonFiniteDistance)
        }
    }
}

/// Stable index contract used by callers that do not need arena mutation.
pub trait VectorIndex {
    fn search(&self, request: &IndexSearchRequest) -> Result<Vec<Candidate>, IndexError>;
    fn metadata(&self) -> IndexMetadata;
}

#[derive(Clone)]
pub(crate) struct SharedVectorArena {
    inner: Arc<Mutex<VectorArena>>,
    cache_namespace: u64,
}

impl SharedVectorArena {
    fn new(arena: VectorArena) -> Self {
        Self {
            inner: Arc::new(Mutex::new(arena)),
            cache_namespace: NEXT_CACHE_NAMESPACE.fetch_add(1, Ordering::Relaxed),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VectorArena> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn key(&self) -> storage::vector::ArenaKey {
        self.lock().key().clone()
    }

    pub(crate) fn locate(&self, vector_id: VectorId) -> Result<ArenaLocation, VectorArenaError> {
        self.lock().locate(vector_id)
    }

    pub(crate) fn directory(&self) -> std::path::PathBuf {
        self.lock().directory().to_path_buf()
    }

    pub(crate) fn manifest(&self) -> storage::vector_manifest::ArenaManifest {
        self.lock().manifest().clone()
    }

    pub(crate) fn len(&self) -> usize {
        self.lock().len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    pub(crate) fn schema_metric(&self) -> Result<Option<VectorMetric>, VectorArenaError> {
        self.lock().schema_metric()
    }

    pub(crate) fn set_schema_metric(&self, metric: VectorMetric) -> Result<(), VectorArenaError> {
        self.lock().set_schema_metric(metric)
    }

    pub(crate) fn put(
        &self,
        vector_id: VectorId,
        generation: u64,
        meta: &storage::vector::VectorMeta,
        values: &[f32],
    ) -> Result<ArenaLocation, VectorArenaError> {
        self.lock().put(vector_id, generation, meta, values)
    }

    pub(crate) fn get_from_extent(
        &self,
        location: &ArenaLocation,
        extent: &[u8],
    ) -> Result<storage::vector::OwnedVector, VectorArenaError> {
        self.lock().get_from_extent(location, extent)
    }

    pub(crate) fn delete(
        &self,
        vector_id: VectorId,
        generation: u64,
    ) -> Result<(), VectorArenaError> {
        self.lock().delete(vector_id, generation)
    }

    pub(crate) fn restore_location(
        &self,
        vector_id: VectorId,
        location: ArenaLocation,
    ) -> Result<(), VectorArenaError> {
        self.lock().restore_location(vector_id, location)
    }

    pub(crate) fn checkpoint_wal(&self) -> Result<(), VectorArenaError> {
        self.lock().checkpoint_wal()
    }

    pub(crate) fn sync_wal(&self) -> Result<(), VectorArenaError> {
        self.lock().sync_wal()
    }

    pub(crate) fn flush(&self) -> Result<(), VectorArenaError> {
        self.lock().flush()
    }

    pub(crate) fn compact(&self) -> Result<(), VectorArenaError> {
        self.lock().compact()
    }

    pub(crate) fn should_compact(&self) -> bool {
        self.lock().should_compact()
    }
}

impl storage::vector_tier::VectorDirectory for SharedVectorArena {
    fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, storage::vector_cache::TierError> {
        let location = SharedVectorArena::locate(self, vector.vector_id)
            .map_err(|error| storage::vector_cache::TierError::Directory(error.to_string()))?;
        if location.generation != vector.generation {
            return Err(storage::vector_cache::TierError::StaleGeneration {
                chunk: location.extent_id,
                expected: location.generation,
                actual: vector.generation,
            });
        }
        Ok(location)
    }

    fn epoch(&self, _vector: VectorRef) -> Option<storage::vector_cache::CommitEpoch> {
        Some(self.lock().epoch())
    }

    fn extent_len(&self, extent_id: storage::vector::ExtentId) -> Option<u64> {
        self.lock()
            .manifest()
            .extents
            .get(&extent_id)
            .map(|extent| extent.len)
    }

    fn cache_namespace(&self) -> u64 {
        self.cache_namespace
    }
}

impl storage::vector_tier::VectorArenaReader for SharedVectorArena {
    fn read_extent_sync(
        &self,
        extent_id: storage::vector::ExtentId,
        offset: u64,
        len: usize,
    ) -> std::io::Result<Vec<u8>> {
        <VectorArena as storage::vector_tier::VectorArenaReader>::read_extent_sync(
            &self.lock(),
            extent_id,
            offset,
            len,
        )
    }
}

fn tier_error(error: storage::vector_cache::TierError) -> IndexError {
    IndexError::Arena(error.to_string())
}

/// Exact flat index over one scope's canonical packed arena.
#[derive(Clone)]
pub struct FlatIndex {
    scope: String,
    arena: SharedVectorArena,
    store: storage::vector_tier::ShardVectorStore<SharedVectorArena, SharedVectorArena>,
    keys: Arc<Mutex<HashMap<VectorId, Vec<u8>>>>,
    backend: Arc<dyn ComputeBackend>,
    epoch: Arc<AtomicU64>,
}

impl FlatIndex {
    pub fn open(
        scope: &str,
        dim: u32,
        root: &Path,
        wal_mode: WalMode,
        backend: Arc<dyn ComputeBackend>,
    ) -> Result<Self, IndexError> {
        Self::open_with_epoch(
            scope,
            dim,
            root,
            wal_mode,
            backend,
            Arc::new(AtomicU64::new(0)),
        )
    }

    /// Opens an arena while sharing the manager's epoch watermark.
    pub fn open_with_epoch(
        scope: &str,
        dim: u32,
        root: &Path,
        wal_mode: WalMode,
        backend: Arc<dyn ComputeBackend>,
        epoch: Arc<AtomicU64>,
    ) -> Result<Self, IndexError> {
        Self::open_with_arena_scope(scope, scope, dim, root, wal_mode, backend, epoch)
    }

    /// Opens an arena with a storage-internal scope namespace. `scope` remains
    /// the public search scope, while `arena_scope` isolates db/table state.
    pub fn open_with_arena_scope(
        scope: &str,
        arena_scope: &str,
        dim: u32,
        root: &Path,
        wal_mode: WalMode,
        backend: Arc<dyn ComputeBackend>,
        epoch: Arc<AtomicU64>,
    ) -> Result<Self, IndexError> {
        Self::open_with_arena_scope_and_cache(
            scope,
            arena_scope,
            dim,
            root,
            wal_mode,
            backend,
            epoch,
            storage::vector_cache::HostVectorCache::with_budget(
                storage::vector_cache::VectorBudget::default(),
            ),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_with_arena_scope_and_cache(
        scope: &str,
        arena_scope: &str,
        dim: u32,
        root: &Path,
        wal_mode: WalMode,
        backend: Arc<dyn ComputeBackend>,
        epoch: Arc<AtomicU64>,
        cache: storage::vector_cache::HostVectorCache,
    ) -> Result<Self, IndexError> {
        let arena = SharedVectorArena::new(
            VectorArena::open(
                root,
                storage::vector::ArenaKey {
                    scope: arena_scope.into(),
                    layout_id: LAYOUT_ID_CODE,
                    dim,
                    dtype: DTYPE_F32,
                },
                wal_mode,
            )
            .map_err(arena_error)?,
        );
        let store = storage::vector_tier::ShardVectorStore::new_with_cache(
            arena.clone(),
            Arc::new(arena.clone()),
            cache,
        );
        Ok(Self {
            scope: scope.into(),
            arena,
            store,
            keys: Arc::new(Mutex::new(HashMap::new())),
            backend,
            epoch,
        })
    }

    pub fn scope(&self) -> &str {
        &self.scope
    }

    pub(crate) fn arena(&self) -> &SharedVectorArena {
        &self.arena
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    pub fn sync_epoch(&self, epoch: u64) {
        let _ = self.epoch.fetch_max(epoch, Ordering::AcqRel);
    }

    /// Validates canonical codec, finite values, and the arena schema.
    pub fn validate_payload<'a>(
        &self,
        payload: &'a [u8],
    ) -> Result<storage::vector::VectorView<'a>, IndexError> {
        let view =
            vector::decode(payload).map_err(|error| IndexError::InvalidCodec(error.to_string()))?;
        if view.meta.dim != self.arena.key().dim {
            return Err(IndexError::DimensionMismatch {
                expected: self.arena.key().dim as usize,
                actual: view.meta.dim as usize,
            });
        }
        if view.meta.dtype != VectorDtype::F32 {
            return Err(IndexError::SchemaMismatch(format!(
                "arena accepts f32, got {:?}",
                view.meta.dtype
            )));
        }
        if view.values().any(|value| !value.is_finite()) {
            return Err(IndexError::NonFiniteInput);
        }
        let metric = view
            .meta
            .metric
            .ok_or_else(|| IndexError::SchemaMismatch("vector metric is required".into()))?;
        if let Some(existing) = self.arena.schema_metric().map_err(arena_error)?
            && existing != metric
        {
            return Err(IndexError::MetricMismatch {
                expected: existing,
                actual: metric,
            });
        }
        Ok(view)
    }

    pub fn put(
        &mut self,
        key: &[u8],
        vector_ref: VectorRef,
        payload: &[u8],
    ) -> Result<ArenaLocation, IndexError> {
        let view = self.validate_payload(payload)?;
        let metric = view
            .meta
            .metric
            .ok_or_else(|| IndexError::SchemaMismatch("vector metric is required".into()))?;
        self.arena.set_schema_metric(metric).map_err(arena_error)?;
        let meta = view.meta.clone();
        let values = view.to_vec();
        let location = self
            .arena
            .put(vector_ref.vector_id, vector_ref.generation, &meta, &values)
            .map_err(arena_error)?;
        self.keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(vector_ref.vector_id, key.to_vec());
        self.epoch.fetch_add(1, Ordering::AcqRel);
        Ok(location)
    }

    /// Restores a persisted key/ref mapping after reopening the arena.
    pub(crate) fn restore_key(
        &mut self,
        key: &[u8],
        vector_ref: VectorRef,
    ) -> Result<(), IndexError> {
        let location = self
            .arena
            .locate(vector_ref.vector_id)
            .map_err(arena_error)?;
        if location.generation != vector_ref.generation {
            return Err(IndexError::NotFound(
                vector_ref.vector_id,
                vector_ref.generation,
            ));
        }
        self.keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(vector_ref.vector_id, key.to_vec());
        Ok(())
    }

    pub(crate) fn forget_key(&mut self, vector_id: VectorId) {
        self.keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&vector_id);
    }

    pub(crate) fn prune_orphans(&mut self) -> Result<usize, IndexError> {
        let keys = self
            .keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let orphans: Vec<(VectorId, u64)> = self
            .arena
            .manifest()
            .vectors
            .iter()
            .filter(|(vector_id, _)| !keys.contains_key(vector_id))
            .map(|(&vector_id, location)| (vector_id, location.generation))
            .collect();
        for (vector_id, generation) in &orphans {
            self.arena
                .delete(*vector_id, *generation)
                .map_err(arena_error)?;
        }
        Ok(orphans.len())
    }

    pub(crate) fn restore_location(
        &mut self,
        vector_id: VectorId,
        location: ArenaLocation,
    ) -> Result<(), IndexError> {
        self.arena
            .restore_location(vector_id, location)
            .map_err(arena_error)
    }

    pub(crate) fn checkpoint_wal(&mut self) -> Result<(), IndexError> {
        self.arena.checkpoint_wal().map_err(arena_error)
    }

    pub(crate) fn sync_wal(&mut self) -> Result<(), IndexError> {
        self.arena.sync_wal().map_err(arena_error)
    }

    pub fn flush(&mut self) -> Result<(), IndexError> {
        self.arena.flush().map_err(arena_error)
    }

    pub fn compact(&mut self) -> Result<(), IndexError> {
        self.arena.compact().map_err(arena_error)
    }

    pub fn should_compact(&self) -> bool {
        self.arena.should_compact()
    }

    pub fn can_compact(&self) -> bool {
        if !self.should_compact() {
            return false;
        }
        for extent_id in self.arena.manifest().extents.keys() {
            let location = ArenaLocation {
                arena_id: 0,
                extent_id: *extent_id,
                offset: 0,
                slot: 0,
                len: 0,
                generation: 0,
                reserved: 0,
                crc32: 0,
            };
            let descriptor = self.store.chunk_descriptor(location, 0);
            if self.store.cache().is_pinned(descriptor.chunk_id()) {
                return false;
            }
        }
        true
    }

    pub fn cache_stats(&self) -> storage::vector_cache::VectorCacheStats {
        self.store.cache().stats()
    }

    pub fn get(&self, vector_ref: VectorRef) -> Result<Option<Vec<u8>>, IndexError> {
        let Some(owned) = self.read_owned(vector_ref)? else {
            return Ok(None);
        };
        let payload = vector::try_encode(&owned.meta, &owned.values)
            .map_err(|error| IndexError::InvalidCodec(error.to_string()))?;
        Ok(Some(payload))
    }

    fn read_owned(
        &self,
        vector_ref: VectorRef,
    ) -> Result<Option<storage::vector::OwnedVector>, IndexError> {
        crate::manager::block_on_io(self.read_owned_async(vector_ref))
    }

    async fn read_owned_async(
        &self,
        vector_ref: VectorRef,
    ) -> Result<Option<storage::vector::OwnedVector>, IndexError> {
        let location = match self.arena.locate(vector_ref.vector_id) {
            Ok(location) => location,
            Err(VectorArenaError::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(arena_error(error)),
        };
        if location.generation != vector_ref.generation {
            return Ok(None);
        }
        let located = self.store.locate(vector_ref).map_err(tier_error)?;
        let descriptor = self.store.chunk_descriptor(located, located.extent_id);
        let read = self.store.read(descriptor).map_err(tier_error)?;
        let handle = read.await.map_err(tier_error)?;
        let owned = self
            .arena
            .get_from_extent(&located, handle.as_slice())
            .map_err(arena_error)?;
        Ok(Some(owned))
    }

    pub fn delete(&mut self, vector_ref: VectorRef) -> Result<bool, IndexError> {
        let location = match self.arena.locate(vector_ref.vector_id) {
            Ok(location) => location,
            Err(VectorArenaError::NotFound { .. }) => return Ok(false),
            Err(error) => return Err(arena_error(error)),
        };
        if location.generation != vector_ref.generation {
            return Ok(false);
        }
        self.arena
            .delete(vector_ref.vector_id, vector_ref.generation)
            .map_err(arena_error)?;
        self.keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&vector_ref.vector_id);
        self.epoch.fetch_add(1, Ordering::AcqRel);
        Ok(true)
    }

    /// Runs a search and retries once when the shared epoch changes.
    pub fn search_stable(
        &self,
        request: &IndexSearchRequest,
    ) -> Result<Vec<Candidate>, IndexError> {
        crate::manager::block_on_io(self.search_stable_async(request))
    }

    /// Async search used by the shard scheduler. NVMe waits yield the shard.
    pub async fn search_stable_async(
        &self,
        request: &IndexSearchRequest,
    ) -> Result<Vec<Candidate>, IndexError> {
        let mut attempt = 0_u8;
        loop {
            let start_epoch = self.epoch();
            let result = self.search_async(request).await?;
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
}

impl VectorIndex for FlatIndex {
    fn search(&self, request: &IndexSearchRequest) -> Result<Vec<Candidate>, IndexError> {
        crate::manager::block_on_io(self.search_async(request))
    }

    fn metadata(&self) -> IndexMetadata {
        IndexMetadata {
            scope: self.scope.clone(),
            algorithm: FLAT_ALGORITHM.into(),
            indexed_epoch: self.epoch(),
            version: FLAT_INDEX_VERSION,
        }
    }
}

impl FlatIndex {
    async fn search_async(
        &self,
        request: &IndexSearchRequest,
    ) -> Result<Vec<Candidate>, IndexError> {
        if request.scope != self.scope {
            return Err(IndexError::SchemaMismatch(format!(
                "index scope {} does not match request scope {}",
                self.scope, request.scope
            )));
        }
        if let Some(existing) = self.arena.schema_metric().map_err(arena_error)?
            && existing != request.metric
        {
            return Err(IndexError::MetricMismatch {
                expected: existing,
                actual: request.metric,
            });
        }
        if request.k == 0 || self.arena.is_empty() {
            return Ok(Vec::new());
        }
        if request.query.is_empty() {
            return Err(IndexError::InvalidQuery("query is empty".into()));
        }

        let manifest = self.arena.manifest();
        let mut best: Vec<Candidate> = Vec::with_capacity(request.k.min(manifest.vectors.len()));
        for (&vector_id, location) in manifest.vectors.iter() {
            let Some(key) = self
                .keys
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&vector_id)
                .cloned()
            else {
                // Body-first publication may leave an unreachable orphan after
                // a crash. It is not part of the B+Tree directory or search.
                continue;
            };
            let vector_ref = VectorRef {
                vector_id,
                generation: location.generation,
            };
            let Some(owned) = self.read_owned_async(vector_ref).await? else {
                continue;
            };
            if owned.meta.dim as usize != request.query.len() {
                return Err(IndexError::DimensionMismatch {
                    expected: owned.meta.dim as usize,
                    actual: request.query.len(),
                });
            }
            let matched = self
                .backend
                .top_k(
                    &request.query,
                    &owned.values,
                    request.query.len(),
                    1,
                    request.metric,
                )?
                .into_iter()
                .next()
                .ok_or_else(|| {
                    IndexError::InvalidComputeRequest("backend returned no match".into())
                })?;
            let candidate = Candidate {
                vector_id,
                generation: location.generation,
                key,
                distance: matched.distance,
                score: match request.metric {
                    VectorMetric::L2 => matched.distance,
                    VectorMetric::InnerProduct => -matched.distance,
                    VectorMetric::Cosine => 1.0 - matched.distance,
                },
            };
            let position = best
                .iter()
                .position(|existing| {
                    candidate
                        .distance
                        .partial_cmp(&existing.distance)
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then_with(|| candidate.key.cmp(&existing.key))
                        == std::cmp::Ordering::Less
                })
                .unwrap_or(best.len());
            best.insert(position, candidate);
            if best.len() > request.k {
                best.pop();
            }
        }
        Ok(best)
    }
}

fn arena_error(error: VectorArenaError) -> IndexError {
    IndexError::Arena(error.to_string())
}
