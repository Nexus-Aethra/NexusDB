//! Packed canonical VectorArena.
//!
//! V1 stores f32 values in fixed-stride slots. Canonical vector metadata
//! headers live in a per-page descriptor area, so the value stride remains
//! max(64, dim * 4) rounded up to 64 bytes. Every page is immutable after
//! append; updates append delta pages and deletes persist tombstones until
//! compaction rewrites live slots into fresh extents.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::file_at::FileAt;
use crate::vector::{
    ArenaKey, ArenaLocation, DTYPE_F32, LAYOUT_ID_CODE, OwnedVector, VectorDtype, VectorError,
    VectorMeta, VectorMetric, VectorRef, decode, try_encode,
};
use crate::vector_arena_wal::{ArenaWal, ManifestDelta, WalError, WalRecord, wal_path};
use crate::vector_manifest::{
    ArenaManifest, ExtentEntry, ManifestError, decode_location, encode_location, manifest_path,
    slot_stride, validate_key_and_stride, validate_location_shape,
};
use crate::wal::{WalMode, crc32};

pub const EXTENT_SIZE: u64 = 4 * 1024 * 1024;
pub const PAGE_ALIGNMENT: u64 = 64;
pub const PAGE_HEADER_LEN: usize = 48;
pub const PAGE_SLOT_BASE: usize = 64;
pub const SLOT_DESCRIPTOR_LEN: usize = 32;

pub const PAGE_MAGIC: u32 = u32::from_le_bytes(*b"NXAP");
pub const PAGE_VERSION: u16 = 1;
pub const PAGE_TYPE_VECTOR: u16 = 1;
pub const PAGE_TYPE_DELTA: u16 = 2;
pub const PAGE_TYPE_TOMBSTONE: u16 = 3;

static NEXT_ARENA_INCARNATION: AtomicU64 = AtomicU64::new(1);

const INITIAL_PAYLOAD_PADDING: usize = PAGE_SLOT_BASE - PAGE_HEADER_LEN;

#[derive(Debug, thiserror::Error)]
pub enum VectorArenaError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Vector(#[from] VectorError),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Wal(#[from] WalError),
    #[error("invalid arena key: {0}")]
    InvalidKey(&'static str),
    #[error("arena dimension mismatch: expected {expected}, got {actual}")]
    DimensionMismatch { expected: u32, actual: u32 },
    #[error("unsupported arena dtype: {0}")]
    UnsupportedDtype(u8),
    #[error("unsupported arena layout: {0}")]
    UnsupportedLayout(u16),
    #[error("vector {vector_id} was not found")]
    NotFound { vector_id: u64 },
    #[error("stale generation for vector {vector_id}: current {current}, requested {requested}")]
    StaleGeneration {
        vector_id: u64,
        current: u64,
        requested: u64,
    },
    #[error("location for vector {vector_id} is stale or does not match the manifest")]
    StaleLocation { vector_id: u64 },
    #[error("invalid arena location: {0}")]
    InvalidLocation(String),
    #[error("{kind} checksum mismatch: stored {stored:#010x}, computed {computed:#010x}")]
    ChecksumMismatch {
        kind: &'static str,
        stored: u32,
        computed: u32,
    },
    #[error("corrupt arena data: {0}")]
    Corruption(String),
    #[error("canonical manifest is missing while arena data exists")]
    ManifestMissing,
    #[error("a single vector page does not fit in a 4 MiB extent")]
    ExtentTooSmall,
    #[error("arena epoch overflow")]
    EpochOverflow,
}

/// Canonical packed vector arena for one schema partition.
pub struct VectorArena {
    root: PathBuf,
    key: ArenaKey,
    arena_id: u64,
    manifest: ArenaManifest,
    wal: Option<ArenaWal>,
    wal_mode: WalMode,
    active_extent: Option<u64>,
    poisoned: bool,
    manifest_dirty: bool,
    compaction_dirty: bool,
    incarnation: u64,
}

impl VectorArena {
    /// Opens or recovers an arena. `dir` may be the database root; arena files
    /// are isolated under `vector_arena/<stable-key-hash>/`.
    pub fn open(dir: &Path, key: ArenaKey, wal_mode: WalMode) -> Result<Self, VectorArenaError> {
        Self::recover(dir, key, wal_mode)
    }

    /// Loads the manifest, replays newer WAL records, validates every live
    /// page/slot, removes orphan extents, and checkpoints the WAL.
    pub fn recover(dir: &Path, key: ArenaKey, wal_mode: WalMode) -> Result<Self, VectorArenaError> {
        let stride = validate_key(&key)?;
        let arena_id = arena_id_for_key(&key);
        let root = arena_root(dir, arena_id);
        fs::create_dir_all(&root)?;
        File::open(dir)?.sync_all()?;
        if let Some(parent) = root.parent() {
            File::open(parent)?.sync_all()?;
        }
        let manifest_file = manifest_path(&root);

        let manifest = if manifest_file.exists() {
            let loaded = ArenaManifest::load(&manifest_file)?;
            if loaded.key != key || loaded.arena_id != arena_id {
                return Err(VectorArenaError::Corruption(
                    "manifest key does not match requested arena key".into(),
                ));
            }
            loaded
        } else {
            if has_extent_files(&root)? || wal_path(&root).exists() {
                return Err(VectorArenaError::ManifestMissing);
            }
            let initial = ArenaManifest::new(key.clone(), arena_id, stride);
            initial.save(&manifest_file)?;
            initial
        };

        let wal_file = wal_path(&root);
        let wal = if wal_file.exists() || wal_mode != WalMode::Off {
            Some(ArenaWal::open(&wal_file, wal_mode)?)
        } else {
            None
        };

        let mut arena = Self {
            root,
            key,
            arena_id,
            manifest,
            wal,
            wal_mode,
            active_extent: None,
            poisoned: false,
            manifest_dirty: false,
            compaction_dirty: false,
            incarnation: NEXT_ARENA_INCARNATION.fetch_add(1, Ordering::Relaxed),
        };

        let records = if let Some(wal) = &arena.wal {
            ArenaWal::replay(wal.path())?
        } else {
            Vec::new()
        };
        let mut changed = false;
        for record in records {
            changed |= arena.apply_record(record)?;
        }
        if changed {
            arena.manifest.save(&manifest_file)?;
        }
        arena.active_extent = arena.manifest.extents.keys().next_back().copied();
        arena.validate_extents()?;
        arena.cleanup_orphan_extents()?;

        let mut live_by_extent: BTreeMap<u64, Vec<ArenaLocation>> = BTreeMap::new();
        for location in arena.manifest.vectors.values().copied() {
            live_by_extent
                .entry(location.extent_id)
                .or_default()
                .push(location);
        }
        for (extent_id, locations) in live_by_extent {
            let extent_len = arena
                .manifest
                .extents
                .get(&extent_id)
                .map(|extent| extent.len as usize)
                .ok_or_else(|| {
                    VectorArenaError::InvalidLocation("extent is not in manifest".into())
                })?;
            let mut extent = vec![0u8; extent_len];
            File::open(arena.extent_path(extent_id))?.read_exact_at(&mut extent, 0)?;
            for location in locations {
                arena.get_from_extent(&location, &extent)?;
            }
        }
        if let Some(wal) = &mut arena.wal
            && !wal.is_empty()
        {
            wal.truncate(0)?;
        }
        arena.compaction_dirty = arena.read_compaction_dirty()?;
        Ok(arena)
    }

    /// Appends a canonical vector and publishes its manifest delta.
    pub fn put(
        &mut self,
        vector_id: u64,
        generation: u64,
        meta: &VectorMeta,
        values: &[f32],
    ) -> Result<ArenaLocation, VectorArenaError> {
        self.ensure_usable()?;
        self.validate_meta(meta)?;
        if let Some(current) = self.manifest.vectors.get(&vector_id)
            && generation < current.generation
        {
            return Err(VectorArenaError::StaleGeneration {
                vector_id,
                current: current.generation,
                requested: generation,
            });
        }

        let encoded = try_encode(meta, values)?;
        let epoch = self.next_epoch()?;
        let page = build_page(
            self.arena_id,
            epoch,
            PAGE_TYPE_DELTA,
            self.manifest.stride,
            &[(vector_id, generation, meta, values)],
        )?;
        let page_len = u32::try_from(page.len())
            .map_err(|_| VectorArenaError::Corruption("page length exceeds u32".into()))?;

        let (extent_id, page_offset, previous_checksum) = self.reserve_page(page.len() as u64)?;
        let extent_path = self.extent_path(extent_id);
        let extent_file = OpenOptions::new().write(true).open(&extent_path)?;
        extent_file.write_all_at(&page, page_offset)?;
        extent_file.sync_data()?;

        let checksum = crc32_append(previous_checksum, &page);
        let used_len = page_offset + page.len() as u64;
        let location = make_location(
            self.arena_id,
            extent_id,
            page_offset + PAGE_SLOT_BASE as u64,
            0,
            values.len() as u32 * 4,
            generation,
        )?;

        if self.manifest.vectors.contains_key(&vector_id) {
            self.mark_compaction_dirty()?;
            self.compaction_dirty = true;
        }
        if self.wal_mode != WalMode::Off
            && let Some(wal) = &mut self.wal
        {
            wal.append(&WalRecord::Put {
                epoch,
                vector_id,
                generation,
                location,
                checksum: crc32(&encoded),
                page_len,
            })?;
        }
        self.manifest.epoch = epoch;
        self.manifest.extents.insert(
            extent_id,
            ExtentEntry {
                extent_id,
                len: used_len,
                checksum,
            },
        );
        self.manifest.vectors.insert(vector_id, location);
        self.manifest.tombstones.remove(&vector_id);
        if self.wal_mode == WalMode::Off || self.wal.is_none() {
            self.persist_manifest()?;
        } else {
            self.manifest_dirty = true;
        }
        self.active_extent = Some(extent_id);
        Ok(location)
    }

    /// Reads and validates a vector from its canonical location.
    pub fn get(&self, location: &ArenaLocation) -> Result<OwnedVector, VectorArenaError> {
        self.validate_location(location)?;
        let extent_len = self
            .manifest
            .extents
            .get(&location.extent_id)
            .ok_or_else(|| VectorArenaError::InvalidLocation("extent is not in manifest".into()))?
            .len as usize;
        let mut extent = vec![0u8; extent_len];
        File::open(self.extent_path(location.extent_id))?.read_exact_at(&mut extent, 0)?;
        self.get_from_extent(location, &extent)
    }

    /// Decodes a vector from an already-read canonical extent. This is the
    /// bounded-cache read path used by FlatIndex.
    pub fn get_from_extent(
        &self,
        location: &ArenaLocation,
        extent: &[u8],
    ) -> Result<OwnedVector, VectorArenaError> {
        self.validate_location(location)?;
        let page = self.decode_page_from_extent(location, extent)?;
        if page.epoch > self.manifest.epoch {
            return Err(VectorArenaError::Corruption(
                "page epoch is newer than the manifest".into(),
            ));
        }
        let stride = self.manifest.stride as usize;
        let slot_count = page.slot_count as usize;
        let slot = location.slot as usize;
        if slot >= slot_count {
            return Err(VectorArenaError::InvalidLocation(
                "slot index exceeds page slot_count".into(),
            ));
        }

        let descriptor_base = INITIAL_PAYLOAD_PADDING
            .checked_add(slot_count.checked_mul(stride).ok_or_else(|| {
                VectorArenaError::Corruption("slot table size overflows page".into())
            })?)
            .ok_or_else(|| VectorArenaError::Corruption("slot table size overflows page".into()))?;
        let descriptor_offset = descriptor_base
            .checked_add(slot * SLOT_DESCRIPTOR_LEN)
            .ok_or_else(|| {
                VectorArenaError::Corruption("descriptor offset overflows page".into())
            })?;
        let metadata_base = descriptor_base
            .checked_add(slot_count.checked_mul(SLOT_DESCRIPTOR_LEN).ok_or_else(|| {
                VectorArenaError::Corruption("descriptor table size overflows page".into())
            })?)
            .ok_or_else(|| {
                VectorArenaError::Corruption("descriptor table size overflows page".into())
            })?;
        let expected_payload_len = metadata_base;
        if page.payload.len() < expected_payload_len {
            return Err(VectorArenaError::Corruption(
                "page payload length does not match slot table".into(),
            ));
        }

        let vector_id = read_u64(&page.payload, descriptor_offset);
        let generation = read_u64(&page.payload, descriptor_offset + 8);
        let metadata_offset = read_u32(&page.payload, descriptor_offset + 16) as usize;
        let metadata_len = read_u32(&page.payload, descriptor_offset + 20) as usize;
        let metadata_crc = read_u32(&page.payload, descriptor_offset + 24);
        let slot_crc = read_u32(&page.payload, descriptor_offset + 28);
        if generation != location.generation {
            return Err(VectorArenaError::StaleLocation { vector_id });
        }

        let current = self
            .manifest
            .vectors
            .get(&vector_id)
            .copied()
            .ok_or(VectorArenaError::NotFound { vector_id })?;
        if current != *location {
            return Err(VectorArenaError::StaleLocation { vector_id });
        }

        let slot_offset = INITIAL_PAYLOAD_PADDING + slot * stride;
        let value_len = self.key.dim as usize * 4;
        if location.len as usize != value_len || slot_offset + value_len > descriptor_base {
            return Err(VectorArenaError::InvalidLocation(
                "location length does not match arena dimension".into(),
            ));
        }
        let value_bytes = &page.payload[slot_offset..slot_offset + value_len];
        if page.payload[slot_offset + value_len..slot_offset + stride]
            .iter()
            .any(|&byte| byte != 0)
        {
            return Err(VectorArenaError::Corruption(
                "slot padding must be zero".into(),
            ));
        }
        let computed_slot_crc = crc32(value_bytes);
        if computed_slot_crc != slot_crc {
            return Err(VectorArenaError::ChecksumMismatch {
                kind: "slot",
                stored: slot_crc,
                computed: computed_slot_crc,
            });
        }

        let metadata_start = metadata_base
            .checked_add(metadata_offset)
            .ok_or_else(|| VectorArenaError::Corruption("metadata offset overflows page".into()))?;
        let metadata_end = metadata_start
            .checked_add(metadata_len)
            .filter(|&end| end <= page.payload.len())
            .ok_or_else(|| VectorArenaError::Corruption("metadata length overruns page".into()))?;
        let metadata = &page.payload[metadata_start..metadata_end];
        let computed_metadata_crc = crc32(metadata);
        if computed_metadata_crc != metadata_crc {
            return Err(VectorArenaError::ChecksumMismatch {
                kind: "metadata",
                stored: metadata_crc,
                computed: computed_metadata_crc,
            });
        }

        let mut canonical = Vec::with_capacity(metadata.len() + value_bytes.len());
        canonical.extend_from_slice(metadata);
        canonical.extend_from_slice(value_bytes);
        let decoded = decode(&canonical)?;
        if decoded.meta.dim != self.key.dim || decoded.meta.dtype != VectorDtype::F32 {
            return Err(VectorArenaError::Corruption(
                "decoded vector schema does not match arena key".into(),
            ));
        }
        Ok(decoded.to_owned())
    }

    /// Persists a tombstone for the exact generation.
    pub fn delete(&mut self, vector_id: u64, generation: u64) -> Result<(), VectorArenaError> {
        self.ensure_usable()?;
        match self.manifest.vectors.get(&vector_id).copied() {
            Some(current) => {
                if current.generation != generation {
                    return Err(VectorArenaError::StaleGeneration {
                        vector_id,
                        current: current.generation,
                        requested: generation,
                    });
                }
            }
            None => {
                if self.manifest.tombstones.get(&vector_id) == Some(&generation) {
                    return Ok(());
                }
                return Err(VectorArenaError::NotFound { vector_id });
            }
        }

        let epoch = self.next_epoch()?;
        // Persist the maintenance marker before the delete WAL. A crash in
        // between may cause one harmless extra compaction, never a lost reclaim.
        self.mark_compaction_dirty()?;
        self.compaction_dirty = true;
        if self.wal_mode != WalMode::Off
            && let Some(wal) = &mut self.wal
        {
            wal.append(&WalRecord::Delete {
                epoch,
                vector_id,
                generation,
            })?;
        }
        self.manifest.epoch = epoch;
        self.manifest.vectors.remove(&vector_id);
        self.manifest.tombstones.insert(vector_id, generation);
        if self.wal_mode == WalMode::Off || self.wal.is_none() {
            self.persist_manifest()?;
        } else {
            self.manifest_dirty = true;
        }
        Ok(())
    }

    /// Syncs all canonical extents and checkpoints manifest + WAL.
    pub fn flush(&mut self) -> Result<(), VectorArenaError> {
        self.ensure_usable()?;
        if self.manifest_dirty {
            self.persist_manifest()?;
        }
        for &extent_id in self.manifest.extents.keys() {
            let file = File::open(self.extent_path(extent_id))?;
            file.sync_all()?;
        }
        if let Some(wal) = &mut self.wal {
            wal.sync()?;
        }
        if let Some(wal) = &mut self.wal
            && !wal.is_empty()
        {
            wal.truncate(0)?;
        }
        Ok(())
    }

    /// Rewrites all live slots into fresh extents and reclaims old files.
    pub fn compact(&mut self) -> Result<(), VectorArenaError> {
        self.ensure_usable()?;
        let live: Vec<(u64, u64, ArenaLocation)> = self
            .manifest
            .vectors
            .iter()
            .map(|(&vector_id, &location)| (vector_id, location.generation, location))
            .collect();
        let mut live = live.into_iter();
        let mut chunk: Vec<(u64, u64, OwnedVector)> = Vec::with_capacity(32);

        let epoch = self.next_epoch()?;
        let old_extents: Vec<u64> = self.manifest.extents.keys().copied().collect();
        let mut new_extents = BTreeMap::new();
        let mut new_vectors = BTreeMap::new();
        let mut next_extent_id = self.manifest.next_extent_id;
        let mut current: Option<(u64, File, u64, u32)> = None;
        let max_slots = max_slots_per_page(self.manifest.stride, u16::MAX as usize).min(32);

        loop {
            chunk.clear();
            for _ in 0..max_slots {
                let Some((vector_id, generation, location)) = live.next() else {
                    break;
                };
                chunk.push((vector_id, generation, self.get(&location)?));
            }
            if chunk.is_empty() {
                break;
            }
            let refs: Vec<(u64, u64, &VectorMeta, &[f32])> = chunk
                .iter()
                .map(|(vector_id, generation, owned)| {
                    (
                        *vector_id,
                        *generation,
                        &owned.meta,
                        owned.values.as_slice(),
                    )
                })
                .collect();
            let page = build_page(
                self.arena_id,
                epoch,
                PAGE_TYPE_VECTOR,
                self.manifest.stride,
                &refs,
            )?;
            let page_len = page.len() as u64;

            let needs_new = current
                .as_ref()
                .is_none_or(|(_, _, used, _)| *used + page_len > EXTENT_SIZE);
            if needs_new {
                if let Some((extent_id, file, used, checksum)) = current.take() {
                    file.sync_data()?;
                    new_extents.insert(
                        extent_id,
                        ExtentEntry {
                            extent_id,
                            len: used,
                            checksum,
                        },
                    );
                }
                let extent_id = next_extent_id;
                next_extent_id = next_extent_id
                    .checked_add(1)
                    .ok_or(VectorArenaError::EpochOverflow)?;
                let file = create_extent_file(&self.extent_path(extent_id))?;
                current = Some((extent_id, file, 0, 0));
            }

            let (extent_id, file, used, checksum) = current.as_mut().unwrap();
            file.write_all_at(&page, *used)?;
            *checksum = crc32_append(*checksum, &page);
            *used += page_len;
            let page_offset = *used - page_len;
            for (slot, (vector_id, generation, _)) in chunk.iter().enumerate() {
                let location = make_location(
                    self.arena_id,
                    *extent_id,
                    page_offset + PAGE_SLOT_BASE as u64 + slot as u64 * self.manifest.stride as u64,
                    slot as u32,
                    self.key.dim * 4,
                    *generation,
                )?;
                new_vectors.insert(*vector_id, location);
            }
        }
        if let Some((extent_id, file, used, checksum)) = current.take() {
            file.sync_data()?;
            new_extents.insert(
                extent_id,
                ExtentEntry {
                    extent_id,
                    len: used,
                    checksum,
                },
            );
        }

        let locations: Vec<(u64, ArenaLocation)> = new_vectors
            .iter()
            .map(|(&vector_id, &location)| (vector_id, location))
            .collect();
        let mut staged = self.manifest.clone();
        staged.epoch = epoch;
        staged.next_extent_id = next_extent_id;
        staged.extents = new_extents;
        staged.vectors = new_vectors;

        if self.wal_mode != WalMode::Off
            && let Some(wal) = &mut self.wal
        {
            wal.append(&WalRecord::Compaction {
                epoch,
                old_extents: old_extents.clone(),
                new_extents: staged.extents.values().copied().collect(),
                locations: locations.clone(),
            })?;
        }
        self.commit_manifest(staged, true)?;
        self.clear_compaction_dirty()?;
        self.compaction_dirty = false;
        self.active_extent = self.manifest.extents.keys().next_back().copied();

        for extent_id in old_extents {
            let _ = fs::remove_file(self.extent_path(extent_id));
        }
        Ok(())
    }

    pub fn locate(&self, vector_id: u64) -> Result<ArenaLocation, VectorArenaError> {
        self.manifest
            .vectors
            .get(&vector_id)
            .copied()
            .ok_or(VectorArenaError::NotFound { vector_id })
    }

    pub fn vector_ref(&self, vector_id: u64) -> Result<VectorRef, VectorArenaError> {
        Ok(VectorRef {
            vector_id,
            generation: self.locate(vector_id)?.generation,
        })
    }

    pub fn key(&self) -> &ArenaKey {
        &self.key
    }

    pub fn arena_id(&self) -> u64 {
        self.arena_id
    }

    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }

    pub fn epoch(&self) -> u64 {
        self.manifest.epoch
    }

    pub fn len(&self) -> usize {
        self.manifest.vectors.len()
    }

    pub fn is_empty(&self) -> bool {
        self.manifest.vectors.is_empty()
    }

    pub fn stride(&self) -> u32 {
        self.manifest.stride
    }

    pub fn manifest(&self) -> &ArenaManifest {
        &self.manifest
    }

    pub fn directory(&self) -> &Path {
        &self.root
    }

    /// Returns the persisted metric schema for this scope, if any.
    pub fn schema_metric(&self) -> Result<Option<VectorMetric>, VectorArenaError> {
        let path = self.root.join("metric");
        if !path.exists() {
            return Ok(None);
        }
        let bytes = fs::read(path)?;
        if bytes.len() != 1 {
            return Err(VectorArenaError::Corruption(
                "metric sidecar must contain one byte".into(),
            ));
        }
        match bytes[0] {
            1 => Ok(Some(VectorMetric::L2)),
            2 => Ok(Some(VectorMetric::InnerProduct)),
            3 => Ok(Some(VectorMetric::Cosine)),
            value => Err(VectorArenaError::Corruption(format!(
                "unknown metric sidecar value {value}"
            ))),
        }
    }

    /// Persists the scope metric schema exactly once.
    pub fn set_schema_metric(&mut self, metric: VectorMetric) -> Result<(), VectorArenaError> {
        if let Some(existing) = self.schema_metric()? {
            if existing != metric {
                return Err(VectorArenaError::Corruption(format!(
                    "scope metric mismatch: {existing:?} != {metric:?}"
                )));
            }
            return Ok(());
        }
        let byte = match metric {
            VectorMetric::L2 => 1,
            VectorMetric::InnerProduct => 2,
            VectorMetric::Cosine => 3,
        };
        let temporary = self.root.join("metric.tmp");
        let destination = self.root.join("metric");
        fs::write(&temporary, [byte])?;
        File::open(&temporary)?.sync_all()?;
        fs::rename(&temporary, &destination)?;
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }

    /// Restores a previous location after a failed directory publication.
    pub fn restore_location(
        &mut self,
        vector_id: u64,
        location: ArenaLocation,
    ) -> Result<(), VectorArenaError> {
        self.ensure_usable()?;
        self.validate_location(&location)?;
        let epoch = self.next_epoch()?;
        let mut staged = self.manifest.clone();
        staged.epoch = epoch;
        staged.vectors.insert(vector_id, location);
        staged.tombstones.remove(&vector_id);
        self.commit_manifest(staged, true)?;
        Ok(())
    }

    /// Syncs Periodic arena WAL records without rewriting the manifest.
    pub fn sync_wal(&mut self) -> Result<(), VectorArenaError> {
        self.ensure_usable()?;
        if let Some(wal) = &mut self.wal {
            wal.sync()?;
        }
        Ok(())
    }

    /// Checkpoints the arena WAL after its manifest is durable.
    pub fn checkpoint_wal(&mut self) -> Result<(), VectorArenaError> {
        self.ensure_usable()?;
        if self.manifest_dirty {
            self.persist_manifest()?;
        }
        if let Some(wal) = &mut self.wal
            && !wal.is_empty()
        {
            wal.truncate(0)?;
        }
        Ok(())
    }

    /// Reports whether compaction is likely to reclaim meaningful space.
    pub fn should_compact(&self) -> bool {
        self.compaction_dirty
    }

    pub fn manifest_path(&self) -> PathBuf {
        manifest_path(&self.root)
    }

    pub fn wal_path(&self) -> PathBuf {
        wal_path(&self.root)
    }

    pub fn extent_path(&self, extent_id: u64) -> PathBuf {
        self.root.join(format!("extent_{extent_id:016x}.bin"))
    }

    fn read_compaction_dirty(&self) -> Result<bool, VectorArenaError> {
        let path = self.root.join("compaction_dirty");
        if !path.exists() {
            return Ok(false);
        }
        let bytes = fs::read(path)?;
        if bytes.len() != 1 || bytes[0] > 1 {
            return Err(VectorArenaError::Corruption(
                "compaction dirty sidecar is invalid".into(),
            ));
        }
        Ok(bytes[0] == 1)
    }

    fn mark_compaction_dirty(&self) -> Result<(), VectorArenaError> {
        self.write_compaction_dirty(true)
    }

    fn clear_compaction_dirty(&self) -> Result<(), VectorArenaError> {
        self.write_compaction_dirty(false)
    }

    fn write_compaction_dirty(&self, dirty: bool) -> Result<(), VectorArenaError> {
        let temporary = self.root.join("compaction_dirty.tmp");
        let destination = self.root.join("compaction_dirty");
        fs::write(&temporary, [u8::from(dirty)])?;
        File::open(&temporary)?.sync_all()?;
        fs::rename(&temporary, &destination)?;
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }

    fn ensure_usable(&self) -> Result<(), VectorArenaError> {
        if self.poisoned {
            return Err(VectorArenaError::Corruption(
                "arena is unusable after a manifest persistence failure".into(),
            ));
        }
        Ok(())
    }

    fn commit_manifest(
        &mut self,
        staged: ArenaManifest,
        persist: bool,
    ) -> Result<(), VectorArenaError> {
        self.manifest = staged;
        if persist {
            self.persist_manifest()?;
        } else {
            self.manifest_dirty = true;
        }
        Ok(())
    }

    fn persist_manifest(&mut self) -> Result<(), VectorArenaError> {
        if let Err(error) = self.manifest.save(&manifest_path(&self.root)) {
            self.poisoned = true;
            return Err(error.into());
        }
        self.manifest_dirty = false;
        Ok(())
    }

    fn next_epoch(&self) -> Result<u64, VectorArenaError> {
        self.manifest
            .epoch
            .checked_add(1)
            .ok_or(VectorArenaError::EpochOverflow)
    }

    fn validate_meta(&self, meta: &VectorMeta) -> Result<(), VectorArenaError> {
        if meta.dim != self.key.dim {
            return Err(VectorArenaError::DimensionMismatch {
                expected: self.key.dim,
                actual: meta.dim,
            });
        }
        if meta.dtype != VectorDtype::F32 || self.key.dtype != DTYPE_F32 {
            return Err(VectorArenaError::UnsupportedDtype(self.key.dtype));
        }
        Ok(())
    }

    fn validate_location(&self, location: &ArenaLocation) -> Result<(), VectorArenaError> {
        if location.reserved != 0 {
            return Err(VectorArenaError::InvalidLocation(
                "reserved field must be zero".into(),
            ));
        }
        let canonical = encode_location(location);
        if canonical[44..48] != location.crc32.to_le_bytes() {
            return Err(VectorArenaError::InvalidLocation(
                "CRC32 field is invalid".into(),
            ));
        }
        if location.arena_id != self.arena_id
            || !location.offset.is_multiple_of(PAGE_ALIGNMENT)
            || location.len != self.key.dim * 4
            || !self.manifest.extents.contains_key(&location.extent_id)
        {
            return Err(VectorArenaError::InvalidLocation(
                "location does not match arena schema or extent table".into(),
            ));
        }
        Ok(())
    }

    fn reserve_page(&mut self, page_len: u64) -> Result<(u64, u64, u32), VectorArenaError> {
        if page_len > EXTENT_SIZE || !page_len.is_multiple_of(PAGE_ALIGNMENT) {
            return Err(VectorArenaError::ExtentTooSmall);
        }
        if let Some(extent_id) = self.active_extent {
            let extent = self
                .manifest
                .extents
                .get(&extent_id)
                .copied()
                .ok_or_else(|| {
                    VectorArenaError::Corruption("active extent is absent from manifest".into())
                })?;
            let offset = align64(extent.len)?;
            if offset + page_len <= EXTENT_SIZE {
                return Ok((extent_id, offset, extent.checksum));
            }
        }

        let extent_id = self.manifest.next_extent_id;
        self.manifest.next_extent_id = extent_id
            .checked_add(1)
            .ok_or(VectorArenaError::EpochOverflow)?;
        create_extent_file(&self.extent_path(extent_id))?;
        Ok((extent_id, 0, 0))
    }

    fn decode_page_from_extent(
        &self,
        location: &ArenaLocation,
        extent: &[u8],
    ) -> Result<PackedPage, VectorArenaError> {
        let stride = self.manifest.stride as u64;
        let slot_base = PAGE_SLOT_BASE as u64 + location.slot as u64 * stride;
        let page_start = location.offset.checked_sub(slot_base).ok_or_else(|| {
            VectorArenaError::InvalidLocation("slot offset underflows page".into())
        })?;
        if !page_start.is_multiple_of(PAGE_ALIGNMENT)
            || page_start + PAGE_HEADER_LEN as u64 > extent.len() as u64
        {
            return Err(VectorArenaError::InvalidLocation(
                "page start is not 64-byte aligned".into(),
            ));
        }

        let header = &extent[page_start as usize..page_start as usize + PAGE_HEADER_LEN];
        let magic = read_u32(header, 0);
        if magic != PAGE_MAGIC {
            return Err(VectorArenaError::Corruption(format!(
                "invalid page magic {magic:#010x}"
            )));
        }
        let version = read_u16(header, 4);
        if version != PAGE_VERSION {
            return Err(VectorArenaError::Corruption(format!(
                "unsupported page version {version}"
            )));
        }
        let stored_header_crc = read_u32(header, 32);
        let computed_header_crc = crc32(&header[..32]);
        if stored_header_crc != computed_header_crc {
            return Err(VectorArenaError::ChecksumMismatch {
                kind: "page header",
                stored: stored_header_crc,
                computed: computed_header_crc,
            });
        }
        let page_type = read_u16(header, 6);
        if !matches!(
            page_type,
            PAGE_TYPE_VECTOR | PAGE_TYPE_DELTA | PAGE_TYPE_TOMBSTONE
        ) {
            return Err(VectorArenaError::Corruption(format!(
                "unknown page type {page_type}"
            )));
        }
        if read_u64(header, 8) != self.arena_id || read_u32(header, 40) != 0 {
            return Err(VectorArenaError::Corruption(
                "page arena id or reserved field is invalid".into(),
            ));
        }
        let epoch = read_u64(header, 16);
        let payload_len = read_u32(header, 24) as usize;
        let slot_count = read_u32(header, 28);
        let payload_crc = read_u32(header, 36);
        let page_len = read_u32(header, 44) as usize;
        if payload_len < INITIAL_PAYLOAD_PADDING
            || slot_count == 0
            || page_len < PAGE_HEADER_LEN + payload_len
            || !page_len.is_multiple_of(PAGE_ALIGNMENT as usize)
            || page_start + page_len as u64 > extent.len() as u64
        {
            return Err(VectorArenaError::Corruption(
                "page lengths or slot_count are invalid".into(),
            ));
        }

        let bytes = &extent[page_start as usize..page_start as usize + page_len];
        let payload_end = PAGE_HEADER_LEN + payload_len;
        let computed_payload_crc = crc32(&bytes[PAGE_HEADER_LEN..payload_end]);
        if computed_payload_crc != payload_crc {
            return Err(VectorArenaError::ChecksumMismatch {
                kind: "page payload",
                stored: payload_crc,
                computed: computed_payload_crc,
            });
        }
        if bytes[payload_end..].iter().any(|&byte| byte != 0) {
            return Err(VectorArenaError::Corruption(
                "page padding must be zero".into(),
            ));
        }
        if bytes[PAGE_HEADER_LEN..PAGE_SLOT_BASE]
            .iter()
            .any(|&byte| byte != 0)
        {
            return Err(VectorArenaError::Corruption(
                "page payload alignment padding must be zero".into(),
            ));
        }

        Ok(PackedPage {
            epoch,
            slot_count,
            payload: bytes[PAGE_HEADER_LEN..payload_end].to_vec(),
        })
    }

    fn apply_record(&mut self, record: WalRecord) -> Result<bool, VectorArenaError> {
        if record.epoch() <= self.manifest.epoch {
            return Ok(false);
        }
        match record {
            WalRecord::Put {
                epoch,
                vector_id,
                generation,
                location,
                checksum,
                page_len,
            } => {
                self.manifest.epoch = epoch;
                let applied =
                    self.apply_put_delta(vector_id, generation, location, page_len, true)?;
                if applied {
                    let owned = self.get(&location)?;
                    let encoded = try_encode(&owned.meta, &owned.values)?;
                    if crc32(&encoded) != checksum {
                        return Err(VectorArenaError::ChecksumMismatch {
                            kind: "WAL vector",
                            stored: checksum,
                            computed: crc32(&encoded),
                        });
                    }
                }
                Ok(true)
            }
            WalRecord::Delete {
                epoch,
                vector_id,
                generation,
            } => {
                self.apply_delete_delta(vector_id, generation);
                self.manifest.epoch = epoch;
                Ok(true)
            }
            WalRecord::ManifestUpdate { epoch, delta } => {
                self.manifest.epoch = epoch;
                for item in delta {
                    match item {
                        ManifestDelta::Put {
                            vector_id,
                            location,
                            page_len,
                        } => {
                            let generation = location.generation;
                            self.apply_put_delta(vector_id, generation, location, page_len, true)?;
                        }
                        ManifestDelta::Delete {
                            vector_id,
                            generation,
                        } => self.apply_delete_delta(vector_id, generation),
                    }
                }
                Ok(true)
            }
            WalRecord::Compaction {
                epoch,
                old_extents: _,
                new_extents,
                locations,
            } => {
                let mut extent_map = BTreeMap::new();
                let mut max_extent_id = 0;
                for extent in new_extents {
                    if extent.len == 0
                        || extent.len > EXTENT_SIZE
                        || extent_map.insert(extent.extent_id, extent).is_some()
                    {
                        return Err(VectorArenaError::Corruption(
                            "invalid compacted extent table".into(),
                        ));
                    }
                    max_extent_id = max_extent_id.max(extent.extent_id);
                }
                let mut vector_map = BTreeMap::new();
                for (vector_id, location) in locations {
                    validate_location_shape(&self.key, self.arena_id, &extent_map, &location)?;
                    if vector_map.insert(vector_id, location).is_some() {
                        return Err(VectorArenaError::Corruption(
                            "duplicate compacted vector location".into(),
                        ));
                    }
                }
                self.manifest.extents = extent_map;
                self.manifest.vectors = vector_map;
                self.manifest.next_extent_id = self.manifest.next_extent_id.max(
                    max_extent_id
                        .checked_add(1)
                        .ok_or(VectorArenaError::EpochOverflow)?,
                );
                self.manifest.epoch = epoch;
                for location in self.manifest.vectors.values().copied().collect::<Vec<_>>() {
                    self.get(&location)?;
                }
                Ok(true)
            }
        }
    }

    fn apply_put_delta(
        &mut self,
        vector_id: u64,
        generation: u64,
        location: ArenaLocation,
        page_len: u32,
        validate: bool,
    ) -> Result<bool, VectorArenaError> {
        if let Some(current) = self.manifest.vectors.get(&vector_id)
            && current.generation > generation
        {
            return Ok(false);
        }
        if location.arena_id != self.arena_id
            || location.generation != generation
            || location.len != self.key.dim * 4
            || !location.offset.is_multiple_of(PAGE_ALIGNMENT)
            || page_len == 0
            || !(page_len as u64).is_multiple_of(PAGE_ALIGNMENT)
        {
            return Err(VectorArenaError::InvalidLocation(
                "WAL put location is invalid".into(),
            ));
        }
        let stride = self.manifest.stride as u64;
        let page_start = location
            .offset
            .checked_sub(PAGE_SLOT_BASE as u64 + location.slot as u64 * stride)
            .ok_or_else(|| VectorArenaError::InvalidLocation("page offset underflow".into()))?;
        let used_len = page_start
            .checked_add(page_len as u64)
            .filter(|&len| len <= EXTENT_SIZE)
            .ok_or_else(|| VectorArenaError::InvalidLocation("page exceeds extent".into()))?;

        let checksum = extent_checksum(&self.extent_path(location.extent_id), used_len)?;
        self.manifest.extents.insert(
            location.extent_id,
            ExtentEntry {
                extent_id: location.extent_id,
                len: used_len,
                checksum,
            },
        );
        self.manifest.next_extent_id = self.manifest.next_extent_id.max(
            location
                .extent_id
                .checked_add(1)
                .ok_or(VectorArenaError::EpochOverflow)?,
        );
        self.manifest.vectors.insert(vector_id, location);
        self.manifest.tombstones.remove(&vector_id);
        if validate {
            self.get(&location)?;
        }
        Ok(true)
    }

    fn apply_delete_delta(&mut self, vector_id: u64, generation: u64) {
        if let Some(current) = self.manifest.vectors.get(&vector_id).copied() {
            if current.generation == generation {
                self.manifest.vectors.remove(&vector_id);
                self.manifest.tombstones.insert(vector_id, generation);
            }
        } else if self
            .manifest
            .tombstones
            .get(&vector_id)
            .is_none_or(|current| *current <= generation)
        {
            self.manifest.tombstones.insert(vector_id, generation);
        }
    }

    fn validate_extents(&self) -> Result<(), VectorArenaError> {
        for extent in self.manifest.extents.values() {
            let computed = extent_checksum(&self.extent_path(extent.extent_id), extent.len)?;
            if computed != extent.checksum {
                return Err(VectorArenaError::ChecksumMismatch {
                    kind: "extent",
                    stored: extent.checksum,
                    computed,
                });
            }
        }
        Ok(())
    }

    fn cleanup_orphan_extents(&self) -> Result<(), VectorArenaError> {
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Some(hex) = name
                .strip_prefix("extent_")
                .and_then(|name| name.strip_suffix(".bin"))
            else {
                continue;
            };
            let Ok(extent_id) = u64::from_str_radix(hex, 16) else {
                continue;
            };
            if !self.manifest.extents.contains_key(&extent_id) {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }
}

struct PackedPage {
    epoch: u64,
    slot_count: u32,
    payload: Vec<u8>,
}

fn validate_key(key: &ArenaKey) -> Result<u32, VectorArenaError> {
    if key.layout_id != LAYOUT_ID_CODE {
        return Err(VectorArenaError::UnsupportedLayout(key.layout_id));
    }
    if key.dtype != DTYPE_F32 {
        return Err(VectorArenaError::UnsupportedDtype(key.dtype));
    }
    let stride = slot_stride(key.dim).ok_or(VectorArenaError::InvalidKey(
        "dimension must be greater than zero and fit the slot stride",
    ))?;
    validate_key_and_stride(key, stride)?;
    if stride as u64 + PAGE_SLOT_BASE as u64 + SLOT_DESCRIPTOR_LEN as u64 > EXTENT_SIZE {
        return Err(VectorArenaError::ExtentTooSmall);
    }
    Ok(stride)
}

fn arena_id_for_key(key: &ArenaKey) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in (key.scope.len() as u64)
        .to_le_bytes()
        .iter()
        .chain(key.scope.as_bytes())
        .chain(key.layout_id.to_le_bytes().iter())
        .chain(key.dim.to_le_bytes().iter())
        .chain([key.dtype].iter())
    {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    if hash == 0 { 1 } else { hash }
}

fn arena_root(dir: &Path, arena_id: u64) -> PathBuf {
    dir.join("vector_arena").join(format!("{arena_id:016x}"))
}

fn has_extent_files(root: &Path) -> Result<bool, VectorArenaError> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.starts_with("extent_") && name.ends_with(".bin") {
            return Ok(true);
        }
    }
    Ok(false)
}

fn create_extent_file(path: &Path) -> Result<File, VectorArenaError> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(path)?;
    file.set_len(EXTENT_SIZE)?;
    file.sync_all()?;
    if let Some(parent) = path.parent() {
        File::open(parent)?.sync_all()?;
    }
    Ok(file)
}

fn build_page(
    arena_id: u64,
    epoch: u64,
    page_type: u16,
    stride: u32,
    vectors: &[(u64, u64, &VectorMeta, &[f32])],
) -> Result<Vec<u8>, VectorArenaError> {
    if vectors.is_empty() {
        return Err(VectorArenaError::Corruption(
            "cannot build an empty page".into(),
        ));
    }
    let slot_count = u32::try_from(vectors.len())
        .map_err(|_| VectorArenaError::Corruption("too many slots in page".into()))?;
    let stride_usize = stride as usize;
    let mut encoded_slots = Vec::with_capacity(vectors.len());
    let mut metadata_total = 0usize;
    for (vector_id, generation, meta, values) in vectors {
        let encoded = try_encode(meta, values)?;
        let header_len = read_u16(&encoded, 6) as usize;
        let value_bytes = &encoded[header_len..];
        if value_bytes.len() != meta.dim as usize * 4 || value_bytes.len() > stride_usize {
            return Err(VectorArenaError::Corruption(
                "encoded vector does not fit arena stride".into(),
            ));
        }
        let metadata = encoded[..header_len].to_vec();
        let value_bytes = value_bytes.to_vec();
        metadata_total = metadata_total
            .checked_add(metadata.len())
            .ok_or_else(|| VectorArenaError::Corruption("metadata size overflow".into()))?;
        encoded_slots.push((
            *vector_id,
            *generation,
            metadata,
            value_bytes,
            crc32(&encoded[header_len..]),
        ));
    }

    let descriptor_base = INITIAL_PAYLOAD_PADDING
        .checked_add(
            vectors
                .len()
                .checked_mul(stride_usize)
                .ok_or_else(|| VectorArenaError::Corruption("page size overflow".into()))?,
        )
        .ok_or_else(|| VectorArenaError::Corruption("page size overflow".into()))?;
    let metadata_base = descriptor_base
        .checked_add(
            vectors
                .len()
                .checked_mul(SLOT_DESCRIPTOR_LEN)
                .ok_or_else(|| VectorArenaError::Corruption("page size overflow".into()))?,
        )
        .ok_or_else(|| VectorArenaError::Corruption("page size overflow".into()))?;
    let payload_len = metadata_base
        .checked_add(metadata_total)
        .ok_or_else(|| VectorArenaError::Corruption("page size overflow".into()))?;
    let payload_len_u32 = u32::try_from(payload_len)
        .map_err(|_| VectorArenaError::Corruption("page payload exceeds u32".into()))?;
    let page_len = align64((PAGE_HEADER_LEN + payload_len) as u64)? as usize;
    if page_len as u64 > EXTENT_SIZE {
        return Err(VectorArenaError::ExtentTooSmall);
    }

    let mut payload = vec![0u8; payload_len];
    let mut metadata_offset = 0usize;
    for (slot, (vector_id, generation, metadata, values, slot_crc)) in
        encoded_slots.into_iter().enumerate()
    {
        let slot_offset = INITIAL_PAYLOAD_PADDING + slot * stride_usize;
        payload[slot_offset..slot_offset + values.len()].copy_from_slice(&values);
        let descriptor = descriptor_base + slot * SLOT_DESCRIPTOR_LEN;
        payload[descriptor..descriptor + 8].copy_from_slice(&vector_id.to_le_bytes());
        payload[descriptor + 8..descriptor + 16].copy_from_slice(&generation.to_le_bytes());
        let metadata_offset_u32 = u32::try_from(metadata_offset)
            .map_err(|_| VectorArenaError::Corruption("metadata offset exceeds u32".into()))?;
        let metadata_len_u32 = u32::try_from(metadata.len())
            .map_err(|_| VectorArenaError::Corruption("metadata length exceeds u32".into()))?;
        payload[descriptor + 16..descriptor + 20]
            .copy_from_slice(&metadata_offset_u32.to_le_bytes());
        payload[descriptor + 20..descriptor + 24].copy_from_slice(&metadata_len_u32.to_le_bytes());
        payload[descriptor + 24..descriptor + 28].copy_from_slice(&crc32(&metadata).to_le_bytes());
        payload[descriptor + 28..descriptor + 32].copy_from_slice(&slot_crc.to_le_bytes());
        let metadata_start = metadata_base + metadata_offset;
        payload[metadata_start..metadata_start + metadata.len()].copy_from_slice(&metadata);
        metadata_offset += metadata.len();
    }

    let mut page = vec![0u8; page_len];
    page[0..4].copy_from_slice(&PAGE_MAGIC.to_le_bytes());
    page[4..6].copy_from_slice(&PAGE_VERSION.to_le_bytes());
    page[6..8].copy_from_slice(&page_type.to_le_bytes());
    page[8..16].copy_from_slice(&arena_id.to_le_bytes());
    page[16..24].copy_from_slice(&epoch.to_le_bytes());
    page[24..28].copy_from_slice(&payload_len_u32.to_le_bytes());
    page[28..32].copy_from_slice(&slot_count.to_le_bytes());
    let header_crc = crc32(&page[..32]);
    page[32..36].copy_from_slice(&header_crc.to_le_bytes());
    page[36..40].copy_from_slice(&crc32(&payload).to_le_bytes());
    page[44..48].copy_from_slice(&(page_len as u32).to_le_bytes());
    page[PAGE_HEADER_LEN..PAGE_HEADER_LEN + payload_len].copy_from_slice(&payload);
    Ok(page)
}

fn max_slots_per_page(stride: u32, max_metadata_len: usize) -> usize {
    let unit = stride as u64 + SLOT_DESCRIPTOR_LEN as u64 + max_metadata_len as u64;
    let mut slots = (EXTENT_SIZE - PAGE_SLOT_BASE as u64) / unit;
    while slots > 0
        && align64(PAGE_SLOT_BASE as u64 + slots * unit).unwrap_or(EXTENT_SIZE + 1) > EXTENT_SIZE
    {
        slots -= 1;
    }
    slots.max(1) as usize
}

fn make_location(
    arena_id: u64,
    extent_id: u64,
    offset: u64,
    slot: u32,
    len: u32,
    generation: u64,
) -> Result<ArenaLocation, VectorArenaError> {
    let location = ArenaLocation {
        arena_id,
        extent_id,
        offset,
        slot,
        len,
        generation,
        reserved: 0,
        crc32: 0,
    };
    let bytes = encode_location(&location);
    Ok(decode_location(&bytes)?)
}

fn extent_checksum(path: &Path, len: u64) -> Result<u32, VectorArenaError> {
    if len > EXTENT_SIZE {
        return Err(VectorArenaError::Corruption(
            "extent length exceeds 4 MiB".into(),
        ));
    }
    let file = File::open(path)?;
    let mut bytes = vec![0u8; len as usize];
    file.read_exact_at(&mut bytes, 0)?;
    Ok(crc32(&bytes))
}

fn align64(value: u64) -> Result<u64, VectorArenaError> {
    value
        .checked_add(PAGE_ALIGNMENT - 1)
        .map(|value| value / PAGE_ALIGNMENT * PAGE_ALIGNMENT)
        .ok_or_else(|| VectorArenaError::Corruption("alignment overflow".into()))
}

fn crc32_append(previous: u32, bytes: &[u8]) -> u32 {
    static TABLE: OnceLock<[u32; 256]> = OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut table = [0u32; 256];
        for (index, entry) in table.iter_mut().enumerate() {
            let mut value = index as u32;
            for _ in 0..8 {
                value = if value & 1 == 1 {
                    0xedb88320 ^ (value >> 1)
                } else {
                    value >> 1
                };
            }
            *entry = value;
        }
        table
    });
    let mut crc = !previous;
    for &byte in bytes {
        crc = table[((crc ^ u32::from(byte)) & 0xff) as usize] ^ (crc >> 8);
    }
    !crc
}

fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(bytes[offset..offset + 2].try_into().unwrap())
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}
