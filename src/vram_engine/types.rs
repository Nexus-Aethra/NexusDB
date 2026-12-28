//! Shared types for the NexusDB virtual-VRAM engine.
//!
//! These types mirror the model/backend-agnostic contracts published by
//! `shallow-infra-memory` (tier_store.hpp / residency_catalog.hpp /
//! page_types.hpp) without depending on HIP, Qwen4 geometry or any device
//! runtime.  The real HBM/RAM adapter is injected through
//! [`crate::vram_engine::TierBackend`]; the Store tier reuses NexusDB's
//! [`crate::page_space`] engine.

use std::fmt;

/// Sentinel physical page value (fail-closed lookup result).
pub const INVALID_PAGE: u32 = 0xFFFF_FFFF;

/// Device PTE flags (frozen with shallow-infra-memory page_types.hpp).
pub const PTE_VALID: u32 = 1 << 0;
pub const PTE_DIRTY: u32 = 1 << 1;
pub const PTE_LOADING: u32 = 1 << 2;
pub const PTE_PINNED: u32 = 1 << 3;

/// Residency policy bits (frozen with residency_catalog.hpp).
pub const POLICY_NONE: u32 = 0;
pub const POLICY_PINNED: u32 = 1 << 0;
pub const POLICY_SEGMENT_PREFETCH: u32 = 1 << 1;
pub const POLICY_PAGE_LRU: u32 = 1 << 2;
pub const POLICY_PERSISTENT: u32 = 1 << 3;
pub const POLICY_ULA_CACHE_LINKED: u32 = 1 << 4;
pub const POLICY_HOST_MMAP_CACHED: u32 = 1 << 5;

/// Default pinned staging budget (4 MiB, mirroring tier_store.hpp).
pub const DEFAULT_STAGING_PIN_BUDGET_BYTES: usize = 4 << 20;

/// Memory tier of a physical copy of a logical page.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum MemoryTier {
    Hbm = 0,
    HostRam = 1,
    Store = 2,
}

impl MemoryTier {
    pub const ALL: [Self; 3] = [Self::Hbm, Self::HostRam, Self::Store];

    pub const fn from_u32(v: u32) -> Option<Self> {
        match v {
            0 => Some(Self::Hbm),
            1 => Some(Self::HostRam),
            2 => Some(Self::Store),
            _ => None,
        }
    }

    pub const fn as_u32(self) -> u32 {
        self as u32
    }

    pub const fn tier_bit(self) -> u32 {
        1u32 << self as u32
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Hbm => "hbm",
            Self::HostRam => "host_ram",
            Self::Store => "store",
        }
    }
}

impl fmt::Display for MemoryTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

/// Runtime state page kind (order frozen with shallow-infra-memory).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u32)]
pub enum PageKind {
    Kv = 0,
    Indexer = 1,
    Gdn = 2,
    Ple = 3,
    Mtp = 4,
}

impl PageKind {
    pub const fn from_u32(v: u32) -> Option<Self> {
        match v {
            0 => Some(Self::Kv),
            1 => Some(Self::Indexer),
            2 => Some(Self::Gdn),
            3 => Some(Self::Ple),
            4 => Some(Self::Mtp),
            _ => None,
        }
    }

    pub const fn as_u32(self) -> u32 {
        self as u32
    }
}

/// Logical page identity (session/layer/kind/logical_page).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PageKey {
    pub session_id: u32,
    pub layer: u32,
    pub kind: PageKind,
    pub logical_page: u32,
}

impl PageKey {
    pub const fn new(session_id: u32, layer: u32, kind: PageKind, logical_page: u32) -> Self {
        Self {
            session_id,
            layer,
            kind,
            logical_page,
        }
    }
}

/// Logical page lifecycle (8 states, frozen order with page_types.hpp).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PageState {
    Free = 0,
    Reserved = 1,
    Loading = 2,
    Ready = 3,
    InUse = 4,
    Pinned = 5,
    Spilling = 6,
    Evicting = 7,
}

impl PageState {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Free => "FREE",
            Self::Reserved => "RESERVED",
            Self::Loading => "LOADING",
            Self::Ready => "READY",
            Self::InUse => "IN_USE",
            Self::Pinned => "PINNED",
            Self::Spilling => "SPILLING",
            Self::Evicting => "EVICTING",
        }
    }
}

/// Residency object classes (frozen with residency_catalog.hpp).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum ObjectClass {
    ModelParamResident = 0,
    ExpertParam = 1,
    RuntimeState = 2,
    LookupTable = 3,
}

impl ObjectClass {
    pub const fn from_u16(v: u16) -> Option<Self> {
        match v {
            0 => Some(Self::ModelParamResident),
            1 => Some(Self::ExpertParam),
            2 => Some(Self::RuntimeState),
            3 => Some(Self::LookupTable),
            _ => None,
        }
    }

    pub const fn as_u16(self) -> u16 {
        self as u16
    }

    pub const fn default_mapping_kind(self) -> MappingKind {
        default_mapping_kind(self)
    }

    pub const fn default_policy(self) -> u32 {
        default_policy(self)
    }
}

/// Mapping strategy for one logical object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum MappingKind {
    ExtentMap = 0,
    SegmentTable = 1,
    PageTable = 2,
    HostMmap = 3,
}

impl MappingKind {
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::ExtentMap),
            1 => Some(Self::SegmentTable),
            2 => Some(Self::PageTable),
            3 => Some(Self::HostMmap),
            _ => None,
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Quantization layout of one object (quant-aligned units).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum QuantLayout {
    #[default]
    None = 0,
    F16 = 1,
    Bf16 = 2,
    Q8_0 = 3,
    Q4K = 4,
    Q5K = 5,
    Q6K = 6,
    Other = 7,
}

impl QuantLayout {
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::None),
            1 => Some(Self::F16),
            2 => Some(Self::Bf16),
            3 => Some(Self::Q8_0),
            4 => Some(Self::Q4K),
            5 => Some(Self::Q5K),
            6 => Some(Self::Q6K),
            7 => Some(Self::Other),
            _ => None,
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Placement of one object (or its view) in one tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TierPlacement {
    pub tier: MemoryTier,
    pub present: bool,
    /// HBM page / segment slot / reserved region id.
    pub slot: u32,
    /// Byte offset inside an extent / region / mmap.
    pub offset: u64,
    pub bytes: usize,
}

impl Default for TierPlacement {
    fn default() -> Self {
        Self {
            tier: MemoryTier::Store,
            present: false,
            slot: 0,
            offset: 0,
            bytes: 0,
        }
    }
}

impl TierPlacement {
    pub const fn in_tier(tier: MemoryTier, slot: u32, offset: u64, bytes: usize) -> Self {
        Self {
            tier,
            present: true,
            slot,
            offset,
            bytes,
        }
    }
}

/// Unified descriptor for one logical object managed by the vram-engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectDesc {
    pub object_id: u64,
    pub session_id: u32,
    pub layer: u32,
    /// 0xFFFF = not expert-specific.
    pub expert: u16,
    pub object_class: ObjectClass,
    pub mapping_kind: MappingKind,
    pub policy: u32,
    pub quant: QuantLayout,
    pub alignment: u32,
    pub element_bytes: usize,
    pub logical_bytes: usize,
    pub generation: u32,
    pub ulacache_group: u64,
    pub tier_mask: u32,
    pub hbm: TierPlacement,
    pub host_ram: TierPlacement,
    pub store: TierPlacement,
}

impl ObjectDesc {
    /// Build a descriptor with the frozen defaults for `object_class`.
    pub fn for_class(object_class: ObjectClass) -> Self {
        Self {
            object_id: 0,
            session_id: 0,
            layer: 0,
            expert: 0xFFFF,
            object_class,
            mapping_kind: default_mapping_kind(object_class),
            policy: default_policy(object_class),
            quant: QuantLayout::None,
            alignment: 256,
            element_bytes: 0,
            logical_bytes: 0,
            generation: 1,
            ulacache_group: 0,
            tier_mask: 0,
            hbm: TierPlacement {
                tier: MemoryTier::Hbm,
                ..TierPlacement::default()
            },
            host_ram: TierPlacement {
                tier: MemoryTier::HostRam,
                ..TierPlacement::default()
            },
            store: TierPlacement::default(),
        }
    }
}

/// Default mapping kind per object class (frozen).
pub const fn default_mapping_kind(class: ObjectClass) -> MappingKind {
    match class {
        ObjectClass::ModelParamResident => MappingKind::ExtentMap,
        ObjectClass::ExpertParam => MappingKind::SegmentTable,
        ObjectClass::RuntimeState => MappingKind::PageTable,
        ObjectClass::LookupTable => MappingKind::HostMmap,
    }
}

/// Default policy per object class (frozen).
pub const fn default_policy(class: ObjectClass) -> u32 {
    match class {
        ObjectClass::ModelParamResident => POLICY_PINNED,
        ObjectClass::ExpertParam => POLICY_SEGMENT_PREFETCH,
        ObjectClass::RuntimeState => POLICY_PAGE_LRU | POLICY_ULA_CACHE_LINKED,
        ObjectClass::LookupTable => POLICY_HOST_MMAP_CACHED | POLICY_ULA_CACHE_LINKED,
    }
}

pub const fn policy_allows_eviction(policy: u32) -> bool {
    (policy & POLICY_PINNED) == 0
}

pub const fn policy_needs_prefetch(policy: u32) -> bool {
    (policy & (POLICY_SEGMENT_PREFETCH | POLICY_PAGE_LRU)) != 0
}

/// Coherence check mirroring `objectDescCoherent` in residency_catalog.hpp.
pub fn object_desc_coherent(d: &ObjectDesc) -> Result<(), &'static str> {
    if d.mapping_kind != default_mapping_kind(d.object_class) {
        return Err("mapping_kind does not match object_class");
    }
    if d.alignment == 0 || !d.alignment.is_power_of_two() {
        return Err("alignment must be a power of two");
    }
    if d.logical_bytes == 0 {
        return Err("logical_bytes must be > 0");
    }
    if d.element_bytes != 0 && !d.logical_bytes.is_multiple_of(d.element_bytes) {
        return Err("logical_bytes not a multiple of element_bytes (quant layout)");
    }
    if d.tier_mask == 0 {
        return Err("tier_mask must allow at least one tier");
    }
    if (d.tier_mask & MemoryTier::Store.tier_bit()) != 0 && (d.policy & POLICY_PERSISTENT) == 0 {
        return Err("Store tier requires kPolicyPersistent");
    }
    if d.object_class == ObjectClass::LookupTable
        && (d.policy & POLICY_PINNED) != 0
        && (d.tier_mask & MemoryTier::Hbm.tier_bit()) == 0
    {
        return Err("LookupTable pinned in HBM without HBM tier allowed");
    }
    if d.object_class == ObjectClass::RuntimeState
        && d.session_id == 0
        && d.mapping_kind == MappingKind::PageTable
        && d.layer == u32::MAX
    {
        return Err("invalid runtime state key");
    }
    if (d.policy & POLICY_ULA_CACHE_LINKED) != 0 && d.ulacache_group == 0 {
        return Err("UlaCache policy requires ulacache_group != 0");
    }
    if (d.policy & POLICY_SEGMENT_PREFETCH) != 0 && d.object_class != ObjectClass::ExpertParam {
        return Err("segment prefetch policy is expert-segment only");
    }
    Ok(())
}

/// Unified virtual page-table view returned by the vram-engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TierPageInfo {
    pub key: PageKey,
    pub page_id: u64,
    /// Authoritative residency (highest present tier; Store when unmapped).
    pub tier: MemoryTier,
    pub resident: bool,
    pub generation: u32,
    pub hbm_generation: u32,
    pub hbm_phys: u32,
    pub dirty: bool,
    pub pinned: bool,
    pub leased: bool,
    /// True while a fence-bound lease release is waiting for `poll()` to
    /// retire the HBM copy (page remains protected as InUse).
    pub retiring: bool,
    pub bytes: usize,
    /// Optional pageable host-RAM pointer; 0 when the backend does not expose
    /// a stable raw pointer (phase 1).
    pub host_ram_ptr: usize,
}

/// Quotas enforced by the tier manager.  A zero limit means unlimited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TierStoreQuota {
    pub hbm_bytes_limit: usize,
    pub host_ram_bytes_limit: usize,
    pub store_bytes_limit: usize,
    pub pinned_staging_bytes: usize,
}

impl Default for TierStoreQuota {
    fn default() -> Self {
        Self {
            hbm_bytes_limit: 0,
            host_ram_bytes_limit: 0,
            store_bytes_limit: 0,
            pinned_staging_bytes: DEFAULT_STAGING_PIN_BUDGET_BYTES,
        }
    }
}

impl TierStoreQuota {
    pub fn unlimited() -> Self {
        Self {
            pinned_staging_bytes: DEFAULT_STAGING_PIN_BUDGET_BYTES,
            ..Self::default()
        }
    }
}

/// Runtime counters of the tier manager.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TierStoreStats {
    pub pages: u64,
    pub hbm_pages: u64,
    pub host_ram_pages: u64,
    pub store_pages: u64,
    pub hbm_generation_bumps: u64,
    pub page_generation_bumps: u64,
    pub promote_calls: u64,
    pub demote_calls: u64,
    pub lease_calls: u64,
    pub cow_clones: u64,
    pub savepoints: u64,
    pub failed_ops: u64,
    pub pinned_staging_bytes: usize,
}

/// Per-copy cross-tier record (UlaCache association entry).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CopyRecord {
    pub present: bool,
    pub slot: u32,
    pub generation: u64,
    pub dirty: bool,
}

/// UlaCache-style cross-tier page association: physical locations,
/// generations and dirty flags of the same logical page in every tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UlaCacheEntry {
    pub page_id: u64,
    pub key: PageKey,
    pub generation: u32,
    pub hbm: CopyRecord,
    pub host_ram: CopyRecord,
    pub store: CopyRecord,
}

/// Residency catalog statistics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CatalogStats {
    pub objects: u64,
    pub resident_hbm: u64,
    pub resident_ram: u64,
    pub store_backed: u64,
    pub catalog_generation: u64,
    pub plan_calls: u64,
    pub failed_registrations: u64,
    pub hbm_bytes: usize,
    pub host_ram_bytes: usize,
    pub store_bytes: usize,
}

/// Errors returned by the vram-engine (fail-closed).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VramError {
    InvalidArgument(String),
    NotFound,
    AlreadyExists,
    /// Page has no resident copy and cannot be moved/leased.
    Unmapped,
    StaleGeneration {
        expected: u32,
        actual: u32,
    },
    QuotaExceeded {
        tier: Option<MemoryTier>,
        used: usize,
        requested: usize,
        limit: usize,
    },
    /// Page is leased / pinned / marked in-use and cannot be mutated.
    LeaseConflict,
    Protected,
    /// Conflicting async operation already in flight on this page.
    Busy,
    InvalidState(String),
    NotReady,
    /// Demote/drop refused because the page holds the only (or dirty) copy.
    NoFallback,
    Unsupported,
    Backend(String),
    Store(String),
    Internal(String),
}

impl VramError {
    /// Stable machine-readable code (mirrors the C ABI status enum names).
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidArgument(_) => "INVALID_ARGUMENT",
            Self::NotFound => "NOT_FOUND",
            Self::AlreadyExists => "ALREADY_EXISTS",
            Self::Unmapped => "UNMAPPED",
            Self::StaleGeneration { .. } => "STALE_GENERATION",
            Self::QuotaExceeded { .. } => "QUOTA_EXCEEDED",
            Self::LeaseConflict => "LEASE_CONFLICT",
            Self::Protected => "PROTECTED",
            Self::Busy => "BUSY",
            Self::InvalidState(_) => "INVALID_STATE",
            Self::NotReady => "NOT_READY",
            Self::NoFallback => "NO_FALLBACK",
            Self::Unsupported => "UNSUPPORTED",
            Self::Backend(_) => "BACKEND_ERROR",
            Self::Store(_) => "STORE_ERROR",
            Self::Internal(_) => "INTERNAL",
        }
    }
}

impl fmt::Display for VramError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(m) => write!(f, "invalid argument: {m}"),
            Self::NotFound => write!(f, "not found"),
            Self::AlreadyExists => write!(f, "already exists"),
            Self::Unmapped => write!(f, "page is unmapped"),
            Self::StaleGeneration { expected, actual } => {
                write!(f, "stale generation: expected {expected}, actual {actual}")
            }
            Self::QuotaExceeded {
                tier,
                used,
                requested,
                limit,
            } => write!(
                f,
                "quota exceeded on {}: used {used}, requested {requested}, limit {limit}",
                tier.map_or_else(|| "staging".to_string(), |t| t.to_string())
            ),
            Self::LeaseConflict => write!(f, "lease conflict"),
            Self::Protected => write!(f, "page is pinned/in-use and protected"),
            Self::Busy => write!(f, "page has an operation in flight"),
            Self::InvalidState(m) => write!(f, "invalid state: {m}"),
            Self::NotReady => write!(f, "not ready"),
            Self::NoFallback => write!(f, "refusing to drop the only/dirty copy"),
            Self::Unsupported => write!(f, "operation unsupported"),
            Self::Backend(m) => write!(f, "tier backend error: {m}"),
            Self::Store(m) => write!(f, "store tier error: {m}"),
            Self::Internal(m) => write!(f, "internal error: {m}"),
        }
    }
}

impl std::error::Error for VramError {}
