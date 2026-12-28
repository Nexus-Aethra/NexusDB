//! NexusDB virtual-VRAM engine (virtual page manager / residency authority).
//!
//! Model- and backend-agnostic control-plane engine for Shallow Infra stage 3:
//!
//! * unified logical page table (`PageKey` -> logical page, generation,
//!   lease/fence state, per-tier copies + UlaCache association);
//! * residency catalog for every object class (`ObjectDesc`, `MappingKind`,
//!   policies, UlaCache group);
//! * three-tier manager: HBM <-> Host RAM through an injectable
//!   [`TierBackend`] (shallow-infra-memory device adapter provides the real
//!   HBM/H2D/D2H implementation; tests use [`MockTierBackend`]), plus a Store
//!   tier that reuses NexusDB [`crate::page_space`] (`PageStore`/`PageSpace`).
//!
//! See `docs/VRAM-ENGINE.md` for the API, state machine, invariants, hot-path
//! constraints and the C ABI consumed by shallow-infra-memory.

pub mod backend;
pub mod catalog;
pub mod engine;
pub mod ffi;
pub mod pte;
pub mod store_tier;
pub mod types;

pub use backend::{CopyRequest, FenceId, FenceStatus, MockTierBackend, TierBackend};
pub use engine::{VramEngine, VramEngineConfig};
pub use pte::{DoubleBufferedPteTable, Pte, PteTableStats, device_lookup, make_pte, ready_flags};
pub use store_tier::StoreTierConfig;
pub use types::{
    CatalogStats, CopyRecord, DEFAULT_STAGING_PIN_BUDGET_BYTES, INVALID_PAGE, MappingKind,
    MemoryTier, ObjectClass, ObjectDesc, POLICY_HOST_MMAP_CACHED, POLICY_NONE, POLICY_PAGE_LRU,
    POLICY_PERSISTENT, POLICY_PINNED, POLICY_SEGMENT_PREFETCH, POLICY_ULA_CACHE_LINKED, PTE_DIRTY,
    PTE_LOADING, PTE_PINNED, PTE_VALID, PageKey, PageKind, PageState, QuantLayout, TierPageInfo,
    TierPlacement, TierStoreQuota, TierStoreStats, UlaCacheEntry, VramError, default_mapping_kind,
    default_policy, object_desc_coherent, policy_allows_eviction, policy_needs_prefetch,
};
