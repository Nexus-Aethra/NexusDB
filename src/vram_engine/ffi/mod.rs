//! Stable pure-C ABI (v0) for the NexusDB vram-engine.
//!
//! The shallow-infra-memory adapter calls these symbols directly from C/C++
//! (no Clevis RPC, JSON or CLI).  The HBM/Host-RAM device adapter is injected
//! through [`SiVramBackendOps`] function pointers; all logic/state stays in
//! NexusDB.  Every `extern "C"` entry returns a non-zero status from the
//! `SI_VRAM_ERR_*` set on failure and stores a human-readable message
//! retrievable with `si_vram_engine_last_error`.

use std::ffi::{CStr, c_char, c_void};
use std::path::PathBuf;
use std::ptr;
use std::sync::{Arc, Mutex};

use crate::page_space::Durability;

use super::backend::{CopyRequest, FenceId, FenceStatus, TierBackend};
use super::engine::{VramEngine, VramEngineConfig};
use super::pte::{DoubleBufferedPteTable, Pte, PteTableStats, device_lookup};
use super::store_tier::StoreTierConfig;
use super::types::{
    CatalogStats, CopyRecord, MemoryTier, ObjectClass, ObjectDesc, PageKey, PageKind, QuantLayout,
    TierPageInfo, TierPlacement, TierStoreQuota, TierStoreStats, UlaCacheEntry, VramError,
};

mod catalog;
mod pages;
mod pte;

pub use catalog::*;
pub use pages::*;
pub use pte::*;

// ---------------------------------------------------------------------------
// Status codes
// ---------------------------------------------------------------------------

pub const SI_VRAM_OK: i32 = 0;
pub const SI_VRAM_ERR_INVALID_ARGUMENT: i32 = 1;
pub const SI_VRAM_ERR_NOT_FOUND: i32 = 2;
pub const SI_VRAM_ERR_ALREADY_EXISTS: i32 = 3;
pub const SI_VRAM_ERR_UNMAPPED: i32 = 4;
pub const SI_VRAM_ERR_STALE_GENERATION: i32 = 5;
pub const SI_VRAM_ERR_QUOTA_EXCEEDED: i32 = 6;
pub const SI_VRAM_ERR_LEASE_CONFLICT: i32 = 7;
pub const SI_VRAM_ERR_PROTECTED: i32 = 8;
pub const SI_VRAM_ERR_BUSY: i32 = 9;
pub const SI_VRAM_ERR_INVALID_STATE: i32 = 10;
pub const SI_VRAM_ERR_NOT_READY: i32 = 11;
pub const SI_VRAM_ERR_NO_FALLBACK: i32 = 12;
pub const SI_VRAM_ERR_UNSUPPORTED: i32 = 13;
pub const SI_VRAM_ERR_BACKEND: i32 = 14;
pub const SI_VRAM_ERR_STORE: i32 = 15;
pub const SI_VRAM_ERR_INTERNAL: i32 = 16;

pub const SI_VRAM_TIER_HBM: u32 = 0;
pub const SI_VRAM_TIER_HOST_RAM: u32 = 1;
pub const SI_VRAM_TIER_STORE: u32 = 2;

pub const SI_VRAM_BACKEND_ABI_VERSION: u32 = 0;

fn status_from_error(err: &VramError) -> i32 {
    match err {
        VramError::InvalidArgument(_) => SI_VRAM_ERR_INVALID_ARGUMENT,
        VramError::NotFound => SI_VRAM_ERR_NOT_FOUND,
        VramError::AlreadyExists => SI_VRAM_ERR_ALREADY_EXISTS,
        VramError::Unmapped => SI_VRAM_ERR_UNMAPPED,
        VramError::StaleGeneration { .. } => SI_VRAM_ERR_STALE_GENERATION,
        VramError::QuotaExceeded { .. } => SI_VRAM_ERR_QUOTA_EXCEEDED,
        VramError::LeaseConflict => SI_VRAM_ERR_LEASE_CONFLICT,
        VramError::Protected => SI_VRAM_ERR_PROTECTED,
        VramError::Busy => SI_VRAM_ERR_BUSY,
        VramError::InvalidState(_) => SI_VRAM_ERR_INVALID_STATE,
        VramError::NotReady => SI_VRAM_ERR_NOT_READY,
        VramError::NoFallback => SI_VRAM_ERR_NO_FALLBACK,
        VramError::Unsupported => SI_VRAM_ERR_UNSUPPORTED,
        VramError::Backend(_) => SI_VRAM_ERR_BACKEND,
        VramError::Store(_) => SI_VRAM_ERR_STORE,
        VramError::Internal(_) => SI_VRAM_ERR_INTERNAL,
    }
}

// ---------------------------------------------------------------------------
// C structs
// ---------------------------------------------------------------------------

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramPageKey {
    pub session_id: u32,
    pub layer: u32,
    pub kind: u32,
    pub logical_page: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramCopyReq {
    pub src_tier: u32,
    pub src_slot: u32,
    pub dst_tier: u32,
    pub dst_slot: u32,
    pub bytes: u64,
}

pub type SiVramAllocateFn =
    unsafe extern "C" fn(ud: *mut c_void, tier: u32, bytes: u64, out_slot: *mut u32) -> i32;
pub type SiVramDeallocateFn = unsafe extern "C" fn(ud: *mut c_void, tier: u32, slot: u32) -> i32;
pub type SiVramReadSlotFn = unsafe extern "C" fn(
    ud: *mut c_void,
    tier: u32,
    slot: u32,
    dst: *mut c_void,
    bytes: u64,
) -> i32;
pub type SiVramWriteSlotFn = unsafe extern "C" fn(
    ud: *mut c_void,
    tier: u32,
    slot: u32,
    src: *const c_void,
    bytes: u64,
) -> i32;
pub type SiVramBeginCopyFn =
    unsafe extern "C" fn(ud: *mut c_void, req: *const SiVramCopyReq, out_fence: *mut u64) -> i32;
pub type SiVramPollFenceFn =
    unsafe extern "C" fn(ud: *mut c_void, fence: u64, out_ready: *mut u32) -> i32;

/// Device adapter vtable injected by shallow-infra-memory.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct SiVramBackendOps {
    pub abi_version: u32,
    pub reserved0: u32,
    pub user_data: *mut c_void,
    pub allocate: Option<SiVramAllocateFn>,
    pub deallocate: Option<SiVramDeallocateFn>,
    pub read_slot: Option<SiVramReadSlotFn>,
    pub write_slot: Option<SiVramWriteSlotFn>,
    pub begin_copy: Option<SiVramBeginCopyFn>,
    pub poll_fence: Option<SiVramPollFenceFn>,
}

unsafe impl Send for SiVramBackendOps {}
unsafe impl Sync for SiVramBackendOps {}

struct CBridgeBackend {
    ops: SiVramBackendOps,
}

impl CBridgeBackend {
    fn err(&self, what: &str, code: i32) -> VramError {
        VramError::Backend(format!("C backend {what} returned {code}"))
    }
}

impl TierBackend for CBridgeBackend {
    fn name(&self) -> &str {
        "c-vram-backend"
    }

    fn allocate(&self, tier: MemoryTier, bytes: usize) -> Result<u32, VramError> {
        let f = self.ops.allocate.ok_or_else(|| self.err("allocate", -1))?;
        let mut slot = 0u32;
        let rc = unsafe { f(self.ops.user_data, tier.as_u32(), bytes as u64, &mut slot) };
        if rc != 0 {
            return Err(self.err("allocate", rc));
        }
        Ok(slot)
    }

    fn deallocate(&self, tier: MemoryTier, slot: u32) -> Result<(), VramError> {
        let f = self
            .ops
            .deallocate
            .ok_or_else(|| self.err("deallocate", -1))?;
        let rc = unsafe { f(self.ops.user_data, tier.as_u32(), slot) };
        if rc != 0 {
            return Err(self.err("deallocate", rc));
        }
        Ok(())
    }

    fn read_slot(&self, tier: MemoryTier, slot: u32, dst: &mut [u8]) -> Result<(), VramError> {
        let f = self
            .ops
            .read_slot
            .ok_or_else(|| self.err("read_slot", -1))?;
        let rc = unsafe {
            f(
                self.ops.user_data,
                tier.as_u32(),
                slot,
                dst.as_mut_ptr().cast::<c_void>(),
                dst.len() as u64,
            )
        };
        if rc != 0 {
            return Err(self.err("read_slot", rc));
        }
        Ok(())
    }

    fn write_slot(&self, tier: MemoryTier, slot: u32, src: &[u8]) -> Result<(), VramError> {
        let f = self
            .ops
            .write_slot
            .ok_or_else(|| self.err("write_slot", -1))?;
        let rc = unsafe {
            f(
                self.ops.user_data,
                tier.as_u32(),
                slot,
                src.as_ptr().cast::<c_void>(),
                src.len() as u64,
            )
        };
        if rc != 0 {
            return Err(self.err("write_slot", rc));
        }
        Ok(())
    }

    fn begin_copy(&self, req: CopyRequest) -> Result<FenceId, VramError> {
        let f = self
            .ops
            .begin_copy
            .ok_or_else(|| self.err("begin_copy", -1))?;
        let c_req = SiVramCopyReq {
            src_tier: req.src_tier.as_u32(),
            src_slot: req.src_slot,
            dst_tier: req.dst_tier.as_u32(),
            dst_slot: req.dst_slot,
            bytes: req.bytes as u64,
        };
        let mut fence = 0u64;
        let rc = unsafe { f(self.ops.user_data, &c_req, &mut fence) };
        if rc != 0 {
            return Err(self.err("begin_copy", rc));
        }
        Ok(fence)
    }

    fn poll_fence(&self, fence: FenceId) -> Result<FenceStatus, VramError> {
        let f = self
            .ops
            .poll_fence
            .ok_or_else(|| self.err("poll_fence", -1))?;
        let mut ready = 0u32;
        let rc = unsafe { f(self.ops.user_data, fence, &mut ready) };
        if rc != 0 {
            return Err(self.err("poll_fence", rc));
        }
        Ok(if ready != 0 {
            FenceStatus::Ready
        } else {
            FenceStatus::Pending
        })
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct SiVramStoreConfig {
    pub enabled: u32,
    /// 0 = Ephemeral, 1 = Relaxed, 2 = Strict.
    pub durability: u32,
    pub capacity_pages: u32,
    pub reserved0: u32,
    pub data_dir: *const c_char,
    pub namespace: *const c_char,
    pub space: *const c_char,
}

impl Default for SiVramStoreConfig {
    fn default() -> Self {
        Self {
            enabled: 0,
            durability: 0,
            capacity_pages: 0,
            reserved0: 0,
            data_dir: ptr::null(),
            namespace: ptr::null(),
            space: ptr::null(),
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct SiVramConfig {
    pub page_bytes: u64,
    pub hbm_bytes_limit: u64,
    pub host_ram_bytes_limit: u64,
    pub store_bytes_limit: u64,
    pub pinned_staging_bytes: u64,
    pub backend: *const SiVramBackendOps,
    pub store: SiVramStoreConfig,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramPageInfo {
    pub key: SiVramPageKey,
    pub page_id: u64,
    pub tier: u32,
    pub resident: u32,
    pub generation: u32,
    pub hbm_generation: u32,
    pub hbm_phys: u32,
    pub dirty: u32,
    pub pinned: u32,
    pub leased: u32,
    pub retiring: u32,
    pub bytes: u64,
    pub host_ram_ptr: *mut c_void,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramQuota {
    pub hbm_bytes_limit: u64,
    pub host_ram_bytes_limit: u64,
    pub store_bytes_limit: u64,
    pub pinned_staging_bytes: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramStats {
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
    pub pinned_staging_bytes: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramCopyRecord {
    pub present: u32,
    pub dirty: u32,
    pub slot: u32,
    pub reserved0: u32,
    pub generation: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramUlaEntry {
    pub page_id: u64,
    pub key: SiVramPageKey,
    pub generation: u32,
    pub reserved0: u32,
    pub hbm: SiVramCopyRecord,
    pub host_ram: SiVramCopyRecord,
    pub store: SiVramCopyRecord,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramTierPlacement {
    pub tier: u32,
    pub present: u32,
    pub slot: u32,
    pub reserved0: u32,
    pub offset: u64,
    pub bytes: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramObjectDesc {
    pub object_id: u64,
    pub session_id: u32,
    pub layer: u32,
    pub expert: u16,
    pub object_class: u16,
    pub policy: u32,
    pub mapping_kind: u8,
    pub quant: u8,
    pub reserved0: u16,
    pub alignment: u32,
    pub element_bytes: u64,
    pub logical_bytes: u64,
    pub generation: u32,
    pub reserved1: u32,
    pub ulacache_group: u64,
    pub tier_mask: u32,
    pub reserved2: u32,
    pub hbm: SiVramTierPlacement,
    pub host_ram: SiVramTierPlacement,
    pub store: SiVramTierPlacement,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramCatalogStats {
    pub objects: u64,
    pub resident_hbm: u64,
    pub resident_ram: u64,
    pub store_backed: u64,
    pub catalog_generation: u64,
    pub plan_calls: u64,
    pub failed_registrations: u64,
    pub hbm_bytes: u64,
    pub host_ram_bytes: u64,
    pub store_bytes: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiVramPteTableStats {
    pub publish_count: u64,
    pub commit_count: u64,
    pub begin_update_calls: u64,
    pub rejected_update_inflight: u64,
    pub rejected_update_pending_commit: u64,
    pub rejected_commit_not_ready: u64,
    pub rejected_commit_fence_pending: u64,
    pub rejected_commit_no_pending: u64,
}

// ABI layout assertions (64-bit targets) mirroring include/nexusdb_vram_engine.h.
#[cfg(target_pointer_width = "64")]
const _: () = {
    use std::mem::{offset_of, size_of};
    assert!(size_of::<SiVramPageKey>() == 16);
    assert!(size_of::<SiVramCopyReq>() == 24);
    assert!(size_of::<Pte>() == 16);
    assert!(size_of::<SiVramBackendOps>() == 64);
    assert!(offset_of!(SiVramBackendOps, user_data) == 8);
    assert!(offset_of!(SiVramBackendOps, allocate) == 16);
    assert!(size_of::<SiVramStoreConfig>() == 40);
    assert!(offset_of!(SiVramStoreConfig, data_dir) == 16);
    assert!(size_of::<SiVramConfig>() == 88);
    assert!(offset_of!(SiVramConfig, backend) == 40);
    assert!(offset_of!(SiVramConfig, store) == 48);
    assert!(size_of::<SiVramPageInfo>() == 80);
    assert!(offset_of!(SiVramPageInfo, bytes) == 64);
    assert!(offset_of!(SiVramPageInfo, host_ram_ptr) == 72);
    assert!(size_of::<SiVramQuota>() == 32);
    assert!(size_of::<SiVramStats>() == 104);
    assert!(size_of::<SiVramCopyRecord>() == 24);
    assert!(size_of::<SiVramUlaEntry>() == 104);
    assert!(size_of::<SiVramTierPlacement>() == 32);
    assert!(size_of::<SiVramObjectDesc>() == 168);
    assert!(offset_of!(SiVramObjectDesc, hbm) == 72);
    assert!(size_of::<SiVramCatalogStats>() == 80);
    assert!(size_of::<SiVramPteTableStats>() == 64);
};

// ---------------------------------------------------------------------------
// Handle wrapper
// ---------------------------------------------------------------------------

pub struct SiVramEngine {
    engine: VramEngine,
    last_error: Mutex<String>,
}

impl SiVramEngine {
    fn fail(&self, err: &VramError) -> i32 {
        if let Ok(mut e) = self.last_error.lock() {
            *e = err.to_string();
        }
        status_from_error(err)
    }

    fn fail_msg(&self, code: i32, msg: &str) -> i32 {
        if let Ok(mut e) = self.last_error.lock() {
            *e = msg.to_string();
        }
        code
    }

    fn record_ok(&self) {
        if let Ok(mut e) = self.last_error.lock() {
            e.clear();
        }
    }
}

pub struct SiVramPteTable {
    inner: Mutex<DoubleBufferedPteTable>,
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------

fn c_str_to_string(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    Some(
        unsafe { CStr::from_ptr(ptr) }
            .to_string_lossy()
            .into_owned(),
    )
}

fn key_from_c(k: SiVramPageKey) -> Result<PageKey, i32> {
    let kind = PageKind::from_u32(k.kind).ok_or(SI_VRAM_ERR_INVALID_ARGUMENT)?;
    Ok(PageKey::new(k.session_id, k.layer, kind, k.logical_page))
}

fn key_to_c(k: PageKey) -> SiVramPageKey {
    SiVramPageKey {
        session_id: k.session_id,
        layer: k.layer,
        kind: k.kind.as_u32(),
        logical_page: k.logical_page,
    }
}

fn info_to_c(info: &TierPageInfo) -> SiVramPageInfo {
    SiVramPageInfo {
        key: key_to_c(info.key),
        page_id: info.page_id,
        tier: info.tier.as_u32(),
        resident: u32::from(info.resident),
        generation: info.generation,
        hbm_generation: info.hbm_generation,
        hbm_phys: info.hbm_phys,
        dirty: u32::from(info.dirty),
        pinned: u32::from(info.pinned),
        leased: u32::from(info.leased),
        retiring: u32::from(info.retiring),
        bytes: info.bytes as u64,
        host_ram_ptr: info.host_ram_ptr as *mut c_void,
    }
}

fn quota_from_c(q: SiVramQuota) -> TierStoreQuota {
    TierStoreQuota {
        hbm_bytes_limit: q.hbm_bytes_limit as usize,
        host_ram_bytes_limit: q.host_ram_bytes_limit as usize,
        store_bytes_limit: q.store_bytes_limit as usize,
        pinned_staging_bytes: q.pinned_staging_bytes as usize,
    }
}

fn quota_to_c(q: &TierStoreQuota) -> SiVramQuota {
    SiVramQuota {
        hbm_bytes_limit: q.hbm_bytes_limit as u64,
        host_ram_bytes_limit: q.host_ram_bytes_limit as u64,
        store_bytes_limit: q.store_bytes_limit as u64,
        pinned_staging_bytes: q.pinned_staging_bytes as u64,
    }
}

fn stats_to_c(s: &TierStoreStats) -> SiVramStats {
    SiVramStats {
        pages: s.pages,
        hbm_pages: s.hbm_pages,
        host_ram_pages: s.host_ram_pages,
        store_pages: s.store_pages,
        hbm_generation_bumps: s.hbm_generation_bumps,
        page_generation_bumps: s.page_generation_bumps,
        promote_calls: s.promote_calls,
        demote_calls: s.demote_calls,
        lease_calls: s.lease_calls,
        cow_clones: s.cow_clones,
        savepoints: s.savepoints,
        failed_ops: s.failed_ops,
        pinned_staging_bytes: s.pinned_staging_bytes as u64,
    }
}

fn copy_record_to_c(r: CopyRecord) -> SiVramCopyRecord {
    SiVramCopyRecord {
        present: u32::from(r.present),
        dirty: u32::from(r.dirty),
        slot: r.slot,
        reserved0: 0,
        generation: r.generation,
    }
}

fn ula_to_c(e: &UlaCacheEntry) -> SiVramUlaEntry {
    SiVramUlaEntry {
        page_id: e.page_id,
        key: key_to_c(e.key),
        generation: e.generation,
        reserved0: 0,
        hbm: copy_record_to_c(e.hbm),
        host_ram: copy_record_to_c(e.host_ram),
        store: copy_record_to_c(e.store),
    }
}

fn placement_from_c(p: SiVramTierPlacement) -> Result<TierPlacement, i32> {
    let tier = MemoryTier::from_u32(p.tier).ok_or(SI_VRAM_ERR_INVALID_ARGUMENT)?;
    Ok(TierPlacement {
        tier,
        present: p.present != 0,
        slot: p.slot,
        offset: p.offset,
        bytes: p.bytes as usize,
    })
}

fn placement_to_c(p: &TierPlacement) -> SiVramTierPlacement {
    SiVramTierPlacement {
        tier: p.tier.as_u32(),
        present: u32::from(p.present),
        slot: p.slot,
        reserved0: 0,
        offset: p.offset,
        bytes: p.bytes as u64,
    }
}

fn desc_from_c(d: &SiVramObjectDesc) -> Result<ObjectDesc, i32> {
    let class = ObjectClass::from_u16(d.object_class).ok_or(SI_VRAM_ERR_INVALID_ARGUMENT)?;
    let mapping =
        super::types::MappingKind::from_u8(d.mapping_kind).ok_or(SI_VRAM_ERR_INVALID_ARGUMENT)?;
    let quant = QuantLayout::from_u8(d.quant).ok_or(SI_VRAM_ERR_INVALID_ARGUMENT)?;
    Ok(ObjectDesc {
        object_id: d.object_id,
        session_id: d.session_id,
        layer: d.layer,
        expert: d.expert,
        object_class: class,
        mapping_kind: mapping,
        policy: d.policy,
        quant,
        alignment: d.alignment,
        element_bytes: d.element_bytes as usize,
        logical_bytes: d.logical_bytes as usize,
        generation: d.generation,
        ulacache_group: d.ulacache_group,
        tier_mask: d.tier_mask,
        hbm: placement_from_c(d.hbm)?,
        host_ram: placement_from_c(d.host_ram)?,
        store: placement_from_c(d.store)?,
    })
}

fn desc_to_c(d: &ObjectDesc) -> SiVramObjectDesc {
    SiVramObjectDesc {
        object_id: d.object_id,
        session_id: d.session_id,
        layer: d.layer,
        expert: d.expert,
        object_class: d.object_class.as_u16(),
        policy: d.policy,
        mapping_kind: d.mapping_kind.as_u8(),
        quant: d.quant.as_u8(),
        reserved0: 0,
        alignment: d.alignment,
        element_bytes: d.element_bytes as u64,
        logical_bytes: d.logical_bytes as u64,
        generation: d.generation,
        reserved1: 0,
        ulacache_group: d.ulacache_group,
        tier_mask: d.tier_mask,
        reserved2: 0,
        hbm: placement_to_c(&d.hbm),
        host_ram: placement_to_c(&d.host_ram),
        store: placement_to_c(&d.store),
    }
}

fn stats_catalog_to_c(s: &CatalogStats) -> SiVramCatalogStats {
    SiVramCatalogStats {
        objects: s.objects,
        resident_hbm: s.resident_hbm,
        resident_ram: s.resident_ram,
        store_backed: s.store_backed,
        catalog_generation: s.catalog_generation,
        plan_calls: s.plan_calls,
        failed_registrations: s.failed_registrations,
        hbm_bytes: s.hbm_bytes as u64,
        host_ram_bytes: s.host_ram_bytes as u64,
        store_bytes: s.store_bytes as u64,
    }
}

fn pte_stats_to_c(s: &PteTableStats) -> SiVramPteTableStats {
    SiVramPteTableStats {
        publish_count: s.publish_count,
        commit_count: s.commit_count,
        begin_update_calls: s.begin_update_calls,
        rejected_update_inflight: s.rejected_update_inflight,
        rejected_update_pending_commit: s.rejected_update_pending_commit,
        rejected_commit_not_ready: s.rejected_commit_not_ready,
        rejected_commit_fence_pending: s.rejected_commit_fence_pending,
        rejected_commit_no_pending: s.rejected_commit_no_pending,
    }
}

unsafe fn engine_ref<'a>(engine: *mut SiVramEngine) -> Result<&'a SiVramEngine, i32> {
    if engine.is_null() {
        return Err(SI_VRAM_ERR_INVALID_ARGUMENT);
    }
    Ok(unsafe { &*engine })
}

unsafe fn write_out<T>(out: *mut T, value: T) -> Result<(), i32> {
    if out.is_null() {
        return Err(SI_VRAM_ERR_INVALID_ARGUMENT);
    }
    unsafe { out.write(value) };
    Ok(())
}

fn tier_from_c(tier: u32) -> Result<MemoryTier, i32> {
    MemoryTier::from_u32(tier).ok_or(SI_VRAM_ERR_INVALID_ARGUMENT)
}
