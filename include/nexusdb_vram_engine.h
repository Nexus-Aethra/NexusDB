/* NexusDB virtual-VRAM engine — stable pure-C ABI v0.
 *
 * Consumed directly by the shallow-infra-memory device adapter (no Clevis
 * RPC, JSON or CLI).  Link against the standalone VRAM engine cdylib
 * (`nexusdb_vram_engine.dll` / `libnexusdb_vram_engine.so` from
 * `crates/vram_engine`); the embedded `nexusdb` crate no longer exports it.
 * All functions return SI_VRAM_OK (0) or a non-zero
 * SI_VRAM_ERR_* status; human-readable error text is available through
 * si_vram_engine_last_error().
 *
 * Status-code namespace: the SI_VRAM_ERR_* values below are NOT numerically
 * compatible with shallow-infra's si_memory_status_t (0..12, different
 * meanings).  An explicit translation layer is required; never pass raw
 * status values across the boundary.
 *
 * Thread safety: an engine handle is internally synchronized; multiple
 * threads may call into the same handle.  Handles must be destroyed exactly
 * once.  Opaque pointers returned from active_table/device_buffer are valid
 * until the next mutating call on that PTE table.
 *
 * Lifecycle / ownership: si_vram_engine_destroy() best-effort releases all
 * residual backend slots and Store pages (retrying failed frees) and owns no
 * page enumeration in v0; real pool adapters should reset their pool on
 * teardown.  Do not use page ids after destroy.
 *
 * Contract notes for v0:
 *  - setBackingStore/backingStore (tier_store.hpp) have no separate exports:
 *    the Store tier is built internally from si_vram_config_t.store over
 *    PageStore/PageSpace (C1, to be confirmed by memory-side owner).
 *  - Double-buffered PTE commit takes only compute_fence_ready; there is no
 *    asynchronous H2D upload-event parameter in v0 (C2, phase-2 ABI).
 *  - Struct layouts are field-level convertible to shallow-infra-memory but
 *    not binary-compatible (ObjectDesc 168 bytes etc.); use conversions.
 *
 * Hot-path rule: this ABI is control-plane only (token boundaries, prefetch,
 * predictor).  It is never called per token by GPU kernels.
 */
#ifndef NEXUSDB_VRAM_ENGINE_H
#define NEXUSDB_VRAM_ENGINE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---- status codes ------------------------------------------------------- */
#define SI_VRAM_OK 0
#define SI_VRAM_ERR_INVALID_ARGUMENT 1
#define SI_VRAM_ERR_NOT_FOUND 2
#define SI_VRAM_ERR_ALREADY_EXISTS 3
#define SI_VRAM_ERR_UNMAPPED 4
#define SI_VRAM_ERR_STALE_GENERATION 5
#define SI_VRAM_ERR_QUOTA_EXCEEDED 6
#define SI_VRAM_ERR_LEASE_CONFLICT 7
#define SI_VRAM_ERR_PROTECTED 8
#define SI_VRAM_ERR_BUSY 9
#define SI_VRAM_ERR_INVALID_STATE 10
#define SI_VRAM_ERR_NOT_READY 11
#define SI_VRAM_ERR_NO_FALLBACK 12
#define SI_VRAM_ERR_UNSUPPORTED 13
#define SI_VRAM_ERR_BACKEND 14
#define SI_VRAM_ERR_STORE 15
#define SI_VRAM_ERR_INTERNAL 16

/* ---- frozen enums ------------------------------------------------------- */
#define SI_VRAM_TIER_HBM 0u
#define SI_VRAM_TIER_HOST_RAM 1u
#define SI_VRAM_TIER_STORE 2u

#define SI_VRAM_PAGE_KIND_KV 0u
#define SI_VRAM_PAGE_KIND_INDEXER 1u
#define SI_VRAM_PAGE_KIND_GDN 2u
#define SI_VRAM_PAGE_KIND_PLE 3u
#define SI_VRAM_PAGE_KIND_MTP 4u

#define SI_VRAM_OBJECT_MODEL_PARAM_RESIDENT 0u
#define SI_VRAM_OBJECT_EXPERT_PARAM 1u
#define SI_VRAM_OBJECT_RUNTIME_STATE 2u
#define SI_VRAM_OBJECT_LOOKUP_TABLE 3u

#define SI_VRAM_MAPPING_EXTENT_MAP 0u
#define SI_VRAM_MAPPING_SEGMENT_TABLE 1u
#define SI_VRAM_MAPPING_PAGE_TABLE 2u
#define SI_VRAM_MAPPING_HOST_MMAP 3u

#define SI_VRAM_QUANT_NONE 0u
#define SI_VRAM_QUANT_F16 1u
#define SI_VRAM_QUANT_BF16 2u
#define SI_VRAM_QUANT_Q8_0 3u
#define SI_VRAM_QUANT_Q4_K 4u
#define SI_VRAM_QUANT_Q5_K 5u
#define SI_VRAM_QUANT_Q6_K 6u
#define SI_VRAM_QUANT_OTHER 7u

#define SI_VRAM_PTE_VALID (1u << 0)
#define SI_VRAM_PTE_DIRTY (1u << 1)
#define SI_VRAM_PTE_LOADING (1u << 2)
#define SI_VRAM_PTE_PINNED (1u << 3)
#define SI_VRAM_INVALID_PAGE 0xFFFFFFFFu

/* ---- value types -------------------------------------------------------- */
typedef struct si_vram_page_key {
    uint32_t session_id;
    uint32_t layer;
    uint32_t kind;         /* SI_VRAM_PAGE_KIND_* */
    uint32_t logical_page;
} si_vram_page_key_t;

typedef struct si_vram_copy_req {
    uint32_t src_tier;     /* SI_VRAM_TIER_HBM / HOST_RAM */
    uint32_t src_slot;
    uint32_t dst_tier;
    uint32_t dst_slot;
    uint64_t bytes;
} si_vram_copy_req_t;

typedef struct si_vram_pte {
    uint32_t phys_page;
    uint32_t generation;
    uint32_t flags;        /* SI_VRAM_PTE_* */
    uint32_t kind;         /* SI_VRAM_PAGE_KIND_* */
} si_vram_pte_t;

/* ---- injectable HBM/Host-RAM device adapter vtable ---------------------- */
/* allocate/deallocate/read_slot/write_slot/begin_copy/poll_fence return 0 on
 * success and non-zero on error.  poll_fence sets *out_ready = 1 when the
 * fence completed, 0 while pending; returning non-zero reports a failed copy
 * and the engine rolls the pending transition back fail-closed.
 * begin_copy must not copy Store tier slots (HBM<->HostRam only). */
#define SI_VRAM_BACKEND_ABI_VERSION 0u

typedef struct si_vram_backend_ops {
    uint32_t abi_version;  /* must be SI_VRAM_BACKEND_ABI_VERSION */
    uint32_t reserved0;
    void * user_data;
    int (*allocate)(void * ud, uint32_t tier, uint64_t bytes, uint32_t * out_slot);
    int (*deallocate)(void * ud, uint32_t tier, uint32_t slot);
    int (*read_slot)(void * ud, uint32_t tier, uint32_t slot, void * dst, uint64_t bytes);
    int (*write_slot)(void * ud, uint32_t tier, uint32_t slot,
                      const void * src, uint64_t bytes);
    int (*begin_copy)(void * ud, const si_vram_copy_req_t * req, uint64_t * out_fence);
    int (*poll_fence)(void * ud, uint64_t fence, uint32_t * out_ready);
} si_vram_backend_ops_t;

typedef struct si_vram_store_config {
    uint32_t enabled;
    uint32_t durability;      /* 0 Ephemeral, 1 Relaxed, 2 Strict */
    uint32_t capacity_pages;
    uint32_t reserved0;
    const char * data_dir;    /* NULL for ephemeral */
    const char * namespace_name; /* NULL -> "vram" */
    const char * space_name;     /* NULL -> "pages" */
} si_vram_store_config_t;

typedef struct si_vram_config {
    uint64_t page_bytes;          /* fixed logical page size */
    uint64_t hbm_bytes_limit;     /* 0 = unlimited */
    uint64_t host_ram_bytes_limit;/* 0 = unlimited */
    uint64_t store_bytes_limit;   /* 0 = unlimited */
    uint64_t pinned_staging_bytes;/* 0 = unlimited (C ABI passes through as-is) */
    const si_vram_backend_ops_t * backend;
    si_vram_store_config_t store;
} si_vram_config_t;

/* retiring=1 means a fence-bound lease release is awaiting si_vram_poll();
 * the page remains protected (InUse) and all mutation/rollback/snapshot
 * operations fail closed until retirement completes or the fence fails. */
typedef struct si_vram_page_info {
    si_vram_page_key_t key;
    uint64_t page_id;
    uint32_t tier;
    uint32_t resident;
    uint32_t generation;
    uint32_t hbm_generation;
    uint32_t hbm_phys;
    uint32_t dirty;
    uint32_t pinned;
    uint32_t leased;
    uint32_t retiring;    /* 1 while fence-bound HBM retirement awaits poll() */
    uint64_t bytes;
    void * host_ram_ptr;  /* 0 when not exposed */
} si_vram_page_info_t;

typedef struct si_vram_quota {
    uint64_t hbm_bytes_limit;
    uint64_t host_ram_bytes_limit;
    uint64_t store_bytes_limit;
    uint64_t pinned_staging_bytes;
} si_vram_quota_t;

typedef struct si_vram_stats {
    uint64_t pages;
    uint64_t hbm_pages;
    uint64_t host_ram_pages;
    uint64_t store_pages;
    uint64_t hbm_generation_bumps;
    uint64_t page_generation_bumps;
    uint64_t promote_calls;
    uint64_t demote_calls;
    uint64_t lease_calls;
    uint64_t cow_clones;
    uint64_t savepoints;
    uint64_t failed_ops;
    uint64_t pinned_staging_bytes;
} si_vram_stats_t;

typedef struct si_vram_copy_record {
    uint32_t present;
    uint32_t dirty;
    uint32_t slot;
    uint32_t reserved0;
    uint64_t generation;
} si_vram_copy_record_t;

typedef struct si_vram_ula_entry {
    uint64_t page_id;
    si_vram_page_key_t key;
    uint32_t generation;
    uint32_t reserved0;
    si_vram_copy_record_t hbm;
    si_vram_copy_record_t host_ram;
    si_vram_copy_record_t store;
} si_vram_ula_entry_t;

typedef struct si_vram_tier_placement {
    uint32_t tier;
    uint32_t present;
    uint32_t slot;
    uint32_t reserved0;
    uint64_t offset;
    uint64_t bytes;
} si_vram_tier_placement_t;

typedef struct si_vram_object_desc {
    uint64_t object_id;
    uint32_t session_id;
    uint32_t layer;
    uint16_t expert;
    uint16_t object_class;
    uint32_t policy;
    uint8_t mapping_kind;
    uint8_t quant;
    uint16_t reserved0;
    uint32_t alignment;
    uint64_t element_bytes;
    uint64_t logical_bytes;
    uint32_t generation;
    uint32_t reserved1;
    uint64_t ulacache_group;
    uint32_t tier_mask;
    uint32_t reserved2;
    si_vram_tier_placement_t hbm;
    si_vram_tier_placement_t host_ram;
    si_vram_tier_placement_t store;
} si_vram_object_desc_t;

typedef struct si_vram_catalog_stats {
    uint64_t objects;
    uint64_t resident_hbm;
    uint64_t resident_ram;
    uint64_t store_backed;
    uint64_t catalog_generation;
    uint64_t plan_calls;
    uint64_t failed_registrations;
    uint64_t hbm_bytes;
    uint64_t host_ram_bytes;
    uint64_t store_bytes;
} si_vram_catalog_stats_t;

typedef struct si_vram_pte_table_stats {
    uint64_t publish_count;
    uint64_t commit_count;
    uint64_t begin_update_calls;
    uint64_t rejected_update_inflight;
    uint64_t rejected_update_pending_commit;
    uint64_t rejected_commit_not_ready;
    uint64_t rejected_commit_fence_pending;
    uint64_t rejected_commit_no_pending;
} si_vram_pte_table_stats_t;

/* ---- opaque handles ----------------------------------------------------- */
typedef struct si_vram_engine si_vram_engine_t;
typedef struct si_vram_pte_table si_vram_pte_table_t;

/* ---- lifecycle ---------------------------------------------------------- */
int si_vram_engine_create(const si_vram_config_t * config,
                          si_vram_engine_t ** out_engine);
int si_vram_engine_destroy(si_vram_engine_t * engine);
int si_vram_engine_last_error(si_vram_engine_t * engine, char * out_buf,
                              size_t buf_len);

/* ---- logical pages ------------------------------------------------------ */
int si_vram_ensure_page(si_vram_engine_t * engine,
                        const si_vram_page_key_t * key, uint64_t bytes,
                        si_vram_page_info_t * out_info);
int si_vram_lookup_page(si_vram_engine_t * engine,
                        const si_vram_page_key_t * key,
                        si_vram_page_info_t * out_info);
int si_vram_page_info(si_vram_engine_t * engine, uint64_t page_id,
                      si_vram_page_info_t * out_info);
int si_vram_drop_page(si_vram_engine_t * engine, uint64_t page_id);
int si_vram_write_page(si_vram_engine_t * engine, uint64_t page_id,
                       uint32_t expected_generation,
                       uint32_t has_expected_generation,
                       const void * data, uint64_t len,
                       si_vram_page_info_t * out_info);
int si_vram_read_page(si_vram_engine_t * engine, uint64_t page_id,
                      uint32_t expected_generation,
                      uint32_t has_expected_generation,
                      void * dst, uint64_t len);
int si_vram_mark_dirty(si_vram_engine_t * engine, uint64_t page_id,
                       uint32_t tier, uint32_t expected_generation,
                       uint32_t has_expected_generation,
                       si_vram_page_info_t * out_info);

/* ---- tier movement / poll ----------------------------------------------- */
int si_vram_promote_page(si_vram_engine_t * engine, uint64_t page_id,
                         uint32_t target_tier,
                         si_vram_page_info_t * out_info);
int si_vram_demote_page(si_vram_engine_t * engine, uint64_t page_id,
                        uint32_t from_tier,
                        si_vram_page_info_t * out_info);
/* Non-blocking; retries orphaned frees.  Deferred retire/deallocate errors are
 * returned as SI_VRAM_ERR_BACKEND with text in last_error. */
int si_vram_poll(si_vram_engine_t * engine, uint64_t * out_completed);

/* ---- lease / generation / protection ------------------------------------ */
int si_vram_acquire_lease(si_vram_engine_t * engine, uint64_t page_id,
                          uint32_t * out_generation);
/* has_fence!=0 requires non-zero fence.  With a fence the HBM copy is retired
 * only by si_vram_poll() after the fence is ready; until then the page is
 * protected (retiring=1) and content/ownership mutations, rollback and
 * snapshot creation fail closed (pin/set_in_use still allowed and defer
 * retirement).  A fence on a page with no HBM copy is ignored.  A failed fence
 * keeps the copy, clears retiring and is reported by poll(). */
int si_vram_release_lease(si_vram_engine_t * engine, uint64_t page_id,
                          uint32_t generation, uint32_t has_fence,
                          uint64_t fence);
int si_vram_page_generation(si_vram_engine_t * engine, uint64_t page_id,
                            uint32_t * out_generation);
int si_vram_pin_page(si_vram_engine_t * engine, uint64_t page_id,
                     si_vram_page_info_t * out_info);
int si_vram_unpin_page(si_vram_engine_t * engine, uint64_t page_id,
                       si_vram_page_info_t * out_info);
int si_vram_set_in_use(si_vram_engine_t * engine, uint64_t page_id,
                       uint32_t in_use, si_vram_page_info_t * out_info);

/* ---- savepoints / COW --------------------------------------------------- */
/* Creation is refused (Busy) while any op is pending, (LeaseConflict) with an
 * active/retiring lease, (Protected) with in_use pages, and (InvalidState)
 * beyond 16 savepoints.  Rollback is atomic, reuses existing Store pages in
 * place (backing up first) so full Store capacity does not block it, and keeps
 * the target savepoint.  release removes only the named savepoint. */
int si_vram_create_savepoint(si_vram_engine_t * engine, uint64_t * out_id);
int si_vram_rollback_to_savepoint(si_vram_engine_t * engine, uint64_t id);
int si_vram_release_savepoint(si_vram_engine_t * engine, uint64_t id);
int si_vram_cow_clone_page(si_vram_engine_t * engine, uint64_t page_id,
                           uint64_t * out_clone_page_id);

/* ---- quota / stats / store lifecycle ------------------------------------ */
int si_vram_get_quota(si_vram_engine_t * engine, si_vram_quota_t * out_quota);
int si_vram_set_quota(si_vram_engine_t * engine,
                      const si_vram_quota_t * quota);
int si_vram_stats(si_vram_engine_t * engine, si_vram_stats_t * out_stats);
int si_vram_ula_entry(si_vram_engine_t * engine, uint64_t page_id,
                      si_vram_ula_entry_t * out_entry);
int si_vram_flush_store(si_vram_engine_t * engine);
int si_vram_checkpoint_store(si_vram_engine_t * engine);

/* ---- residency catalog -------------------------------------------------- */
int si_vram_register_object(si_vram_engine_t * engine,
                            const si_vram_object_desc_t * desc,
                            uint64_t * out_object_id);
int si_vram_update_object(si_vram_engine_t * engine,
                          const si_vram_object_desc_t * desc);
int si_vram_lookup_object(si_vram_engine_t * engine, uint64_t object_id,
                          si_vram_object_desc_t * out_desc);
/* Multiple natural-key matches return the smallest object id (uniqueness is
 * not enforced in v0; out_found is written before out_object_id is checked). */
int si_vram_find_object(si_vram_engine_t * engine, uint16_t object_class,
                        uint32_t session_id, uint32_t layer,
                        uint64_t * out_object_id, uint32_t * out_found);
int si_vram_remove_object(si_vram_engine_t * engine, uint64_t object_id);
/* v0 validates/accounts only and returns OK; it does not emit a migration
 * plan yet (phase 2). */
int si_vram_plan_residency(si_vram_engine_t * engine);
int si_vram_catalog_stats(si_vram_engine_t * engine,
                          si_vram_catalog_stats_t * out_stats);

/* ---- double-buffered PTE table ------------------------------------------ */
int si_vram_pte_table_create(uint32_t num_logical_pages,
                             si_vram_pte_table_t ** out_table);
int si_vram_pte_table_destroy(si_vram_pte_table_t * table);
int si_vram_pte_table_begin_update(si_vram_pte_table_t * table);
int si_vram_pte_table_set_pte(si_vram_pte_table_t * table,
                              uint32_t logical_page,
                              const si_vram_pte_t * pte);
int si_vram_pte_table_clear_pte(si_vram_pte_table_t * table,
                                uint32_t logical_page);
int si_vram_pte_table_publish(si_vram_pte_table_t * table);
/* v0 gates only on compute_fence_ready (no upload-event parameter, C2). */
int si_vram_pte_table_commit_generation(si_vram_pte_table_t * table,
                                        uint32_t compute_fence_ready,
                                        uint32_t * out_generation);
int si_vram_pte_table_cancel_update(si_vram_pte_table_t * table);
int si_vram_pte_table_active_generation(si_vram_pte_table_t * table,
                                        uint32_t * out_generation);
int si_vram_pte_table_active_buffer_index(si_vram_pte_table_t * table,
                                          uint32_t * out_index);
int si_vram_pte_table_active_table(si_vram_pte_table_t * table,
                                   const si_vram_pte_t ** out_pte_table,
                                   uint32_t * out_len);
int si_vram_pte_table_device_buffer(si_vram_pte_table_t * table,
                                    uint32_t buffer_index,
                                    const si_vram_pte_t ** out_pte_table,
                                    uint32_t * out_len);
int si_vram_pte_table_stats(si_vram_pte_table_t * table,
                            si_vram_pte_table_stats_t * out_stats);

/* Pure device-side lookup helpers (fail-closed: SI_VRAM_INVALID_PAGE).
 * A non-empty page_generations slice shorter than the physical index also
 * fails closed; an empty/NULL slice skips the generation check. */
uint32_t si_vram_device_lookup(const si_vram_pte_t * table,
                               uint32_t num_logical_pages,
                               uint32_t logical_page,
                               const uint32_t * page_generations,
                               uint32_t num_phys_pages,
                               uint32_t expected_kind, uint32_t check_kind);
si_vram_pte_t si_vram_make_pte(uint32_t phys_page, uint32_t generation,
                               uint32_t kind, uint32_t flags);

#ifdef __cplusplus
}
#endif

#endif /* NEXUSDB_VRAM_ENGINE_H */