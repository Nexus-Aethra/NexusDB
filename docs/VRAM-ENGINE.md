# Virtual VRAM Engine (Stage 1)

Status: merged into `main` and isolated in the standalone
`nexusdb_vram_engine` workspace crate (`crates/vram_engine/`). Additive:
existing `Db` / `Table` / `PageStore` / PLE APIs are unchanged; the engine
lives in `crates/vram_engine/src/` and reuses `crates/page_space/src/` as its
Store tier.

The engine is the NexusDB-side control plane for Shallow Infra stage 3
"virtual VRAM": one logical page authority, a residency catalog for every
model/runtime object class, and an HBM <-> Host RAM <-> Store tier manager.
It owns no GPU driver calls, no model constants and no per-token hot-path
state; the shallow-infra-memory device adapter supplies physical HBM/Host RAM
slots and copies through a small C vtable.

Out of scope for this phase: real HIP/H2D/D2H implementation (provided by
shallow-infra-memory), proactive eviction/prefetch orchestration, persisting
the logical page table across process restarts, and full `PlanResidency`
migration decisions. See [Unimplemented / phase 2](#unimplemented--phase-2).

## Module layout

| Path | Responsibility |
| --- | --- |
| `crates/vram_engine/src/types.rs` | `MemoryTier`, `PageKind`, `PageKey`, `PageState`, `ObjectClass`, `MappingKind`, `ObjectDesc`, `TierPlacement`, policy bits, `TierStoreQuota`, `TierStoreStats`, `UlaCacheEntry`, `VramError` |
| `crates/vram_engine/src/backend.rs` | Injectable `TierBackend` trait for HBM/Host RAM (`allocate`/`deallocate`/`read_slot`/`write_slot`/`begin_copy`/`poll_fence`), plus `MockTierBackend` for tests |
| `crates/vram_engine/src/store_tier.rs` | Store tier adapter over `PageStore` + `PageSpace` (ephemeral / relaxed / strict) |
| `crates/vram_engine/src/pte.rs` | 16-byte `Pte`, `DoubleBufferedPteTable`, fail-closed `device_lookup` |
| `crates/vram_engine/src/catalog.rs` | `Catalog`/`ResidencyCatalog`: register/update/lookup/find/remove/plan/stats |
| `crates/vram_engine/src/engine/mod.rs` | `VramEngine` public API, config, page/op state, stats |
| `crates/vram_engine/src/engine/ops.rs` | Page info/quota/generation checks, read/write/mark_dirty/drop |
| `crates/vram_engine/src/engine/tier_move.rs` | `promote_locked` / `demote_locked` |
| `crates/vram_engine/src/engine/async_ops.rs` | `poll_locked`: fence polling, op completion, rollback |
| `crates/vram_engine/src/engine/savepoint.rs` | Savepoint snapshot/rollback and `cow_clone_locked` |
| `crates/vram_engine/src/ffi/` | Stable pure-C ABI v0 (`SiVramEngine`, `SiVramBackendOps`, PTE/catalog entry points) |
| `include/nexusdb_vram_engine.h` | C header for the ABI above (callable directly by shallow-infra-memory) |

The engine lives in its own workspace crate `crates/vram_engine`
(`nexusdb_vram_engine`, `crate-type = ["rlib", "cdylib"]`), which depends
only on the `page_space` crate. The embedded `nexusdb` crate is rlib-only and
does not depend on the VRAM engine, so regular storage builds never compile
or link it. The C ABI artifact is `nexusdb_vram_engine.dll` on Windows and
`libnexusdb_vram_engine.so` on Linux.

## Object model and catalog

Logical pages are keyed by `PageKey { session_id, layer, kind, logical_page }`
with `PageKind ∈ {Kv, Indexer, Gdn, Ple, Mtp}` (order frozen with
shallow-infra-memory `page_types.hpp`). Each logical page has a monotonically
increasing `generation` (wraps to 1, never 0) and up to one copy per tier.

Residency catalog entries (`ObjectDesc`) describe every object class:

- `ObjectClass`: `ModelParamResident`, `ExpertParam`, `RuntimeState`, `LookupTable`.
- `MappingKind`: `ExtentMap`, `SegmentTable`, `PageTable`, `HostMmap`.
- Policies (bits): `PINNED`, `SEGMENT_PREFETCH`, `PAGE_LRU`, `PERSISTENT`,
  `ULA_CACHE_LINKED`, `HOST_MMAP_CACHED`.
- Defaults per class: `ModelParamResident` → `ExtentMap` + `PINNED`;
  `ExpertParam` → `SegmentTable` + `SEGMENT_PREFETCH` (needs no UlaCache
  group); `RuntimeState` → `PageTable` + `PAGE_LRU|ULA_CACHE_LINKED`;
  `LookupTable` → `HostMmap` + `HOST_MMAP_CACHED|ULA_CACHE_LINKED`.
- Coherence rules enforced on register/update (`object_desc_coherent`, mirrored
  from memory `residency_catalog.hpp`): class/mapping match; `logical_bytes > 0`;
  alignment power-of-two and non-zero; `element_bytes` must divide
  `logical_bytes`; non-empty tier mask; `Store` tier requires `PERSISTENT`;
  `ULA_CACHE_LINKED` requires a non-zero `ulacache_group`; `SEGMENT_PREFETCH`
  is only valid for `ExpertParam`; `LookupTable` cannot be `PINNED` without HBM.
  Failures increment `failed_registrations` and leave the catalog untouched.
- IDs: caller may pass `object_id != 0`; `0` auto-allocates an odd id. Duplicate
  ids return `AlreadyExists`. `find_object(class, session_id, layer)` returns the
  matching id for class-indexed lookup; `catalog_stats()` aggregates object
  count, residency per tier, bytes per tier, plan calls and failed registrations.
- `plan_residency()` currently validates the catalog and increments `plan_calls`;
  it does not yet schedule migrations.

## Page state machine and invariants

`PageState` has 8 states in the frozen order of `page_types.hpp`: `Free`,
`Reserved`, `Loading`, `Ready`, `InUse`, `Pinned`, `Spilling`, `Evicting`.
When no async op is in flight, `recompute_state` derives `Pinned`/`InUse`/
`Ready`/`Reserved` from flags and resident copies; while an op is pending the
state stays `Loading`/`Spilling`/`Evicting`. `Free` is the initial/dropped
state (dropped pages are removed from the table). Observable transitions:

- `Reserved` — no tier copy yet (`ensure_page` creates this state).
- `Loading` — async promote (HBM from RAM, RAM from Store, ...) in flight.
- `Spilling` — Store write in flight.
- `Evicting` — demotion/free of a tier copy in flight.
- `Ready` — at least one copy resident and no pending op, no lease/pin/in-use.
- `InUse` — `lease_count > 0` or `in_use` flag set (GPU/compute reader active).
- `Pinned` — explicit pin (non-evictable resident page).

Rules enforced fail-closed on every mutating call (`ensure_mutable`):

1. A page with an op in flight returns `Busy`.
2. A leased page returns `LeaseConflict`.
3. A pinned or in-use page returns `Protected`.
4. Mutating calls optionally take `expected_generation`; mismatch returns
   `StaleGeneration { expected, actual }` without changing state.
5. A promote/demote/write/mark_dirty/drop/cow/rollback failure never leaves a
   temporary slot allocated or staging quota consumed; Store pages are freed
   through `PageSpace::free` and WAL/page-store semantics stay authoritative.

Copy consistency invariant: whenever two memory copies exist (HBM + Host RAM),
they contain identical bytes; content changes (`write_page`, `mark_dirty`)
free the other memory copies and mark an existing Store copy stale (`dirty`).
A dirty copy is only dropped after another copy has been written (Store
writeback) or the op is explicitly rolled back.

`UlaCacheEntry` exposes, for one logical page across all three tiers:
`present`, `slot`, `dirty`, `generation` per tier plus the page generation.
`TierPageInfo` exposes the current primary tier, dirty/pinned/leased flags,
generation, HBM slot (`INVALID_PAGE` when absent) and bytes.

## Async tier movement, fences, and double-buffered PTEs

`promote_page(page_id, target)` and `demote_page(page_id, from_tier)`:

- Allocate a fresh destination slot (never overwrite a live copy in place).
- Submit a copy via `TierBackend::begin_copy(CopyRequest)` → `FenceId`, mark
  the page pending (`Loading`/`Evicting`/`Spilling`), record
  `staging_bytes` against `pinned_staging_bytes`.
- `poll()` checks pending fences (`FenceStatus::Ready/Pending`), validates
  page generation (stale completion is cancelled fail-closed), then either:
  - completes: installs the new copy, frees replaced slots, advances page /
    HBM copy generation, clears pending, recomputes state; or
  - rolls back: frees temporary slots, restores prior copy metadata, increments
    `failed_ops`, clears pending. `Backend`/`Store` errors during begin return
    immediately without changing state.
- `poll()` returns the number of pending operations removed (completed or
  failed). It is non-blocking and idempotent.
- Dirty demote without a Host RAM fallback returns `NoFallback`; dirty Host RAM
  demote writes back to a Store page when Store is configured (otherwise
  `NoFallback`).
- Lease release accepts an optional compute `fence` (non-zero): a pending
  retire record is installed and the page stays protected (`InUse`,
  `TierPageInfo::retiring = true`, `fence_retiring` guard) until `poll()`
  observes the fence ready and demotes/frees the HBM copy. While retiring,
  write/drop/demote/promote/rollback/snapshot entries fail closed
  (`LeaseConflict`; `create_savepoint` returns `LeaseConflict`, `hbm_pte`
  returns `Busy`), `pin_page`/`set_in_use` are still accepted and defer
  retirement until cleared, and a new fence-bound release is refused (`Busy`);
  a non-fence lease release may still drain remaining leases. A fence passed
  for a page with no HBM copy is ignored (lease releases immediately).
  A failed retire fence leaves the HBM copy intact,
  clears the retiring guard, increments `failed_ops`, and surfaces the error
  via `VramEngine::take_poll_error()` / `si_vram_poll` last error. A failed
  retire is not silently dropped.

`DoubleBufferedPteTable` publishes a page table for device lookup:

- `begin_update()` → edit inactive buffer (`set_pte`/`clear_pte`) → `publish()`
  → `commit_generation(compute_fence_ready)`; commit is refused (`NotReady`)
  until the compute fence is ready, and while a publish is pending another
  update is refused (`Busy`).
- `device_lookup(table, num_logical_pages, logical_page, page_generations,
  num_phys_pages, expected_kind)` validates PTE `VALID`/`LOADING` flags,
  physical page range, matching page generation, and optional page kind
  (`PageKind::Kv` etc.); any mismatch returns `INVALID_PAGE` (0xFFFF_FFFF).
- `VramEngine::hbm_pte(page_id)` builds the active HBM PTE (returns `Unmapped`
  when no HBM copy exists, `Busy` while an op is pending/retiring). The device
  adapter reads the published PTE table without calling back into the engine
  on the hot path.
- `device_lookup` fails closed on a non-empty generation slice that is shorter
  than the physical index; an empty slice (NULL in C) skips the generation
  check (matching the C++ `page_generation && ...` fast-path convention).
- `hbm_pte` returns `Busy` while an op is pending or a fence-bound retirement
  is in progress (`fence_retiring`).

## Quotas, leases, savepoints and COW

- `TierStoreQuota`: `hbm_bytes_limit`, `host_ram_bytes_limit`,
  `store_bytes_limit`, `pinned_staging_bytes`; `0` means unlimited. Usage is
  tracked exactly per tier; `set_quota` refuses lowering below current usage
  with `QuotaExceeded`. `pinned_staging_bytes` is the in-flight staging budget
  (`usage.staging`), released on completion or rollback.
- `acquire_lease(page_id)` returns the page generation and marks the page
  `InUse`; `release_lease(page_id, generation, fence)` requires the matching
  generation and rejects stale/wrong generation, missing lease, or wrong fence
  state fail-closed.
- `pin_page`/`unpin_page` and `set_in_use` protect a page against
  demote/drop/write/rollback. Pins are explicit and must be released by the
  caller; they are accounted against the caller's tier budgets (see
  `memory/include/shallow_infra/memory/tier_store.hpp` for the narrow-memory
  pin contract: pinned pages are never evicted by the manager and count toward
  quota).
- Savepoints (`create_savepoint` / `rollback_to_savepoint` /
  `release_savepoint`) snapshot page metadata and copy bytes from all present
  tiers. Creation is refused while any op is in flight (`Busy`), while any
  page has an active lease/retiring fence (`LeaseConflict`) or `in_use`
  (`Protected`), and once 16 savepoints exist (`InvalidState`). Rollback
  validates every page is mutable (no lease/retiring/pin/in-use/pending),
  reuses existing Store pages in place (backing them up first) while
  pre-allocating fresh HBM/RAM copies and any missing Store pages, then
  atomically restores the snapshot, removes pages created after the savepoint,
  advances generations, and keeps the target savepoint active (dropping only
  later savepoints). Allocation/write failure aborts without mutating state
  (best-effort cleanup, orphans tracked on deallocate failure). A failing
  `FreeStore` completion keeps `page.store` metadata, clears pending, bumps
  `failed_ops` and exposes the error (the copy stays referenced and is retried
  by the next `drop_page` or `demote_page(Store)`; `flush_store` only flushes
  the Store, it does not retry `store.free`). This phase
  stores eager copies (not shared COW extents) — semantics are correct, cost
  is O(bytes).
- `release_savepoint` removes only the named savepoint (later savepoints are
  retained; unlike an implicit stack truncate).
- `cow_clone_page(page_id)` deep-copies all present tier copies to a new page
  id; the clone is dropped/accessed by id and never hijacks the original
  `PageKey` lookup (it shares the source `PageKey` value but is not inserted
  into `key_index`; lookup by key returns the original).

## Store tier reuse (PageStore / PageSpace / PLE)

`StoreTier` binds to `crate::page_space::{PageStore, PageSpace}`:

- Page size must match a `PageClass` (4K/8K/16K/32K); namespaces/spaces are
  created on open; capacity comes from `StoreTierConfig::capacity_pages`.
- `ephemeral(capacity)` uses `PageStoreOptions::ephemeral()` (no files, no
  WAL, no fsync); `persistent(data_dir, durability, capacity)` supports
  `Durability::Relaxed` (WAL, explicit `flush_store`) and `Strict` (WAL +
  fsync on write). `PageStore` owns WAL, page allocation, leases, atomic
  batches, savepoints and checkpointing; the VRAM engine does not reimplement
  WAL or page storage.
- Store spill/load goes through `PageSpace::write_from`/`read_into`; freeing a
  Store copy calls `PageSpace::free` only after the page is no longer
  referenced. `flush_store`/`checkpoint_store`/`store_durability` expose the
  explicit durability points. Existing PLE support continues to use the same
  `PageSpace`; no PLE layout changes are made in this phase.

## C ABI and FFI boundary

Header: `include/nexusdb_vram_engine.h`; symbols from
`nexusdb_vram_engine::ffi`. The C ABI is the only integration surface for
shallow-infra-memory (direct calls, no Clevis RPC, JSON, or CLI):

- `SiVramConfig` carries `page_bytes`, quota fields, optional Store config
  (`enabled`, durability 0/1/2, capacity, data_dir/namespace/space) and a
  pointer to `SiVramBackendOps`.
- `SiVramBackendOps`: `allocate`, `deallocate`, `read_slot`, `write_slot`,
  `begin_copy`, `poll_fence` + `user_data`; `abi_version` must be `0`.
  Implementations return 0 on success, non-zero maps to `SI_VRAM_ERR_BACKEND`.
  `poll_fence` writes `*out_ready = 1` when complete, 0 while pending.
- Handle functions cover engine lifecycle (`si_vram_engine_create/destroy`,
  `last_error`), page operations (`ensure/lookup/page_info/drop/write/read/
  mark_dirty/promote/demote/poll`), leases/protection (`acquire_lease/
  release_lease/page_generation/pin/unpin/set_in_use`), savepoints/COW
  (`create/rollback/release/cow_clone`), quota/stats/UlaCache/store
  (`get_quota/set_quota/stats/ula_entry/flush_store/checkpoint_store`),
  catalog (`register/update/lookup/find/remove/plan/catalog_stats`), and PTE
  tables (`pte_table_*`, `device_lookup`, `make_pte`).
- Error codes (`SI_VRAM_OK=0` … `SI_VRAM_ERR_INTERNAL=16`) mirror
  `VramError`; every failure writes a message retrievable via
  `si_vram_engine_last_error` (cleared on success). These numeric values are
  **not** wire-compatible with shallow-infra's `si_memory_status_t` (0..12
  with different meanings); an explicit translation layer is required and no
  raw status passthrough is permitted. `si_vram_poll` also surfaces deferred
  poll/retire/deallocate errors with `SI_VRAM_ERR_BACKEND` and last_error.
- `si_vram_config.pinned_staging_bytes = 0` means unlimited at the C ABI
  (the C config struct is passed through as-is; the 4 MiB default applies only
  to the Rust `VramEngineConfig::default` path). `si_vram_plan_residency`
  validates/accounts only and returns OK in v0 (no migration plan emitted).
- `setBackingStore/backingStore` from `tier_store.hpp` are not separate v0 C
  exports: the Store tier is constructed internally from
  `si_vram_config_t.store` over `PageStore`/`PageSpace` (C1, deferred to the
  memory-side owner). Double-buffered PTE commit takes only
  `compute_fence_ready`; there is no upload event in the v0 ABI (C2; async
  H2D upload completion must be folded into the adapter's compute-ready gate
  or a phase-2 ABI extension before real async DMA upload).
- `si_vram_engine_destroy` is best-effort: the Rust `Drop` releases all
  residual backend slots and Store pages (retrying orphans) before returning;
  the C ABI exposes no page enumeration, so real pool adapters should still
  reset their pool on teardown. Destroying with live pages is safe but pages
  must not be used afterwards.
- `si_vram_page_info_t` layout is frozen for this PR (size 80 on 64-bit,
  `host_ram_ptr` offset 72); `ObjectDesc` (168 bytes) and other structs are
  field-level convertible to shallow-infra-memory but are not binary-compatible
  with its structs (different sizes/field order).
- Handles are not thread-safe across destroy; the engine itself serializes
  control-plane calls with a mutex and can be called concurrently from
  multiple threads for distinct pages (covered by the concurrency test).
  Pointers returned by `active_table`/`device_buffer` are valid only until the
  next publish/commit; callers must not retain them across commits.
- `si_vram_find_object` with multiple natural-key matches returns the smallest
  object id and sets `out_found=1` (callers should treat natural keys as
  unique; uniqueness is not enforced by the catalog in v0).
- Backend `deallocate` failures are surfaced via `failed_ops` and
  `last_error`; the slot is queued as an orphan and retried by `poll()` (or
  engine destroy), preventing silent leaks/double frees.

The Rust API (`VramEngine`, `TierBackend`, `DoubleBufferedPteTable`, `Catalog`)
is the same implementation underneath; the C header mirrors the Rust structs
and constants exactly (fields, enum order, error codes).

## Hot-path and memory-narrowing constraints

- The per-token GPU hot path never enters this module: after a page/PTE is
  published, the device adapter reads the device KV/state pointers and PTE
  table directly. There is zero per-token SQL and zero per-token WAL fsync;
  control-plane operations only run on page faults/spills/savepoints.
- Store writes use `PageSpace::write_from` and only hit WAL/fsync according to
  the configured durability (`Ephemeral` none, `Relaxed` WAL without fsync
  until `flush_store`, `Strict` fsync). No WAL fsync occurs on a page hit or
  on `device_lookup`.
- Memory narrowing: pinned/leased/in-use pages are protected from eviction;
  the engine never silently drops an HBM or Host RAM copy while a lease/fence
  is active or while a page is pinned. Quota failures are returned before any
  copy is installed, so a failed promotion/demotion cannot leak host/HBM
  slots or staging budget.
- No model or device constants are hard-coded: page size, quotas, slots and
  object shapes come from runtime configuration/catalog; the backend trait is
  the only place that knows about physical HBM/Host RAM.

## Contract alignment with shallow-infra-memory

The semantic baseline is the memory-core-impl headers
(`memory/include/shallow_infra/memory/{page_types,tier_store,page_backing_store,residency_catalog}.hpp`):

- `PageKey` (session/layer/kind/logical), `PageKind`/`PageState` order,
  `TierStoreQuota` fields, `TierStoreStats` counters, object classes/mapping
  kinds/policy bits and coherence rules mirror the C++ enums/structs.
- `ITierStore` promote/demote/lease/state operations map to `VramEngine` +
  `TierBackend`; `IResidencyCatalog` maps to `Catalog` and the catalog
  functions; `IPageBackingStore` storage semantics are provided by the Store
  tier over NexusDB `PageStore`/`PageSpace`.
- The HBM/Host RAM device adapter in shallow-infra-memory is expected to
  implement `SiVramBackendOps` (or the Rust `TierBackend` trait directly for
  in-process use) and to consume `SiVramPteTable`/`device_lookup`.
- Known phase-1 gaps on the integration side: the real device adapter binding
  (HIP/H2D/D2H) is not part of this NexusDB PR and remains on the
  shallow-infra-memory branch; `host_ram_ptr` is currently reported as 0 by
  the NexusDB control plane until the device adapter supplies actual pinned
  host pointers; and `Catalog::plan_residency` does not yet emit migration
  plans. `page_backing_store.hpp` persistence/recovery choreography beyond
  the PageStore flush/checkpoint hooks is deferred.

## Review acceptance checklist (PR #78整改)

- [x] B1: fence-bound retire window keeps page protected (`fence_retiring`,
      `TierPageInfo.retiring`, C `retiring`), all mutation/rollback/snapshot
      entries fail closed; failed fence exposes error via poll/last_error,
      copy retained.
- [x] I1: deallocate/free failures no longer swallowed; destructive releases
      happen after fallible Store ops commit, orphans tracked/retried;
      `failed_ops` + `last_error` exposed.
- [x] I2: dirty RAM demote overwriting an existing Store page uses net-zero
      Store quota accounting.
- [x] I3: `promote_page(Store)` on stale (dirty) Store copy refreshes content
      in place instead of idempotent Ok.
- [x] I4: savepoint rollback reuses existing Store pages (with backup) so a
      full Store capacity does not block rollback; rollback remains atomic.
- [x] I5: `Drop for VramEngine` best-effort frees residual slots/Store pages
      and retries orphans; destroy tests assert zero live slots.
- [x] N1 clean RAM demote fallback requires clean Store copy; N2 device_lookup
      short non-empty generation slice fails closed; N3 release_savepoint
      removes only target + savepoint limit 16; N4/N5 COW/find semantics
      documented; N6 find_object writes out_found before pointer check; N7
      header staging default comment fixed; N8 plan_residency documented as
      validate-only; N9 zero fence token rejected; N10 hbm_pte Busy while
      pending/retiring; N11 savepoint guards lease/in_use/fence/pending; N12
      PLE/HostMmap placement note below; N13 tests added; N14 noted as phase-2
      CI; N15 new tests in separate `crates/vram_engine/tests/vram_engine_faults.rs`.
- [x] Contract notes C1 (no setBackingStore/backingStore v0), C2 (no upload
      event v0), status-code/struct non-compatibility, backend vtable/fence
      translation requirements documented in header and this file.
- PLE placement note: PLE large lookup-table hashing stays on CPU; only small
  projections/gates/conv are GPU-resident. `ObjectClass::LookupTable` and
  HostMmap-style entries may stay in Host RAM/Store without forced HBM
  residency; the engine treats them as regular pages/catalog objects with
  policy hints, and the caller (predictor/prefetcher) decides locality.

## Tests and verification

```bash
export RUSTUP_TOOLCHAIN=1.101.0   # default stable toolchain on this host is broken
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p nexusdb_vram_engine   # vram_engine / state / faults / pte / ffi
cargo test -p NexusDB --lib --tests
```

Covered by `crates/vram_engine/tests/vram_engine.rs`, `crates/vram_engine/tests/vram_engine_state.rs`,
`crates/vram_engine/tests/vram_engine_faults.rs` (fence-retire protection window, failed fence
error exposure, deallocate-failure orphan retry, stale Store promote refresh,
full-Store-quota dirty demote, full-capacity savepoint rollback, savepoint
release-only-target/guards/limit, engine Drop cleanup, zero fence token,
hbm_pte Busy), `crates/vram_engine/tests/vram_engine_pte.rs` (PTE double-buffer/device_lookup),
and `crates/vram_engine/tests/vram_engine_ffi.rs`:

- HBM <-> Host RAM promote/demote roundtrip, generation/stale checks, no slot
  or staging leak; clean HBM demote fallback/NoFallback rules; Store spill/load
  over PageSpace and relaxed-durability flush/checkpoint.
- Lease/fence-bound retirement, stale release generation, pin/in-use
  protection, injected fence failure.
- Quota enforcement (RAM/HBM/staging), failing quota changes, injected
  `begin_copy`/poll failures rolling back without leaks, retry preserving
  bytes.
- COW clone independence, savepoint create/rollback/release, nested
  savepoints, protected-page refusal, Busy while async op in flight.
- Residency catalog registration/update/remove/find, all coherence rejection
  paths, stats.
- Double-buffered PTE publish/commit generation, fence-pending refusal,
  device lookup stale/loading/kind/range checks, engine `hbm_pte`.
- C ABI smoke: engine lifecycle, write/read, promote/poll with external fence
  completion, lease/fence retirement, Store spill, savepoint+COW, quota,
  catalog, PTE table, `last_error`, destroy, no leaks.
- 8-thread concurrent lifecycle (RAM -> HBM -> RAM -> Store -> RAM -> drop)
  with zero live backend slots/bytes and zero failed ops; existing NexusDB
  tests remain untouched.

## Unimplemented / phase 2

- Real GPU/HBM/Host RAM device adapter implementation and C ABI conformance
  tests against shallow-infra-memory's `memory-core-impl` library (adapter
  binding lives in shallow-infra-memory).
- Proactive UlaCache policy engine: LRU/segment-prefetch migration decisions,
  `plan_residency` emitting moves, background prefetch/eviction scheduler.
- Pinned Host RAM pointer exposure (`host_ram_ptr`) and registered/DMA buffer
  descriptors once the device adapter defines them.
- Persisting/recovering the logical page table and savepoints across process
  restarts (Store already persists page bytes through PageStore; catalog/page
  table recovery is future work).
- True shared-extent COW savepoints (current savepoint snapshots copy bytes
  eagerly for correctness; cost is bounded by test/page-size budgets).
- Stage 2 Store integration refinements if review identifies mismatch with
  `page_backing_store.hpp` (atomic batch adoption, checkpoint policy).
- C2: real asynchronous H2D upload event for PTE double-buffer commit.
- C1: explicit `setBackingStore/backingStore` contract (v0 builds Store
  internally from config; needs memory-side owner confirmation).
- Windows `cdylib` export/MSVC link validation in CI (not verified on the
  Linux review host).

## Backend driver contract (kernel/driver boundary)

NexusDB vram-engine is the "kernel" side of the GPU memory split: it owns
logical pages, tiers, catalog, PTE, leases/fences and quotas, but it never
calls HIP/ROCm/CUDA directly.  The device-specific "driver" lives in
`plugins/shallow-infra-backend-*` (e.g. `shallow-infra-backend-mi50`).

The mandatory kernel-facing vtable is `si_vram_backend_ops_t` in
`include/nexusdb_vram_engine.h`:
`allocate`, `deallocate`, `read_slot`, `write_slot`, `begin_copy`,
`poll_fence` plus `abi_version == SI_VRAM_BACKEND_ABI_VERSION`.

Every backend plugin must:
1. implement the versioned pure-C hardware driver contract
   `si_backend_driver_api_t` (`probe/open_card/close_card/mem_info`,
   `hbm_alloc/free`, `host_alloc/free`, H2D/D2H/D2D/memset, stream/event,
   `begin_copy/poll_fence/release_fence`, `device_sync`);
2. export `si_backend_driver_api()` /
   `si_backend_driver_contract_version()`;
3. be adapted by `shallow-infra-memory` (`VramBackendAdapter`,
   `DriverMemoryBackend`) into `si_vram_backend_ops_t` — the backend plugin
   never sees logical pages or NexusDB policy, and NexusDB never sees HIP.

`si_vram_engine_create` validates the ABI version and all six callbacks and
returns `SI_VRAM_ERR_INVALID_ARGUMENT` fail-closed when any is missing
(`crates/vram_engine/tests/vram_engine_ffi.rs::c_abi_backend_driver_contract_is_mandatory`).
