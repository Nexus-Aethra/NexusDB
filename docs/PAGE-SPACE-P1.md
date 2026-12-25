# Fixed Page Spaces, Transactions, Durability and PLE (P1)

Status: implemented on branch `feat/auto-20261225-462e21a1` for the
NexusDB repo (baseline main `2263b60`). Existing `NexusDb` / `Database` /
`Table` APIs and tests are unchanged; the P1 capability is additive.

This document describes the public P1 API introduced for Shallow Infra's
gap list (ARCHITECTURE §10): fixed-size page spaces, leases/epochs, zero-copy
page views, gather/scatter batches, ephemeral/relaxed/strict durability,
atomic batches, savepoints, namespace quotas, metrics, and PLE runtime
mapping support.

Out of scope for this phase (tracked for later): GPU/pinned/registered/DMA
buffers, COW snapshots/overlays, full checkpoint/restore choreography beyond
the explicit `flush()` / `checkpoint()` here, multi-tenant fine-grained
isolation, persistent PLE catalog/GC/compact, and Shallow Infra runtime
integration.

## Quick start

```rust
use nexusdb::{BatchOp, Durability, PageClass, PageLeaseMode, PageStore, PageStoreOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Ephemeral: no files, no lock, no WAL, no fsync.
    let store = PageStore::open(PageStoreOptions::ephemeral())?;
    store.create_namespace("model", None)?;
    let kv = store.create_page_space("model", "kv", PageClass::Page16K, 64)?;

    let page = kv.alloc()?;                     // PageId { index, generation }
    let bytes = vec![0u8; kv.page_size()];
    kv.write_from(page, &bytes)?;               // caller buffer -> mmap page, no Vec allocation
    kv.with_page(page, |view: &[u8]| assert_eq!(view.len(), 16 * 1024))?;
    kv.with_page_mut(page, |view: &mut [u8]| view[0] = 7)?;

    let lease = kv.lease_page(page, PageLeaseMode::Read)?; // pins against free/reuse
    // kv.free(page) would return PageError::PageLeased while the lease is alive.
    drop(lease);

    store.meta_put("model", b"manifest", b"digest")?;
    let token = store.atomic_batch(
        "model",
        &[
            BatchOp::meta_put(b"prefix/block-0", b"ready"),
            BatchOp::page_alloc_init("kv", bytes.clone()),
        ],
    )?;
    let new_page = token.allocated[0];

    let sp = store.savepoint("model")?;
    store.meta_put("model", b"tentative", b"1")?;
    store.rollback_to(sp)?; // undo page alloc/free/write + meta since sp
    store.release(sp)?;     // release savepoint (commit keeps changes)
    let _ = new_page;
    Ok(())
}
```

Persistent relaxed/strict store:

```rust
use nexusdb::{Durability, PageStore, PageStoreOptions};

let relaxed = PageStore::open(PageStoreOptions::persistent("/var/lib/app/store", Durability::Relaxed))?;
// commits are visible immediately, buffered in memory; no fsync until:
relaxed.flush()?;          // append buffered WAL frames + fsync
relaxed.checkpoint()?;     // atomic snapshot + truncate WAL + fsync

let strict = PageStore::open(PageStoreOptions::persistent("/var/lib/app/strict", Durability::Strict))?;
// every commit/batch appends one CRC frame and fsyncs it before returning.
Ok::<(), nexusdb::PageError>(())
```

## Page space API

Root crate re-exports: `PageStore`, `PageStoreOptions`, `Durability`, `Quota`,
`PageSpace`, `PageClass`, `PageId`, `PageLease`, `PageLeaseMode`, `EpochGuard`,
`PageSpaceStats`, `PageStoreStats`, `StoreMetrics`, `BatchOp`, `CommitToken`,
`DropReport`, `NamespaceUsage`, `SavepointId`, `CheckpointInfo`, `PageError`.

### Classes, ids and generations

- `PageClass::{Page4K, Page8K, Page16K, Page32K}`; `PageClass::from_bytes` /
  `from_code` are available for manifests. Each page space has one fixed class
  and a fixed `capacity_pages` chosen at creation.
- Backing memory is an anonymous `mmap` region on Unix (boxed-slice fallback on
  non-Unix), page-aligned and zero-filled. Fresh/allocated pages are zeroed
  before return so stale bytes cannot leak across reuse.
- `PageId { index: u32, generation: u64 }`. `PageSpace::alloc` increments a
  per-slot monotonic `generation_seq` (never decremented, even on rollback) and
  publishes that generation on the page. Stale ids return `StaleGeneration` or
  `PageNotAllocated` and never access the slot (`ABA` protection).
- `PageSpace::stats() -> PageSpaceStats` reports `class`, `page_bytes`,
  `capacity_pages`, `allocated_pages`, `free_pages`, `retired_pages`,
  `leased_pages`, `lease_count`, `total_leases`, `allocated_bytes`,
  `capacity_bytes`, `reclaimed_pages`, `retired_total`.

### Leases and views

- `lease_page(PageId, PageLeaseMode::{Read, Write}) -> PageLease`.
  - `Read` leases are shared (`lease_count`/`leased_pages` track them); they
    keep page bytes stable and make `free`/`write_from`/`with_page_mut`/
    `with_bytes_mut` fail with `PageLeased`.
  - `Write` lease is exclusive; it supports `with_bytes_mut(|&mut [u8]| ...)`.
    Other leases/accesses get `LeaseConflict` or `PageLeased`.
  - `PageLease::as_slice()->&[u8]` is a zero-copy view valid for the lease
    lifetime; drop releases the pin.
- `with_page(id, |&[u8]| ...)` and `with_page_mut(id, |&mut [u8]| ...)` give
  scoped borrow views without intermediate `Vec`. `read_into`/`write_from`
  copy directly between the page and caller buffers.
- `read_pages_into(&[PageId], &mut [&mut [u8]]) -> Vec<Result<usize, PageError>>`
  and `write_pages(&[(PageId, &[u8])]) -> Vec<Result<(), PageError>>` gather /
  scatter under one store lock and produce per-item results; invalid items do
  not prevent valid items in the same non-atomic batch from applying. Use
  `atomic_batch` for all-or-nothing semantics.
- `pin_epoch() -> EpochGuard`: pages freed while a pre-retirement epoch guard
  is alive move to a retired queue and are not reused until the guard drops
  (grace-period reclamation). `reclaim()` forces a check and returns the number
  reclaimed. Alloc/free/lease internals use per-page atomic access bitfields,
  so readers do not take the mutation lock; a 256-slot epoch table tracks
  active guards.

### Explicit errors (`PageError::code()`)

| Variant | Code | Meaning |
|---|---|---|
| `OutOfPages` | `OUT_OF_PAGES` | fixed space capacity exhausted |
| `QuotaExceeded` | `QUOTA_EXCEEDED` | namespace or global quota exceeded |
| `PageLeased` | `PAGE_LEASED` | page still leased/accessed |
| `LeaseConflict` | `LEASE_CONFLICT` | exclusive lease conflict or write lease blocking read |
| `StaleGeneration` | `STALE_GENERATION` | `PageId` generation mismatch (ABA) |
| `PageNotAllocated` | `PAGE_NOT_ALLOCATED` | slot is free/retired |
| `InvalidPageId` | `INVALID_PAGE_ID` | index out of range |
| `InvalidBufferLen` | `INVALID_BUFFER_LEN` | caller buffer length != page size (or too small) |
| `InvalidPageClass` | `INVALID_PAGE_CLASS` | unsupported class size |
| `BatchOpFailed { index, source }` | `BATCH_OP_FAILED` | atomic batch failed and rolled back |
| `InjectedFault { after_op }` | `INJECTED_FAULT` | deterministic test fault, state rolled back |
| `Conflict` | `CONFLICT` | `atomic_batch_if` expected generation mismatch |
| `SavepointNotFound` | `SAVEPOINT_NOT_FOUND` | unknown/released savepoint |
| `SavepointActive` | `SAVEPOINT_ACTIVE` | drop namespace/space while savepoints exist |
| `Locked` | `LOCKED` | persistent data_dir already locked |
| `NamespaceDropped` / `SpaceDropped` | ... | handle invalidated by drop |
| `ActiveHandles` | `ACTIVE_HANDLES` | `close()` while space handles/leases/epoch guards exist |
| `StoreClosed` | `STORE_CLOSED` | operation after `close()` |
| `Corrupt` / `Io` | ... | persisted state / I/O failure |

### Stats and metrics

`PageStore::stats()` aggregates namespaces/spaces and returns per-class
`ClassStats` (`classes: [ClassStats; 4]`) plus global usage. `PageStore::metrics()`
returns `StoreMetrics`:

- `ops`, `read_ops`, `write_ops`, `allocs`, `frees`, `metadata_ops`,
  `batches_committed`, `batches_failed`, `savepoints_created`, `rollbacks`
- `leased_pages` (current distinct leased pages), `total_leases`
- `fsync_count` (actual file/dir `sync_all` calls), `disk_write_calls`
- `wal_bytes_total`, `wal_bytes_written`, `wal_bytes_buffered`,
  `wal_frames_written`, `checkpoints`, `flushes`
- `reclaimed_pages`, `errors` (failed public API calls)

## Durability and lifecycle

`Durability::{Ephemeral, Relaxed, Strict}` is the new mode enum on
`PageStoreOptions`; it is separate from the existing storage
`WalMode::{Off, Periodic, Strict}` used by `NexusDb`/`ShardManager`:

| Mode | Files / lock | Commit visibility | Per-commit fsync | Persistence point |
|---|---|---|---|---|
| `Ephemeral` | none; `data_dir` ignored and never created/opened | immediate | 0 | none; `flush`/`checkpoint` are no-ops; `close` clears and munmaps |
| `Relaxed` | requires `data_dir`; `nexusdb.lock` held via `flock(LOCK_EX|LOCK_NB)`; `wal.log` created lazily | immediate in memory | 0; commits buffer WAL frames in memory (no disk write) | explicit `flush()` appends WAL + fsync; explicit `checkpoint()` writes snapshot + truncates WAL + fsync |
| `Strict` | same lock + `wal.log` | immediate after commit | 1 + fsync per commit/batch WAL frame | WAL replay on reopen; `checkpoint()` snapshots + truncates WAL |

- Existing `NexusDb::open`/`EmbeddedOptions.wal_mode` behavior is untouched.
  `WalMode::Off` still opens a persistent data_dir and has its existing
  ~10s flush/loss window; it is not equivalent to `Durability::Ephemeral`.
- `Relaxed` and `Strict` persist namespace/space metadata, page bytes (via
  `PageAlloc` init, `PageWrite`, `PageFree` records), quotas and the namespace
  generation. `PageSpace` page backing itself is in-memory anonymous mmap;
  persistence is the WAL/checkpoint log, not a file-backed mmap.
- WAL: file magic `NXPWAL01`, then frames `[payload_len u32][crc32c u32][payload]`.
  Payload contains `lsn u64`, namespace, namespace generation, and an event
  list (`CreateNamespace`, `CreateSpace`, `DropSpace`, `DropNamespace`,
  `SetNamespaceQuota`, `MetaPut/Delete`, `PageAlloc { init }`, `PageFree`,
  `PageWrite`). A batch is one frame; a torn/corrupt tail is ignored and
  truncated on reopen. Replayed frames with `lsn <= snapshot.last_lsn` are
  skipped (crash window between snapshot rename and WAL truncate is safe).
- Checkpoint: snapshot `checkpoint.bin` has magic `NXP1`, version, last LSN,
  namespaces/quotas/generations/meta, per-space class/capacity, per-slot
  generation high-water marks, allocated pages+bytes and a trailing CRC32C.
  Written to `checkpoint.bin.tmp`, fsynced, renamed, parent dir fsynced, then
  WAL truncated and fsynced.
- `close()` is explicit: `Relaxed` does **not** implicitly flush on close (a
  close without `flush`/`checkpoint` loses unflushed commits by design).
- Locking: Unix uses `flock`; a second `PageStore::open` on the same data dir
  fails `PageError::Locked`. Non-Unix builds compile through the fallback path
  but file-lock semantics have not been validated on Windows (out of P1 scope).

## Atomic batches, savepoints, quotas

- `atomic_batch(namespace, &[BatchOp]) -> Result<CommitToken, PageError>`:
  all operations in one batch apply under one store mutation lock; any error
  (including injected fault or quota/lease failure) rolls back metadata, page
  allocations/frees/writes, quotas and namespace generation before returning
  `BatchOpFailed` / `InjectedFault`. `CommitToken` reports the new namespace
  generation, allocated `PageId`s in op order, and `ops_applied`.
- `atomic_batch_if(namespace, expected_generation, ops)` adds CAS; mismatch
  returns `Conflict { expected, actual }` with no state change.
- `BatchOp` supports `MetaPut`, `MetaDelete`, `PageAlloc { init }`,
  `PageFree`, `PageWrite`.
- `atomic_batch_with_fault` is a deterministic test hook (`fail_after_op`) used
  by the fault-injection tests; each injected failure leaves state unchanged.
- Savepoints are namespace-scoped and nest LIFO:
  - `savepoint(ns)` records the current undo-log position.
  - `rollback_to(sp)` reverses metadata puts/deletes, page writes, page frees
    and page allocations since `sp`; later savepoints are removed and `sp`
    stays active. It rejects with `PageLeased` if any affected slot has an
    active lease/access, before changing state.
  - `release(sp)` (alias `release_savepoint`) commits/keeps changes and removes
    `sp` and later savepoints; `rollback_to`/`release` on an invalid id return
    `SavepointNotFound`.
  - Rollback compensation is written as one WAL frame in persistent modes.
- Namespaces (`create_namespace`/`drop_namespace`, `set_namespace_quota`,
  `namespace_usage`) own page spaces and a `BTreeMap` metadata map. Quotas apply
  to allocated pages/bytes at both namespace and global level; over-limit
  allocation returns `QuotaExceeded` without touching state. `drop_namespace`
  rejects active savepoints, releases quota/global usage, marks space handles
  dropped, and defers reclaim of leased pages safely (existing leases keep
  reading their old backing until dropped; no UAF).

## PLE runtime mapping support

- Root `nexusdb` re-exports the whole `ple` crate (`nexusdb::ple`) plus
  `PleBuilder`, `PleImage`, `PleHeader`, `PleError`, `RowLayout`, `QuantId`,
  `Scalar`, `PleOpenOptions`; `nexusdb::PleTable` is a thin first-class handle
  over `PleImage` with `token(token)`, `layer(token, layer)`, `prefetch_token`,
  `prefetch_tokens`, `warmup`, `verify_data_crc`, `is_locked`, `generation`,
  and `stats() -> PleStats` (rows/layers/dim/vocab/layer_bytes/stride/
  generation/layout/locked/file_bytes/path). Reads borrow mmap bytes; no new
  loader is introduced.
- Root feature `ple-import` (enabled by default) enables
  `ple/import`; `cargo check --lib --no-default-features` builds a runtime-only
  root library without serde_json/importers.
- `ple::import::pack_tensor(input, output, tensor_name, &TensorPackSpec)` and
  `ple_tool pack --in <model> --out <file.ple> --tensor <name> [--layers 1]
  [--dim N] [--rows N] [--vocab N]` pack one explicitly named tensor into the
  existing `.ple` v1 format (`layers=1`, the tensor becomes layer 0). This
  supports the Qwen4 single tensor `per_layer_token_embd.weight` without
  `--pattern 'blk.{layer}...'`; `--pattern` and `--tensor` are mutually
  exclusive and `--layers` must be 1 for `--tensor`. `PackSpec` / existing
  multi-layer `pack` and the v1 on-disk format are unchanged.
- Expected Qwen4 mapping (not packed against the real 10.7 GiB tensor in this
  task): layers=1, dim=128, rows=160,003,584, IQ4_NL (32 elems/18 bytes) ->
  layer_bytes=72, stride=align64(72)=128, file size
  `4096 + 160003584*128 = 20,480,462,848` bytes (~19.07 GiB). Synthetic
  GGUF/safetensors single-tensor tests verify the same mapping at small scale,
  atomic `.ple` temp+fsync+rename behavior, mmap/prefetch/warmup/CRC and
  `PleTable` views. The real Qwen4 `.ple` pack still needs the model on the
  MI50 host / a follow-up task.

## Known P1 limitations

- One store mutation lock serializes structural mutations and persistent page
  writes; reads (`with_page`/`read_into`/read leases) are concurrent. Metrics
  atomics shared by all readers can contend on read-heavy multi-thread tests.
- `with_page_mut` / `PageLease::with_bytes_mut` hold the store lock while the
  caller closure runs; closures must not call back into the store.
- `write_pages` is batched for locking/syscall amortization but is not atomic
  across items; use `atomic_batch` when all-or-nothing is required. Batch
  microbenchmarks show per-page cost is dominated by per-item validation/
  result handling, not a large scaling win at 16-256 pages.
- Page contents persist through WAL/checkpoint serialization; there is no
  file-backed page mmap or COW snapshot/overlay yet. Checkpoints serialize the
  full state (not incremental) and generation tables are `capacity * 8` bytes.
- `Strict` savepoints write tentative operations to WAL as they happen (and
  rollback compensations); a crash while a Strict savepoint is open can replay
  tentative state. Use `Relaxed`/`Ephemeral` for MTP tentative flows, or add a
  deferred-savepoint WAL mode later.
- No GPU/pinned/registered/DMA/prefetch async API, no multi-tenant isolation,
  no persistent PLE catalog/GC/compact, no Shallow Infra runtime integration.
- Epoch table has 256 slots; `pin_epoch` spins if more than 256 guards are live
  concurrently in one space. Non-Unix file locking/mmap fallback is untested.

## Verification commands

```sh
cargo test --workspace --no-fail-fast
cargo test --test p1_pagespace --test p1_transactions --test p1_ple
cargo test -p ple
cargo check --lib --no-default-features
cargo run --release --example p1_bench
strace -f -e trace=fsync,fdatasync,msync,sync_file_range,ftruncate,fallocate,write,pwrite64,openat \
  -o target/p1-trace-ephemeral.log \
  target/release/examples/p1_io_probe ephemeral "$PWD/target/p1-probe-trace-ephemeral" --quiet
strace -f -e trace=fsync,fdatasync,msync,sync_file_range,ftruncate,fallocate,write,pwrite64,openat \
  -o target/p1-trace-relaxed.log \
  target/release/examples/p1_io_probe relaxed "$PWD/target/p1-probe-trace-relaxed" --quiet
```

See `/home/wpp/.minimax/bunny/artifacts/inference-framework/NEXUSDB_P1_API_REPORT.md`
for measured benchmark values, strace excerpts, compatibility notes and
unverified items.
