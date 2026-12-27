use std::fs;
use std::path::Path;

use nexusdb::{
    BatchOp, Durability, PageClass, PageError, PageId, PageLeaseMode, PageStore, PageStoreOptions,
    Quota,
};

fn pat(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn open_persistent(dir: &Path, durability: Durability) -> PageStore {
    PageStore::open(PageStoreOptions::persistent(dir, durability)).unwrap()
}

#[test]
fn ephemeral_no_files_no_fsync_and_close_reclaims() {
    let tmp = tempfile::tempdir().unwrap();
    let ignored_dir = tmp.path().join("ephemeral-must-not-exist");
    let mut opts = PageStoreOptions::ephemeral();
    // Ephemeral must ignore even an explicitly supplied data_dir.
    opts.data_dir = Some(ignored_dir.clone());
    let store = PageStore::open(opts).unwrap();
    assert!(!ignored_dir.exists());
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "kv", PageClass::Page16K, 4)
        .unwrap();
    let p = space.alloc().unwrap();
    space.write_from(p, &pat(space.page_size(), 3)).unwrap();
    store.meta_put("model", b"k", b"v").unwrap();
    let token = store
        .atomic_batch(
            "model",
            &[
                BatchOp::meta_put(b"batch", b"ok"),
                BatchOp::page_alloc("kv"),
            ],
        )
        .unwrap();
    assert_eq!(token.allocated.len(), 1);
    let sp = store.savepoint("model").unwrap();
    store.meta_put("model", b"tentative", b"1").unwrap();
    store.rollback_to(sp).unwrap();
    store.release(sp).unwrap();
    store.flush().unwrap();
    let cp = store.checkpoint().unwrap();
    assert_eq!(cp.snapshot_bytes, 0);
    assert_eq!(cp.fsync_calls, 0);
    let m = store.metrics();
    assert_eq!(m.fsync_count, 0);
    assert_eq!(m.wal_bytes_total, 0);
    assert_eq!(m.wal_bytes_written, 0);
    assert_eq!(m.wal_bytes_buffered, 0);
    assert_eq!(m.disk_write_calls, 0);
    assert!(!ignored_dir.exists());
    assert!(store.metrics().errors == 0);

    // Active handle blocks close; after drop close reclaims everything.
    let err = store.close().unwrap_err();
    assert!(matches!(err, PageError::ActiveHandles));
    drop(space);
    store.close().unwrap();
    assert!(!ignored_dir.exists());
    assert!(matches!(store.flush(), Err(PageError::StoreClosed)));
}

#[test]
fn relaxed_commits_visible_no_disk_until_flush_then_reopen_and_lock() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("relaxed-store");
    let store = open_persistent(&dir, Durability::Relaxed);
    assert!(dir.join("nexusdb.lock").exists());
    assert!(!dir.join("wal.log").exists());
    assert!(!dir.join("checkpoint.bin").exists());
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "kv", PageClass::Page4K, 8)
        .unwrap();
    let d0 = pat(space.page_size(), 5);
    let p0 = space.alloc().unwrap();
    space.write_from(p0, &d0).unwrap();
    store.meta_put("model", b"k1", b"v1").unwrap();
    let d1 = pat(space.page_size(), 9);
    let token = store
        .atomic_batch(
            "model",
            &[
                BatchOp::meta_put(b"k2", b"v2"),
                BatchOp::page_alloc_init("kv", d1.clone()),
            ],
        )
        .unwrap();
    assert_eq!(token.allocated.len(), 1);
    let p1 = token.allocated[0];

    // Commits are immediately visible to readers in memory.
    let mut buf = vec![0u8; space.page_size()];
    space.read_into(p0, &mut buf).unwrap();
    assert_eq!(buf, d0);
    space.read_into(p1, &mut buf).unwrap();
    assert_eq!(buf, d1);
    assert_eq!(
        store.meta_get("model", b"k1").unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(
        store.meta_get("model", b"k2").unwrap(),
        Some(b"v2".to_vec())
    );

    // Relaxed: zero fsync / disk writes before explicit flush.
    let m = store.metrics();
    assert_eq!(m.fsync_count, 0);
    assert_eq!(m.disk_write_calls, 0);
    assert_eq!(m.wal_bytes_written, 0);
    assert_eq!(m.wal_bytes_total, m.wal_bytes_buffered);
    assert!(m.wal_bytes_buffered > 0);
    assert!(!dir.join("wal.log").exists());
    assert!(!dir.join("checkpoint.bin").exists());

    // Same data_dir cannot be opened by a second instance while locked.
    let second = PageStore::open(PageStoreOptions::persistent(&dir, Durability::Relaxed));
    let err = second.err().expect("second open must fail lock");
    assert!(matches!(err, PageError::Locked(_)));
    assert_eq!(err.code(), "LOCKED");

    // Explicit flush writes WAL + fsync; buffered metrics drain.
    store.flush().unwrap();
    let m = store.metrics();
    assert!(m.fsync_count >= 1);
    assert!(m.disk_write_calls >= 1);
    assert!(m.wal_bytes_written > 0);
    assert_eq!(m.wal_bytes_buffered, 0);
    assert_eq!(m.wal_frames_written, 6); // create ns, create space, alloc, write, meta_put, atomic_batch
    assert!(dir.join("wal.log").exists());
    assert!(fs::metadata(dir.join("wal.log")).unwrap().len() > 0);
    assert!(!dir.join("checkpoint.bin").exists());

    drop(space);
    store.close().unwrap();

    // Reopen replays WAL.
    let reopened = open_persistent(&dir, Durability::Relaxed);
    assert_eq!(reopened.list_namespaces(), vec!["model".to_string()]);
    assert_eq!(
        reopened.list_page_spaces("model").unwrap(),
        vec!["kv".to_string()]
    );
    let space2 = reopened.page_space("model", "kv").unwrap();
    assert_eq!(space2.stats().allocated_pages, 2);
    let mut buf = vec![0u8; space2.page_size()];
    space2.read_into(p0, &mut buf).unwrap();
    assert_eq!(buf, d0);
    space2.read_into(p1, &mut buf).unwrap();
    assert_eq!(buf, d1);
    assert_eq!(
        reopened.meta_get("model", b"k1").unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(
        reopened.meta_get("model", b"k2").unwrap(),
        Some(b"v2".to_vec())
    );
    drop(space2);
    reopened.close().unwrap();

    // Unflushed Relaxed data is intentionally lost across a close/reopen.
    let dir2 = tmp.path().join("relaxed-loss");
    let store = open_persistent(&dir2, Durability::Relaxed);
    store.create_namespace("model", None).unwrap();
    let sp = store
        .create_page_space("model", "kv", PageClass::Page4K, 2)
        .unwrap();
    let p = sp.alloc().unwrap();
    sp.write_from(p, &pat(sp.page_size(), 1)).unwrap();
    store.meta_put("model", b"unflushed", b"yes").unwrap();
    assert_eq!(store.metrics().fsync_count, 0);
    assert!(!dir2.join("wal.log").exists());
    drop(sp);
    store.close().unwrap();
    let reopened = open_persistent(&dir2, Durability::Relaxed);
    assert!(reopened.list_namespaces().is_empty());
    assert!(matches!(
        reopened.meta_get("model", b"unflushed"),
        Err(PageError::NamespaceNotFound(_))
    ));
    reopened.close().unwrap();
}

#[test]
fn relaxed_checkpoint_persists_snapshot_and_then_wal_tail() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cp-store");
    let store = open_persistent(&dir, Durability::Relaxed);
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "kv", PageClass::Page8K, 4)
        .unwrap();
    let d0 = pat(space.page_size(), 21);
    let p0 = space.alloc().unwrap();
    space.write_from(p0, &d0).unwrap();
    store.meta_put("model", b"cp-key", b"cp-val").unwrap();
    assert_eq!(store.metrics().fsync_count, 0);
    let info = store.checkpoint().unwrap();
    assert!(info.snapshot_bytes > 0);
    assert!(info.last_lsn > 0);
    assert!(info.fsync_calls >= 2);
    assert!(info.buffered_bytes_discarded > 0);
    let m = store.metrics();
    assert!(m.fsync_count >= 2);
    assert_eq!(m.checkpoints, 1);
    assert_eq!(m.wal_bytes_buffered, 0);
    assert_eq!(m.wal_bytes_written, 0); // all commits were only buffered; snapshot persisted them
    assert!(dir.join("checkpoint.bin").exists());
    assert!(!dir.join("wal.log").exists());

    // New commits after checkpoint go to Relaxed buffer; explicit flush writes WAL tail.
    store.meta_put("model", b"after-cp", b"tail").unwrap();
    assert_eq!(store.metrics().fsync_count, m.fsync_count);
    store.flush().unwrap();
    assert!(store.metrics().wal_bytes_written > 0);
    assert!(dir.join("wal.log").exists());
    drop(space);
    store.close().unwrap();

    let reopened = open_persistent(&dir, Durability::Relaxed);
    let sp2 = reopened.page_space("model", "kv").unwrap();
    let mut buf = vec![0u8; sp2.page_size()];
    sp2.read_into(p0, &mut buf).unwrap();
    assert_eq!(buf, d0);
    assert_eq!(
        reopened.meta_get("model", b"cp-key").unwrap(),
        Some(b"cp-val".to_vec())
    );
    assert_eq!(
        reopened.meta_get("model", b"after-cp").unwrap(),
        Some(b"tail".to_vec())
    );
    drop(sp2);
    reopened.close().unwrap();
}

#[test]
fn strict_commits_fsync_and_recover_with_partial_wal_tail_and_checkpoint() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("strict-store");
    let store = open_persistent(&dir, Durability::Strict);
    assert_eq!(store.metrics().fsync_count, 0);
    store.create_namespace("model", None).unwrap();
    let after_ns = store.metrics().fsync_count;
    assert!(after_ns >= 1);
    let space = store
        .create_page_space("model", "kv", PageClass::Page4K, 8)
        .unwrap();
    let after_space = store.metrics().fsync_count;
    assert!(after_space > after_ns);
    let d0 = pat(space.page_size(), 31);
    let p0 = space.alloc().unwrap();
    space.write_from(p0, &d0).unwrap();
    store.meta_put("model", b"s1", b"v1").unwrap();
    let before_batch = store.metrics().fsync_count;
    let token = store
        .atomic_batch(
            "model",
            &[
                BatchOp::meta_put(b"s2", b"v2"),
                BatchOp::page_alloc_init("kv", pat(space.page_size(), 37)),
            ],
        )
        .unwrap();
    let after_batch = store.metrics().fsync_count;
    assert!(after_batch > before_batch);
    assert_eq!(token.allocated.len(), 1);
    let p1 = token.allocated[0];
    let m = store.metrics();
    assert!(m.wal_bytes_written > 0);
    assert!(m.disk_write_calls > 0);
    assert_eq!(m.wal_bytes_buffered, 0);
    let wal_path = dir.join("wal.log");
    assert!(wal_path.exists());
    let good_len = fs::metadata(&wal_path).unwrap().len();
    assert!(good_len > 16);
    drop(space);
    store.close().unwrap();

    // Simulate a crash torn WAL tail: append partial frame bytes.
    let mut bytes = fs::read(&wal_path).unwrap();
    bytes.extend_from_slice(&[0xFF; 7]); // partial frame header
    bytes.extend_from_slice(&1000u32.to_le_bytes()); // frame len
    bytes.extend_from_slice(&0u32.to_le_bytes()); // bogus crc
    bytes.extend_from_slice(b"partial-tail");
    fs::write(&wal_path, &bytes).unwrap();
    let torn_len = bytes.len() as u64;
    assert!(torn_len > good_len);

    let reopened = open_persistent(&dir, Durability::Strict);
    assert_eq!(fs::metadata(&wal_path).unwrap().len(), good_len);
    let sp2 = reopened.page_space("model", "kv").unwrap();
    let mut buf = vec![0u8; sp2.page_size()];
    sp2.read_into(p0, &mut buf).unwrap();
    assert_eq!(buf, d0);
    sp2.read_into(p1, &mut buf).unwrap();
    assert_eq!(buf, pat(sp2.page_size(), 37));
    assert_eq!(
        reopened.meta_get("model", b"s1").unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(
        reopened.meta_get("model", b"s2").unwrap(),
        Some(b"v2".to_vec())
    );
    assert_eq!(sp2.stats().allocated_pages, 2);

    // Checkpoint compacts WAL; subsequent Strict commit is fsynced and replayed.
    let cp = reopened.checkpoint().unwrap();
    assert!(cp.snapshot_bytes > 0);
    assert!(cp.wal_bytes_truncated >= good_len);
    assert_eq!(fs::metadata(&wal_path).unwrap().len(), 0);
    reopened.meta_put("model", b"after-cp", b"v3").unwrap();
    assert!(reopened.metrics().wal_bytes_written > 0);
    drop(sp2);
    reopened.close().unwrap();

    let reopened2 = open_persistent(&dir, Durability::Strict);
    let sp3 = reopened2.page_space("model", "kv").unwrap();
    assert_eq!(sp3.stats().allocated_pages, 2);
    sp3.read_into(p0, &mut vec![0u8; sp3.page_size()]).unwrap();
    assert_eq!(
        reopened2.meta_get("model", b"s2").unwrap(),
        Some(b"v2".to_vec())
    );
    assert_eq!(
        reopened2.meta_get("model", b"after-cp").unwrap(),
        Some(b"v3".to_vec())
    );
    drop(sp3);
    reopened2.close().unwrap();
}

#[test]
fn atomic_batch_all_or_nothing_fault_injection_cas_and_errors() {
    let ops = || {
        vec![
            BatchOp::meta_put(b"new-key", b"new-value"),
            BatchOp::page_write("kv", PageId::new(0, 1), pat(4096, 99)),
            BatchOp::page_alloc_init("kv", pat(4096, 77)),
            BatchOp::page_free("kv", PageId::new(1, 1)),
            BatchOp::meta_delete(b"existing"),
        ]
    };
    // Setup baseline in a fresh store for each injection point.
    let setup = || -> (PageStore, nexusdb::PageSpace, nexusdb::PageId, nexusdb::PageId, Vec<u8>, Vec<u8>, u64) {
        let store = PageStore::open(PageStoreOptions::ephemeral()).unwrap();
        store.create_namespace("model", None).unwrap();
        let space = store
            .create_page_space("model", "kv", PageClass::Page4K, 8)
            .unwrap();
        let d0 = pat(4096, 11);
        let d1 = pat(4096, 22);
        let p0 = space.alloc().unwrap();
        let p1 = space.alloc().unwrap();
        assert_eq!(p0, PageId::new(0, 1));
        assert_eq!(p1, PageId::new(1, 1));
        space.write_from(p0, &d0).unwrap();
        space.write_from(p1, &d1).unwrap();
        store.meta_put("model", b"existing", b"old").unwrap();
        store.meta_put("model", b"keep", b"k").unwrap();
        let generation = store.namespace_usage("model").unwrap().generation;
        (store, space, p0, p1, d0, d1, generation)
    };
    let check_baseline = |store: &PageStore,
                          space: &nexusdb::PageSpace,
                          p0: nexusdb::PageId,
                          p1: nexusdb::PageId,
                          d0: &[u8],
                          d1: &[u8],
                          generation: u64| {
        assert_eq!(store.meta_get("model", b"new-key").unwrap(), None);
        assert_eq!(
            store.meta_get("model", b"existing").unwrap(),
            Some(b"old".to_vec())
        );
        assert_eq!(
            store.meta_get("model", b"keep").unwrap(),
            Some(b"k".to_vec())
        );
        let mut buf = vec![0u8; 4096];
        space.read_into(p0, &mut buf).unwrap();
        assert_eq!(buf, d0);
        space.read_into(p1, &mut buf).unwrap();
        assert_eq!(buf, d1);
        assert_eq!(space.stats().allocated_pages, 2);
        assert_eq!(space.stats().free_pages, 6);
        assert_eq!(store.stats().allocated_pages, 2);
        assert_eq!(store.stats().global_used_pages, 2);
        assert_eq!(
            store.namespace_usage("model").unwrap().generation,
            generation
        );
    };
    let base_ops = ops();
    for fail_after in 0..=base_ops.len() {
        let (store, space, p0, p1, d0, d1, generation) = setup();
        let err = store
            .atomic_batch_with_fault("model", &base_ops, Some(fail_after))
            .unwrap_err();
        assert!(
            matches!(err, PageError::InjectedFault { after_op } if after_op == fail_after),
            "unexpected error at fail_after={fail_after}: {err:?}"
        );
        check_baseline(&store, &space, p0, p1, &d0, &d1, generation);
        assert_eq!(store.metrics().batches_failed, 1);
    }

    // Successful commit applies all operations and returns allocated page ids.
    let (store, space, p0, p1, d0, d1, _gen) = setup();
    let mut committed_ops = ops();
    committed_ops[1] = BatchOp::page_write("kv", p0, pat(4096, 99));
    let token = store.atomic_batch("model", &committed_ops).unwrap();
    assert_eq!(token.ops_applied, 5);
    assert_eq!(token.allocated.len(), 1);
    let new_page = token.allocated[0];
    assert_eq!(
        store.meta_get("model", b"new-key").unwrap(),
        Some(b"new-value".to_vec())
    );
    assert_eq!(store.meta_get("model", b"existing").unwrap(), None);
    assert_eq!(
        store.meta_get("model", b"keep").unwrap(),
        Some(b"k".to_vec())
    );
    let mut buf = vec![0u8; 4096];
    space.read_into(p0, &mut buf).unwrap();
    assert_eq!(buf, pat(4096, 99));
    assert!(matches!(
        space.read_into(p1, &mut buf),
        Err(PageError::PageNotAllocated(_))
    ));
    space.read_into(new_page, &mut buf).unwrap();
    assert_eq!(buf, pat(4096, 77));
    assert_eq!(space.stats().allocated_pages, 2);
    assert_eq!(store.stats().global_used_pages, 2);
    let _ = (d0, d1);

    // Failing op in the middle rolls back previous meta/page/quota changes.
    let (store2, space2, _p0, _p1, _d0, _d1, gen2) = setup();
    let lease = space2
        .lease_page(PageId::new(0, 1), PageLeaseMode::Read)
        .unwrap();
    let err = store2
        .atomic_batch(
            "model",
            &[
                BatchOp::meta_put(b"rolled-back", b"1"),
                BatchOp::page_alloc("kv"),
                BatchOp::page_free("kv", PageId::new(0, 1)),
                BatchOp::meta_put(b"never", b"2"),
            ],
        )
        .unwrap_err();
    match err {
        PageError::BatchOpFailed { index, source } => {
            assert_eq!(index, 2);
            assert!(matches!(*source, PageError::PageLeased { .. }));
        }
        other => panic!("unexpected batch error: {other:?}"),
    }
    assert_eq!(store2.meta_get("model", b"rolled-back").unwrap(), None);
    assert_eq!(store2.meta_get("model", b"never").unwrap(), None);
    assert_eq!(space2.stats().allocated_pages, 2);
    assert_eq!(space2.stats().free_pages, 6);
    assert_eq!(store2.namespace_usage("model").unwrap().generation, gen2);
    drop(lease);

    // Quota failure inside a batch also rolls back earlier metadata/allocations.
    let (store3, space3, _p0, _p1, _d0, _d1, gen3) = setup();
    store3
        .set_namespace_quota("model", Quota::pages(2))
        .unwrap();
    let gen_after_quota = store3.namespace_usage("model").unwrap().generation;
    let err = store3
        .atomic_batch(
            "model",
            &[
                BatchOp::meta_put(b"before-quota", b"x"),
                BatchOp::page_alloc("kv"),
                BatchOp::meta_put(b"after-quota", b"y"),
            ],
        )
        .unwrap_err();
    match err {
        PageError::BatchOpFailed { index, source } => {
            assert_eq!(index, 1);
            assert!(matches!(*source, PageError::QuotaExceeded { .. }));
        }
        other => panic!("unexpected quota batch error: {other:?}"),
    }
    assert_eq!(store3.meta_get("model", b"before-quota").unwrap(), None);
    assert_eq!(store3.meta_get("model", b"after-quota").unwrap(), None);
    assert_eq!(space3.stats().allocated_pages, 2);
    assert_eq!(
        store3.namespace_usage("model").unwrap().generation,
        gen_after_quota
    );
    let _ = (gen3,);

    // CAS via expected generation.
    let g = store3.namespace_usage("model").unwrap().generation;
    let tok = store3
        .atomic_batch_if("model", g, &[BatchOp::meta_put(b"cas", b"ok")])
        .unwrap();
    assert_eq!(tok.namespace_generation, g + 1);
    let conflict = store3
        .atomic_batch_if("model", g, &[BatchOp::meta_put(b"cas-stale", b"no")])
        .unwrap_err();
    assert!(matches!(
        conflict,
        PageError::Conflict { expected, actual } if expected == g && actual == g + 1
    ));
    assert_eq!(conflict.code(), "CONFLICT");
    assert_eq!(store3.meta_get("model", b"cas-stale").unwrap(), None);

    // Strict WAL batch atomicity + failure leaves no WAL bytes/fsync.
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("strict-batch");
    let s = open_persistent(&dir, Durability::Strict);
    s.create_namespace("model", None).unwrap();
    let sp = s
        .create_page_space("model", "kv", PageClass::Page4K, 4)
        .unwrap();
    let before = s.metrics();
    let err = s
        .atomic_batch_with_fault(
            "model",
            &[
                BatchOp::meta_put(b"a", b"1"),
                BatchOp::page_alloc("kv"),
                BatchOp::meta_put(b"b", b"2"),
            ],
            Some(2),
        )
        .unwrap_err();
    assert!(matches!(err, PageError::InjectedFault { after_op: 2 }));
    let after = s.metrics();
    assert_eq!(after.fsync_count, before.fsync_count);
    assert_eq!(after.wal_bytes_written, before.wal_bytes_written);
    assert_eq!(s.meta_get("model", b"a").unwrap(), None);
    assert_eq!(sp.stats().allocated_pages, 0);
    let tok = s
        .atomic_batch(
            "model",
            &[
                BatchOp::meta_put(b"a", b"1"),
                BatchOp::page_alloc_init("kv", pat(4096, 4)),
                BatchOp::meta_put(b"b", b"2"),
            ],
        )
        .unwrap();
    assert_eq!(tok.allocated.len(), 1);
    assert!(s.metrics().fsync_count > after.fsync_count);
    let allocated = tok.allocated[0];
    drop(sp);
    s.close().unwrap();
    let s2 = open_persistent(&dir, Durability::Strict);
    let sp2 = s2.page_space("model", "kv").unwrap();
    let mut reopened_buf = vec![0u8; 4096];
    sp2.read_into(allocated, &mut reopened_buf).unwrap();
    assert_eq!(reopened_buf, pat(4096, 4));
    assert_eq!(s2.meta_get("model", b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(s2.meta_get("model", b"b").unwrap(), Some(b"2".to_vec()));
    drop(sp2);
    s2.close().unwrap();
}

#[test]
fn savepoints_nested_rollback_release_and_mtp_tentative_flow() {
    let store = PageStore::open(PageStoreOptions::ephemeral()).unwrap();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "kv", PageClass::Page4K, 16)
        .unwrap();
    let d0 = pat(4096, 1);
    let d1 = pat(4096, 2);
    let p0 = space.alloc().unwrap();
    let p1 = space.alloc().unwrap();
    space.write_from(p0, &d0).unwrap();
    space.write_from(p1, &d1).unwrap();
    store.meta_put("model", b"prefix/0", b"committed").unwrap();
    let base_gen = store.namespace_usage("model").unwrap().generation;

    let sp1 = store.savepoint("model").unwrap();
    // Tentative changes: write existing, free existing, alloc new, metadata.
    let d0_mod = pat(4096, 55);
    space.write_from(p0, &d0_mod).unwrap();
    space.free(p1).unwrap();
    let pt = space.alloc().unwrap();
    space.write_from(pt, &pat(4096, 66)).unwrap();
    store.meta_put("model", b"prefix/rejected", b"1").unwrap();
    store.meta_delete("model", b"prefix/0").unwrap();
    // Nested savepoint rolls back only its own changes.
    let sp2 = store.savepoint("model").unwrap();
    let pt2 = space.alloc().unwrap();
    space.write_from(pt2, &pat(4096, 77)).unwrap();
    store.meta_put("model", b"nested", b"yes").unwrap();
    store.rollback_to(sp2).unwrap();
    assert_eq!(store.meta_get("model", b"nested").unwrap(), None);
    let mut buf = vec![0u8; 4096];
    assert!(matches!(
        space.read_into(pt2, &mut buf),
        Err(PageError::PageNotAllocated(_))
    ));
    space.read_into(p0, &mut buf).unwrap();
    assert_eq!(buf, d0_mod);
    assert_eq!(
        store.meta_get("model", b"prefix/rejected").unwrap(),
        Some(b"1".to_vec())
    );

    // Rollback to outer savepoint restores everything, including freed page.
    store.rollback_to(sp1).unwrap();
    space.read_into(p0, &mut buf).unwrap();
    assert_eq!(buf, d0);
    space.read_into(p1, &mut buf).unwrap();
    assert_eq!(buf, d1);
    assert_eq!(space.stats().allocated_pages, 2);
    assert_eq!(space.stats().retired_pages, 0);
    assert_eq!(space.stats().free_pages, 14);
    assert_eq!(
        store.meta_get("model", b"prefix/0").unwrap(),
        Some(b"committed".to_vec())
    );
    assert_eq!(store.meta_get("model", b"prefix/rejected").unwrap(), None);
    assert!(matches!(
        space.read_into(pt, &mut buf),
        Err(PageError::PageNotAllocated(_)) | Err(PageError::StaleGeneration { .. })
    ));
    assert_eq!(store.stats().global_used_pages, 2);
    assert!(store.namespace_usage("model").unwrap().generation > base_gen);
    // Keep sp1 alive across rollback; release makes it invalid.
    store.rollback_to(sp1).unwrap();
    store.release(sp1).unwrap();
    assert!(matches!(
        store.rollback_to(sp1),
        Err(PageError::SavepointNotFound(_))
    ));

    // Release/commit path keeps changes.
    let sp3 = store.savepoint("model").unwrap();
    let pacc = space.alloc().unwrap();
    space.write_from(pacc, &pat(4096, 88)).unwrap();
    store.meta_put("model", b"prefix/accepted", b"2").unwrap();
    store.release(sp3).unwrap();
    assert_eq!(
        store.meta_get("model", b"prefix/accepted").unwrap(),
        Some(b"2".to_vec())
    );
    space.read_into(pacc, &mut buf).unwrap();
    assert_eq!(buf, pat(4096, 88));
    assert_eq!(store.stats().global_used_pages, 3);
    assert!(matches!(
        store.rollback_to(sp3),
        Err(PageError::SavepointNotFound(_))
    ));

    // Rollback pre-check rejects rolled-back page with active lease, no change.
    let sp4 = store.savepoint("model").unwrap();
    let ple = space.alloc().unwrap();
    store.meta_put("model", b"leased-rollback", b"x").unwrap();
    let lease = space.lease_page(ple, PageLeaseMode::Read).unwrap();
    let err = store.rollback_to(sp4).unwrap_err();
    assert!(matches!(err, PageError::PageLeased { .. }));
    assert_eq!(
        store.meta_get("model", b"leased-rollback").unwrap(),
        Some(b"x".to_vec())
    );
    assert_eq!(space.stats().allocated_pages, 4);
    drop(lease);
    store.rollback_to(sp4).unwrap();
    store.release(sp4).unwrap();
    assert_eq!(store.meta_get("model", b"leased-rollback").unwrap(), None);
    assert_eq!(store.stats().global_used_pages, 3);

    // MTP-style mixed tentative accept/reject loop (K<=3, all paths leak-free).
    let base_allocated = space.stats().allocated_pages;
    for round in 0..40u32 {
        let sp = store.savepoint("model").unwrap();
        let k = (round as usize % 3) + 1;
        let mut tentative = Vec::new();
        for i in 0..k {
            let p = space.alloc().unwrap();
            space
                .write_from(p, &pat(space.page_size(), (round + i as u32) as u8))
                .unwrap();
            tentative.push(p);
        }
        store
            .meta_put("model", b"tentative", &round.to_le_bytes())
            .unwrap();
        let mode = round % 3;
        if mode == 0 {
            // Entire tentative step rejected.
            store.rollback_to(sp).unwrap();
            store.release(sp).unwrap();
            assert_eq!(space.stats().allocated_pages, base_allocated);
            assert_eq!(store.meta_get("model", b"tentative").unwrap(), None);
        } else if mode == 1 {
            // All accepted.
            store.release(sp).unwrap();
            assert_eq!(space.stats().allocated_pages, base_allocated + k as u32);
            // Free accepted tentative pages and clear meta for next round.
            store.meta_delete("model", b"tentative").unwrap();
            for p in tentative {
                space.free(p).unwrap();
            }
            assert_eq!(space.stats().allocated_pages, base_allocated);
        } else {
            // Partial accept: reject later pages inside the tentative step, then commit.
            let accepted = 1usize.min(k);
            for p in tentative.iter().skip(accepted) {
                space.free(*p).unwrap();
            }
            store
                .meta_put("model", b"tentative-partial", &round.to_le_bytes())
                .unwrap();
            store.release(sp).unwrap();
            assert_eq!(
                space.stats().allocated_pages,
                base_allocated + accepted as u32
            );
            store.meta_delete("model", b"tentative").unwrap();
            store.meta_delete("model", b"tentative-partial").unwrap();
            for p in tentative.into_iter().take(accepted) {
                space.free(p).unwrap();
            }
            assert_eq!(space.stats().allocated_pages, base_allocated);
        }
        assert_eq!(
            store.stats().global_used_pages as u32,
            space.stats().allocated_pages
        );
    }
    assert_eq!(space.stats().retired_pages, 0);
    assert_eq!(space.stats().free_pages, 16 - base_allocated);
}

#[test]
fn namespace_quota_drop_recycle_deferred_lease_and_two_instance_isolation() {
    let tmp = tempfile::tempdir().unwrap();
    let dir_a = tmp.path().join("store-a");
    let dir_b = tmp.path().join("store-b");
    let a = open_persistent(&dir_a, Durability::Relaxed);
    let b = open_persistent(&dir_b, Durability::Relaxed);
    a.create_namespace("same", Some(Quota::both(2, 8192)))
        .unwrap();
    b.create_namespace("same", None).unwrap();
    let sa = a
        .create_page_space("same", "kv", PageClass::Page4K, 8)
        .unwrap();
    let sb = b
        .create_page_space("same", "kv", PageClass::Page4K, 8)
        .unwrap();
    let pa = sa.alloc().unwrap();
    let pb = sb.alloc().unwrap();
    let da = pat(4096, 3);
    let db = pat(4096, 200);
    sa.write_from(pa, &da).unwrap();
    sb.write_from(pb, &db).unwrap();
    a.meta_put("same", b"owner", b"a").unwrap();
    b.meta_put("same", b"owner", b"b").unwrap();
    let mut buf = vec![0u8; 4096];
    sa.read_into(pa, &mut buf).unwrap();
    assert_eq!(buf, da);
    sb.read_into(pb, &mut buf).unwrap();
    assert_eq!(buf, db);
    assert_eq!(a.meta_get("same", b"owner").unwrap(), Some(b"a".to_vec()));
    assert_eq!(b.meta_get("same", b"owner").unwrap(), Some(b"b".to_vec()));
    assert_eq!(a.stats().namespaces, 1);
    assert_eq!(b.stats().namespaces, 1);

    // Namespace quota enforced; second page ok, third rejected.
    let _pa2 = sa.alloc().unwrap();
    let qerr = sa.alloc().unwrap_err();
    assert!(matches!(qerr, PageError::QuotaExceeded { .. }));
    assert!(qerr.to_string().contains("namespace:same"));
    assert_eq!(sa.stats().allocated_pages, 2);

    // Drop namespace with a leased page: safe deferred lease read, no UAF.
    let lease = sa.lease_page(pa, PageLeaseMode::Read).unwrap();
    let sp_active = a.savepoint("same").unwrap();
    // Savepoints block drop; release then drop.
    assert!(matches!(
        a.drop_namespace("same"),
        Err(PageError::SavepointActive)
    ));
    a.release(sp_active).unwrap();
    let report = a.drop_namespace("same").unwrap();
    assert_eq!(report.namespace, "same");
    assert_eq!(report.spaces_dropped, 1);
    assert_eq!(report.pages_freed, 2);
    assert_eq!(report.bytes_freed, 2 * 4096);
    assert_eq!(report.pages_deferred, 1);
    assert_eq!(report.meta_entries_removed, 1);
    // Existing lease remains readable; old handle cannot allocate/read.
    assert_eq!(lease.as_slice(), da.as_slice());
    assert!(matches!(
        sa.alloc(),
        Err(PageError::SpaceDropped { .. }) | Err(PageError::NamespaceDropped(_))
    ));
    assert!(matches!(
        a.page_space("same", "kv"),
        Err(PageError::NamespaceNotFound(_))
    ));
    assert_eq!(a.stats().global_used_pages, 0);
    drop(lease);

    // Global quota / namespace usage recycled: recreate and allocate again.
    a.create_namespace("same", Some(Quota::pages(2))).unwrap();
    let sa2 = a
        .create_page_space("same", "kv2", PageClass::Page4K, 4)
        .unwrap();
    let p1 = sa2.alloc().unwrap();
    let p2 = sa2.alloc().unwrap();
    assert_eq!(sa2.stats().allocated_pages, 2);
    assert_eq!(a.stats().global_used_pages, 2);
    // Other store is completely isolated.
    assert_eq!(b.stats().allocated_pages, 1);
    assert_eq!(b.meta_get("same", b"owner").unwrap(), Some(b"b".to_vec()));
    sa2.free(p1).unwrap();
    sa2.free(p2).unwrap();
    drop(sa);
    drop(sb);
    drop(sa2);
    a.close().unwrap();
    b.close().unwrap();
}

#[test]
fn metrics_counters_reflect_operations_and_errors() {
    let store = PageStore::open(PageStoreOptions::ephemeral()).unwrap();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "m", PageClass::Page4K, 1)
        .unwrap();
    let p = space.alloc().unwrap();
    space.write_from(p, &pat(4096, 1)).unwrap();
    let mut buf = vec![0u8; 4096];
    space.read_into(p, &mut buf).unwrap();
    let lease = space.lease_page(p, PageLeaseMode::Read).unwrap();
    assert_eq!(store.metrics().leased_pages, 1);
    drop(lease);
    assert_eq!(store.metrics().leased_pages, 0);
    let sp = store.savepoint("model").unwrap();
    store.meta_put("model", b"k", b"v").unwrap();
    store.rollback_to(sp).unwrap();
    store.release(sp).unwrap();
    let tok = store
        .atomic_batch("model", &[BatchOp::meta_put(b"batch", b"ok")])
        .unwrap();
    assert_eq!(tok.ops_applied, 1);
    space.free(p).unwrap();

    // Generate explicit errors of several kinds.
    let _ = space.alloc().unwrap(); // capacity now full
    let err = space.alloc().unwrap_err();
    assert!(matches!(err, PageError::OutOfPages { .. }));
    let p2 = space.alloc().err();
    let _ = p2;
    let _ = space.write_from(p, &[0u8; 10]).unwrap_err();
    let _ = space.read_into(p, &mut [0u8; 10]).unwrap_err();
    let _ = store
        .atomic_batch("model", &[BatchOp::page_alloc("m")])
        .unwrap_err();
    let _ = store.meta_get("missing", b"k").unwrap_err();

    let m = store.metrics();
    assert!(m.ops > 0);
    assert!(m.read_ops > 0);
    assert!(m.write_ops > 0);
    assert!(m.allocs >= 2);
    assert!(m.frees >= 1);
    assert!(m.batches_committed >= 1);
    assert!(m.batches_failed >= 1);
    assert!(m.savepoints_created >= 1);
    assert!(m.rollbacks >= 1);
    assert!(m.total_leases >= 1);
    assert_eq!(m.leased_pages, 0);
    assert!(m.errors >= 4);
    assert_eq!(m.fsync_count, 0);
    assert_eq!(m.wal_bytes_total, 0);
    assert_eq!(m.disk_write_calls, 0);
    let st = store.stats();
    assert_eq!(st.spaces, 1);
    assert_eq!(st.classes[0].class, PageClass::Page4K);
    assert_eq!(st.classes[0].allocated_pages, 1);
}
