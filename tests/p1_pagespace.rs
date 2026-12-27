use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use nexusdb::{PageClass, PageError, PageId, PageLeaseMode, PageStore, PageStoreOptions, Quota};

fn ephemeral_store() -> PageStore {
    PageStore::open(PageStoreOptions::ephemeral()).unwrap()
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

#[test]
fn alloc_free_reuse_generation_views_and_stats() {
    let store = ephemeral_store();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "kv", PageClass::Page16K, 4)
        .unwrap();
    assert_eq!(space.page_size(), 16 * 1024);
    assert_eq!(space.page_class(), PageClass::Page16K);
    assert_eq!(space.capacity_pages(), 4);

    let mut pages = Vec::new();
    for i in 0..4u8 {
        let page = space.alloc().unwrap();
        assert_eq!(page.index(), u32::from(i));
        assert_eq!(page.generation(), 1);
        let data = pattern(space.page_size(), i.wrapping_mul(37));
        space.write_from(page, &data).unwrap();
        pages.push((page, data));
    }
    let st = space.stats();
    assert_eq!(st.allocated_pages, 4);
    assert_eq!(st.free_pages, 0);
    assert_eq!(st.retired_pages, 0);
    assert_eq!(st.leased_pages, 0);
    assert_eq!(st.allocated_bytes, 4 * 16 * 1024);
    assert_eq!(st.capacity_bytes, 4 * 16 * 1024);

    // Capacity exhaustion is explicit.
    let err = space.alloc().unwrap_err();
    assert!(matches!(err, PageError::OutOfPages { capacity: 4, .. }));
    assert_eq!(err.code(), "OUT_OF_PAGES");

    // Byte-exact roundtrip through all read/write views.
    for (page, data) in &pages {
        let mut buf = vec![0u8; space.page_size()];
        assert_eq!(space.read_into(*page, &mut buf).unwrap(), space.page_size());
        assert_eq!(&buf, data);
        space
            .with_page(*page, |bytes| assert_eq!(bytes, data.as_slice()))
            .unwrap();
        let lease = space.lease_page(*page, PageLeaseMode::Read).unwrap();
        assert_eq!(lease.as_slice(), data.as_slice());
        lease.with_bytes(|bytes| assert_eq!(bytes, data.as_slice()));
        drop(lease);
    }

    // with_page_mut and write_from bounds errors.
    let first = pages[0].0;
    let mut mutated = pages[0].1.clone();
    mutated[10] ^= 0xff;
    space
        .with_page_mut(first, |bytes| bytes.copy_from_slice(&mutated))
        .unwrap();
    let mut check = vec![0u8; space.page_size()];
    space.read_into(first, &mut check).unwrap();
    assert_eq!(check, mutated);
    let bad_read = space.read_into(first, &mut [0u8; 16]).unwrap_err();
    assert!(matches!(bad_read, PageError::InvalidBufferLen { .. }));
    let bad_write = space.write_from(first, &[1, 2, 3]).unwrap_err();
    assert!(matches!(bad_write, PageError::InvalidBufferLen { .. }));

    // Free + reuse updates generation and rejects stale ids.
    let old = pages[0].0;
    space.free(old).unwrap();
    let freed_err = space.read_into(old, &mut check).unwrap_err();
    assert!(matches!(freed_err, PageError::PageNotAllocated(_)));
    assert_eq!(space.stats().free_pages, 1);
    assert_eq!(space.stats().allocated_pages, 3);
    let reused = space.alloc().unwrap();
    assert_eq!(reused.index(), old.index());
    assert!(reused.generation() > old.generation());
    let stale_err = space.read_into(old, &mut check).unwrap_err();
    assert!(matches!(stale_err, PageError::StaleGeneration { .. }));

    // Fresh allocation is zeroed, then free everything and verify accounting.
    let zero_buf = vec![0u8; space.page_size()];
    space
        .with_page(reused, |b| assert_eq!(b, zero_buf.as_slice()))
        .unwrap();
    for (page, _) in &pages[1..] {
        space.free(*page).unwrap();
    }
    space.free(reused).unwrap();
    let st = space.stats();
    assert_eq!(st.allocated_pages, 0);
    assert_eq!(st.free_pages, 4);
    assert_eq!(st.retired_pages, 0);
    assert_eq!(st.leased_pages, 0);
    assert_eq!(st.allocated_bytes, 0);

    // Stale id validation: out of bounds and future generation.
    let invalid = space.read_into(PageId::new(99, 1), &mut check).unwrap_err();
    assert!(matches!(invalid, PageError::InvalidPageId(_)));
    let future = space.read_into(PageId::new(0, 99), &mut check).unwrap_err();
    assert!(matches!(future, PageError::StaleGeneration { .. }));

    // Active handle prevents close; after drop it succeeds.
    let err = store.close().unwrap_err();
    assert!(matches!(err, PageError::ActiveHandles));
    assert_eq!(err.code(), "ACTIVE_HANDLES");
    drop(space);
    store.close().unwrap();
}

#[test]
fn lease_protection_conflicts_and_write_lease_views() {
    let store = ephemeral_store();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "lease", PageClass::Page4K, 2)
        .unwrap();
    let page = space.alloc().unwrap();
    let data = pattern(space.page_size(), 7);
    space.write_from(page, &data).unwrap();

    // Shared read leases coexist and reject free/mutation.
    let lease1 = space.lease_page(page, PageLeaseMode::Read).unwrap();
    let lease2 = space.lease_page(page, PageLeaseMode::Read).unwrap();
    assert_eq!(space.stats().leased_pages, 1);
    assert_eq!(space.stats().lease_count, 2);
    let free_err = space.free(page).unwrap_err();
    assert!(matches!(free_err, PageError::PageLeased { .. }));
    assert_eq!(free_err.code(), "PAGE_LEASED");
    let mut buf = vec![0u8; space.page_size()];
    space.read_into(page, &mut buf).unwrap();
    assert_eq!(buf, data);
    let wl_err = space.lease_page(page, PageLeaseMode::Write).unwrap_err();
    assert!(matches!(wl_err, PageError::LeaseConflict { .. }));
    let write_err = space
        .write_from(page, &data)
        .expect_err("write_from must fail while read lease exists");
    assert!(matches!(write_err, PageError::PageLeased { .. }));
    assert_eq!(
        space.with_page_mut(page, |b| b[0] = 1).unwrap_err().code(),
        "PAGE_LEASED"
    );
    drop(lease2);
    assert_eq!(space.stats().lease_count, 1);
    assert!(matches!(
        space.free(page).unwrap_err(),
        PageError::PageLeased { .. }
    ));
    drop(lease1);
    assert_eq!(space.stats().leased_pages, 0);
    assert_eq!(space.stats().lease_count, 0);

    // Exclusive write lease allows direct mutable view and blocks other access.
    let mut wlease = space.lease_page(page, PageLeaseMode::Write).unwrap();
    assert_eq!(wlease.mode(), PageLeaseMode::Write);
    wlease
        .with_bytes_mut(|bytes| {
            bytes[0] = 0xAA;
            bytes[1] = 0xBB;
        })
        .unwrap();
    assert_eq!(wlease.as_slice()[..2], [0xAA, 0xBB]);
    let read_conflict = space.lease_page(page, PageLeaseMode::Read).unwrap_err();
    assert!(matches!(read_conflict, PageError::LeaseConflict { .. }));
    let with_page_conflict = space.with_page(page, |bytes| bytes[0]).unwrap_err();
    assert!(matches!(
        with_page_conflict,
        PageError::LeaseConflict { .. }
    ));
    assert!(matches!(
        space.free(page).unwrap_err(),
        PageError::PageLeased { .. }
    ));
    drop(wlease);

    // A Read lease cannot use with_bytes_mut.
    let mut rlease = space.lease_page(page, PageLeaseMode::Read).unwrap();
    assert!(matches!(
        rlease.with_bytes_mut(|_| ()).unwrap_err(),
        PageError::LeaseConflict { .. }
    ));
    drop(rlease);
    space.free(page).unwrap();
}

#[test]
fn quota_namespace_and_global() {
    let store = PageStore::open(
        PageStoreOptions::ephemeral().with_default_namespace_quota(Quota::pages(2)),
    )
    .unwrap();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "q", PageClass::Page8K, 8)
        .unwrap();
    let a = space.alloc().unwrap();
    let b = space.alloc().unwrap();
    let err = space.alloc().unwrap_err();
    assert!(matches!(err, PageError::QuotaExceeded { .. }));
    assert_eq!(err.code(), "QUOTA_EXCEEDED");
    assert!(err.to_string().contains("namespace:model"));
    let st = space.stats();
    assert_eq!(st.allocated_pages, 2);
    assert_eq!(st.capacity_pages, 8);
    assert_eq!(st.free_pages, 6);
    space.free(a).unwrap();
    let c = space.alloc().unwrap();
    assert_eq!(space.stats().allocated_pages, 2);
    space.free(b).unwrap();
    space.free(c).unwrap();

    // Global quota across namespaces.
    let store =
        PageStore::open(PageStoreOptions::ephemeral().with_global_quota(Quota::pages(3))).unwrap();
    for ns in ["a", "b"] {
        store.create_namespace(ns, None).unwrap();
    }
    let sa = store
        .create_page_space("a", "p", PageClass::Page4K, 4)
        .unwrap();
    let sb = store
        .create_page_space("b", "p", PageClass::Page4K, 4)
        .unwrap();
    let p1 = sa.alloc().unwrap();
    let p2 = sa.alloc().unwrap();
    let p3 = sb.alloc().unwrap();
    let err = sb.alloc().unwrap_err();
    assert!(matches!(err, PageError::QuotaExceeded { .. }));
    assert!(err.to_string().contains("global"));
    sa.free(p1).unwrap();
    let _p4 = sb.alloc().unwrap();
    sa.free(p2).unwrap();
    sb.free(p3).unwrap();
    drop(sa);
    drop(sb);
    store.close().unwrap();
}

#[test]
fn batch_gather_scatter_and_error_isolation() {
    let store = ephemeral_store();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "batch", PageClass::Page4K, 8)
        .unwrap();
    let pages: Vec<PageId> = (0..4).map(|_| space.alloc().unwrap()).collect();
    let d0 = pattern(space.page_size(), 1);
    let d1 = pattern(space.page_size(), 2);
    let d2 = pattern(space.page_size(), 3);
    let bad_len = vec![0u8; 10];
    let freed = space.alloc().unwrap();
    space.free(freed).unwrap();

    // Scatter with one bad length and one stale id: valid items still apply.
    let items: Vec<(PageId, &[u8])> = vec![
        (pages[0], &d0),
        (pages[1], &bad_len),
        (freed, &d0),
        (pages[2], &d1),
    ];
    let results = space.write_pages(&items);
    assert_eq!(results.len(), 4);
    assert!(results[0].is_ok());
    assert!(matches!(
        results[1],
        Err(PageError::InvalidBufferLen { .. })
    ));
    let stale = results[2].as_ref().unwrap_err();
    assert!(matches!(stale, PageError::PageNotAllocated(_)));
    assert!(results[3].is_ok());
    let before = store.metrics().errors;
    assert!(before >= 2);

    // Gather into caller buffers with per-item errors.
    let mut b0 = vec![0u8; 4096];
    let mut b1 = vec![0u8; 16]; // too small
    let mut b2 = vec![0u8; 4096];
    let mut b3 = vec![0u8; 4096];
    let mut buffers: [&mut [u8]; 4] = [&mut b0, &mut b1, &mut b2, &mut b3];
    let reads = space
        .read_pages_into(&[pages[0], pages[1], freed, pages[2]], &mut buffers)
        .unwrap();
    assert_eq!(reads.len(), 4);
    assert_eq!(reads[0].as_ref().unwrap(), &4096);
    assert!(matches!(reads[1], Err(PageError::InvalidBufferLen { .. })));
    assert!(matches!(reads[2], Err(PageError::PageNotAllocated(_))));
    assert_eq!(reads[3].as_ref().unwrap(), &4096);
    // `buffers` (array of `&mut [u8]`) is not used again; NLL ends the
    // borrows after `read_pages_into`, so b0/b3 can be inspected directly.
    assert_eq!(b0, d0);
    assert_eq!(b3, d1);

    // Correct-size buffer for page 3 and batch of 16 scatter/gather roundtrip.
    let mut b3_full = vec![0u8; 4096];
    let mut bufs: [&mut [u8]; 1] = [&mut b3_full];
    space.read_pages_into(&[pages[3]], &mut bufs).unwrap()[0]
        .as_ref()
        .unwrap();
    let payload = pattern(space.page_size(), 9);
    space.write_from(pages[3], &payload).unwrap();
    let mut batch_items: Vec<(PageId, &[u8])> = Vec::new();
    let mut owned_payloads: Vec<Vec<u8>> = Vec::new();
    for i in 0..16 {
        owned_payloads.push(pattern(space.page_size(), (i * 13) as u8));
    }
    // Capacity only 8; reuse pages in a cycle for a 16-item batch.
    for (i, payload) in owned_payloads.iter().enumerate() {
        batch_items.push((pages[i % pages.len()], payload.as_slice()));
    }
    let batch_res = space.write_pages(&batch_items);
    assert!(batch_res.iter().all(|r| r.is_ok()));
    let mut outs: Vec<Vec<u8>> = (0..16).map(|_| vec![0u8; 4096]).collect();
    let mut out_refs: Vec<&mut [u8]> = outs.iter_mut().map(|v| v.as_mut_slice()).collect();
    let read_pages: Vec<PageId> = (0..16).map(|i| pages[i % pages.len()]).collect();
    let read_res = space.read_pages_into(&read_pages, &mut out_refs).unwrap();
    assert!(read_res.iter().all(|r| r.is_ok()));
    drop(out_refs);
    // Last write to each page in the batch is the final payload for that index.
    for i in 0..16 {
        let p = pages[i % pages.len()];
        let mut buf = vec![0u8; 4096];
        space.read_into(p, &mut buf).unwrap();
        let last_write = (0..16)
            .rev()
            .find(|j| j % pages.len() == i % pages.len())
            .unwrap();
        assert_eq!(buf, owned_payloads[last_write]);
    }
    let _ = d2;
}

#[test]
fn epoch_grace_retires_and_reclaims_pages() {
    let store = ephemeral_store();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "epoch", PageClass::Page4K, 4)
        .unwrap();
    let guard = space.pin_epoch();
    assert!(guard.epoch() >= 2);
    let old = space.alloc().unwrap();
    let fill = vec![0x5Au8; space.page_size()];
    space.write_from(old, &fill).unwrap();
    space.free(old).unwrap();
    let st = space.stats();
    assert_eq!(st.allocated_pages, 0);
    assert_eq!(st.retired_pages, 1);
    assert_eq!(st.free_pages, 3);
    assert_eq!(st.retired_total, 1);
    assert_eq!(st.reclaimed_pages, 0);

    // While the pre-retirement guard is pinned, the retired slot is not reused.
    let next = space.alloc().unwrap();
    assert_ne!(next.index(), old.index());
    assert_eq!(space.stats().retired_pages, 1);
    assert_eq!(space.reclaim(), 0);
    drop(guard);
    // Dropping the last blocking guard attempts immediate reclamation.
    let st = space.stats();
    assert_eq!(st.retired_pages, 0);
    assert_eq!(st.reclaimed_pages, 1);
    let mut reused_old = false;
    for _ in 0..4 {
        let p = space.alloc().unwrap();
        if p.index() == old.index() {
            assert!(p.generation() > old.generation());
            reused_old = true;
            break;
        }
    }
    assert!(reused_old, "reclaimed slot must become reusable");
    let stale = space
        .read_into(old, &mut vec![0u8; space.page_size()])
        .unwrap_err();
    assert!(matches!(stale, PageError::StaleGeneration { .. }));
}

#[test]
fn concurrent_readers_and_writers_no_tearing_or_uaf() {
    let store = ephemeral_store();
    store.create_namespace("model", None).unwrap();
    let space = Arc::new(
        store
            .create_page_space("model", "concurrent", PageClass::Page4K, 16)
            .unwrap(),
    );
    let pages: Arc<Vec<PageId>> = Arc::new((0..8).map(|_| space.alloc().unwrap()).collect());
    for p in pages.iter() {
        space.write_from(*p, &vec![7u8; space.page_size()]).unwrap();
    }
    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for reader_id in 0..6 {
        let space = space.clone();
        let pages = pages.clone();
        let stop = stop.clone();
        handles.push(thread::spawn(move || {
            let mut buf = vec![0u8; space.page_size()];
            let mut iters = 0u64;
            while !stop.load(Ordering::Relaxed) || iters < 500 {
                let page = pages[(reader_id + iters as usize) % pages.len()];
                match iters % 3 {
                    0 => {
                        space
                            .with_page(page, |bytes| {
                                let first = bytes[0];
                                assert!(bytes.iter().all(|b| *b == first));
                            })
                            .unwrap();
                    }
                    1 => {
                        space.read_into(page, &mut buf).unwrap();
                        let first = buf[0];
                        assert!(buf.iter().all(|b| *b == first));
                    }
                    _ => {
                        let lease = space.lease_page(page, PageLeaseMode::Read).unwrap();
                        let first = lease.as_slice()[0];
                        assert!(lease.as_slice().iter().all(|b| *b == first));
                    }
                }
                iters += 1;
                if iters > 20_000 {
                    break;
                }
            }
            assert!(iters >= 500);
        }));
    }
    // Writer 1: overwrites stable pages with a uniform value (no tearing).
    let space_w = space.clone();
    let pages_w = pages.clone();
    let stop_w = stop.clone();
    let writer = thread::spawn(move || {
        for i in 0..800usize {
            let page = pages_w[i % pages_w.len()];
            let val = (i % 200 + 20) as u8;
            let buf = vec![val; space_w.page_size()];
            loop {
                match space_w.write_from(page, &buf) {
                    Ok(()) => break,
                    Err(PageError::PageLeased { .. }) => std::thread::yield_now(),
                    Err(err) => panic!("write_from failed: {err}"),
                }
            }
            if i % 7 == 0 {
                let val2 = (i % 200 + 21) as u8;
                loop {
                    match space_w.with_page_mut(page, |bytes| {
                        for b in bytes.iter_mut() {
                            *b = val2;
                        }
                    }) {
                        Ok(()) => break,
                        Err(PageError::PageLeased { .. }) => std::thread::yield_now(),
                        Err(err) => panic!("with_page_mut failed: {err}"),
                    }
                }
            }
        }
        stop_w.store(true, Ordering::Relaxed);
    });
    // Writer 2: alloc/free + epoch churn on extra slots.
    let space_alloc = space.clone();
    let stop_alloc = stop.clone();
    let alloc_writer = thread::spawn(move || {
        let mut count = 0usize;
        while !stop_alloc.load(Ordering::Relaxed) || count < 200 {
            let guard = space_alloc.pin_epoch();
            let p = space_alloc.alloc().unwrap();
            space_alloc
                .write_from(p, &vec![(count % 250) as u8; space_alloc.page_size()])
                .unwrap();
            space_alloc.free(p).unwrap();
            drop(guard);
            count += 1;
            if count > 5000 {
                break;
            }
        }
        assert!(count >= 200);
    });
    writer.join().unwrap();
    for h in handles {
        h.join().unwrap();
    }
    alloc_writer.join().unwrap();
    // Stable pages remain uniform after concurrent writes.
    for p in pages.iter() {
        let mut buf = vec![0u8; space.page_size()];
        space.read_into(*p, &mut buf).unwrap();
        let first = buf[0];
        assert!(buf.iter().all(|b| *b == first));
    }
    for p in pages.iter() {
        space.free(*p).unwrap();
    }
    assert_eq!(space.reclaim(), 0);
    let st = space.stats();
    assert_eq!(st.allocated_pages, 0);
    assert_eq!(st.leased_pages, 0);
    assert_eq!(st.retired_pages, 0);
}

#[test]
fn long_alloc_free_pressure_has_no_leak() {
    let store = ephemeral_store();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "pressure", PageClass::Page8K, 32)
        .unwrap();
    let mut buf = vec![0u8; space.page_size()];
    for i in 0..1500u32 {
        let guard = if i % 17 == 0 {
            Some(space.pin_epoch())
        } else {
            None
        };
        let page = space.alloc().unwrap();
        let fill = (i % 251) as u8;
        buf.fill(fill);
        space.write_from(page, &buf).unwrap();
        {
            let mut lease = space.lease_page(page, PageLeaseMode::Write).unwrap();
            lease
                .with_bytes_mut(|bytes| {
                    bytes[0] = fill.wrapping_add(1);
                })
                .unwrap();
            assert_eq!(lease.as_slice()[0], fill.wrapping_add(1));
        }
        let lease = space.lease_page(page, PageLeaseMode::Read).unwrap();
        assert_eq!(lease.as_slice()[0], fill.wrapping_add(1));
        drop(lease);
        space.free(page).unwrap();
        drop(guard);
    }
    let st = space.stats();
    assert_eq!(st.allocated_pages, 0);
    assert_eq!(st.free_pages, 32);
    assert_eq!(st.retired_pages, 0);
    assert_eq!(st.leased_pages, 0);
    assert_eq!(st.lease_count, 0);
    let metrics = store.metrics();
    assert_eq!(metrics.errors, 0);
    assert_eq!(metrics.allocs, 1500);
    assert_eq!(metrics.frees, 1500);
    assert!(metrics.total_leases >= 3000);
    assert_eq!(metrics.leased_pages, 0);
    assert_eq!(metrics.fsync_count, 0);
    assert_eq!(metrics.wal_bytes_written, 0);
    assert_eq!(metrics.wal_bytes_buffered, 0);
    assert_eq!(metrics.disk_write_calls, 0);
    let store_stats = store.stats();
    assert_eq!(store_stats.allocated_pages, 0);
    assert_eq!(store_stats.spaces, 1);
    assert_eq!(store_stats.classes[1].class, PageClass::Page8K);
    assert_eq!(store_stats.classes[1].capacity_bytes, 32 * 8 * 1024);
}
