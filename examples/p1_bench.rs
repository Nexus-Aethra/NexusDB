//! P1 microbenchmark: PageSpace fixed-page API vs embedded Table Vec path.
//!
//! Run with:
//!   cargo run --release --example p1_bench
//!
//! This is a host-CPU microbenchmark, not a MI50/GPU benchmark. PageSpace
//! uses the Ephemeral store (zero-copy views, no tag/BTree, no WAL); Table
//! uses the existing embedded API with default options and a temp data_dir.

use std::hint::black_box;
use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use nexusdb::{EmbeddedOptions, NexusDb, PageClass, PageLeaseMode, PageStore, PageStoreOptions};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "nexusdb-p1-bench-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn bench_pagespace() {
    let store = PageStore::open(PageStoreOptions::ephemeral()).unwrap();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "kv", PageClass::Page16K, 512)
        .unwrap();
    let page_bytes = space.page_size();
    println!("p1_bench: pagespace_page_bytes={page_bytes}");

    // alloc + free pair (fresh pages are zeroed).
    for _ in 0..2000 {
        let p = space.alloc().unwrap();
        space.free(p).unwrap();
    }
    let iters = 100_000usize;
    let t = Instant::now();
    for _ in 0..iters {
        let p = space.alloc().unwrap();
        space.free(p).unwrap();
        black_box(p);
    }
    report_ns("pagespace_alloc_free_pair", iters, t.elapsed().as_nanos());

    // Hot single-page operations.
    let page = space.alloc().unwrap();
    let src = pattern(page_bytes, 17);
    space.write_from(page, &src).unwrap();
    let lease = space.lease_page(page, PageLeaseMode::Read).unwrap();
    let iters = 1_000_000usize;
    let t = Instant::now();
    for _ in 0..iters {
        let lease = space.lease_page(page, PageLeaseMode::Read).unwrap();
        black_box(lease.as_slice()[0]);
    }
    drop(lease);
    report_ns("pagespace_lease_read_view", iters, t.elapsed().as_nanos());

    let t = Instant::now();
    for _ in 0..iters {
        space
            .with_page(page, |bytes| {
                black_box(bytes[0]);
            })
            .unwrap();
    }
    report_ns("pagespace_with_page_read", iters, t.elapsed().as_nanos());

    let copy_iters = 200_000usize;
    let t = Instant::now();
    for _ in 0..copy_iters {
        space.write_from(page, &src).unwrap();
    }
    let ns = report_ns(
        "pagespace_write_from_16k",
        copy_iters,
        t.elapsed().as_nanos(),
    );
    report_gbps("pagespace_write_from_16k", copy_iters, page_bytes, ns);

    let mut dst = vec![0u8; page_bytes];
    let t = Instant::now();
    for _ in 0..copy_iters {
        space.read_into(page, &mut dst).unwrap();
    }
    let ns = report_ns(
        "pagespace_read_into_16k",
        copy_iters,
        t.elapsed().as_nanos(),
    );
    report_gbps("pagespace_read_into_16k", copy_iters, page_bytes, ns);

    // Batch gather/scatter curves.
    let pages: Vec<_> = (0..256).map(|_| space.alloc().unwrap()).collect();
    let payloads: Vec<Vec<u8>> = (0..256)
        .map(|i| pattern(page_bytes, (i % 251) as u8))
        .collect();
    for batch in [16usize, 64, 256] {
        let items: Vec<_> = pages[..batch]
            .iter()
            .zip(payloads[..batch].iter())
            .map(|(p, data)| (*p, data.as_slice()))
            .collect();
        let iters = match batch {
            16 => 8_000usize,
            64 => 2_000usize,
            _ => 500usize,
        };
        // Warmup.
        for _ in 0..10 {
            let res = space.write_pages(&items);
            assert!(res.iter().all(|r| r.is_ok()));
        }
        let total_pages = (iters * batch) as f64;
        let t = Instant::now();
        for _ in 0..iters {
            let res = space.write_pages(&items);
            assert!(res.iter().all(|r| r.is_ok()));
        }
        let ns_per_page = t.elapsed().as_nanos() as f64 / total_pages;
        println!(
            "p1_bench: pagespace_write_pages batch={batch} ns_per_page={ns_per_page:.1} pages_per_sec={:.0}",
            total_pages / (t.elapsed().as_secs_f64().max(1e-9))
        );

        let mut buffers: Vec<Vec<u8>> = (0..batch).map(|_| vec![0u8; page_bytes]).collect();
        let page_slice = &pages[..batch];
        let t = Instant::now();
        for _ in 0..iters {
            let mut refs: Vec<&mut [u8]> = buffers.iter_mut().map(|v| v.as_mut_slice()).collect();
            let res = space.read_pages_into(page_slice, &mut refs).unwrap();
            assert!(res.iter().all(|r| r.is_ok()));
            black_box(&buffers);
        }
        let ns_per_page = t.elapsed().as_nanos() as f64 / total_pages;
        println!(
            "p1_bench: pagespace_read_pages batch={batch} ns_per_page={ns_per_page:.1} pages_per_sec={:.0}",
            total_pages / (t.elapsed().as_secs_f64().max(1e-9))
        );
    }

    // Concurrent read throughput (4 threads, shared PageSpace).
    let space = Arc::new(space);
    let threads = 4usize;
    let per_thread = 100_000usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut joins = Vec::new();
    let t = Instant::now();
    for _ in 0..threads {
        let space = space.clone();
        let barrier = barrier.clone();
        joins.push(thread::spawn(move || {
            barrier.wait();
            for _ in 0..per_thread {
                space
                    .with_page(page, |bytes| {
                        black_box(bytes[0]);
                    })
                    .unwrap();
            }
        }));
    }
    for j in joins {
        j.join().unwrap();
    }
    let elapsed = t.elapsed();
    let total = (threads * per_thread) as f64;
    println!(
        "p1_bench: pagespace_concurrent_reads threads={threads} ops={} ns_per_op_wall={:.1} ops_per_sec={:.0}",
        threads * per_thread,
        elapsed.as_nanos() as f64 / total,
        total / elapsed.as_secs_f64().max(1e-9)
    );
    let metrics = store.metrics();
    println!(
        "p1_bench: pagespace_ephemeral_metrics fsync_count={} wal_bytes={} disk_write_calls={} errors={}",
        metrics.fsync_count, metrics.wal_bytes_total, metrics.disk_write_calls, metrics.errors
    );
    // Drop the Arc<PageSpace> clones before closing the store.
    drop(space);
    drop(pages);
    drop(payloads);
    drop(store);
}

fn report_ns(name: &str, iters: usize, nanos: u128) -> f64 {
    let ns = nanos as f64 / iters as f64;
    println!("p1_bench: {name} iters={iters} ns_per_op={ns:.1}");
    ns
}

fn report_gbps(name: &str, _iters: usize, bytes: usize, ns_per_op: f64) {
    let gbps = (bytes as f64) / (ns_per_op * 1e-9) / 1e9;
    println!("p1_bench: {name}_bandwidth_gbps={gbps:.2}");
}

fn bench_table() {
    let tmp = TempDir::new("table");
    let db = NexusDb::open(EmbeddedOptions::new(&tmp.0)).unwrap();
    let app = db.ensure_database("bench").unwrap();
    let table = app.create_table("kv").unwrap();
    let value = pattern(16 * 1024, 23);
    let set_n = 300usize;
    let keys: Vec<Vec<u8>> = (0..set_n)
        .map(|i| format!("bench-key-{i:08}").into_bytes())
        .collect();
    // Warmup.
    for key in keys.iter().take(10) {
        table.set(key, &value).unwrap();
    }
    let t = Instant::now();
    for key in &keys {
        table.set(key, &value).unwrap();
    }
    let set_ns = t.elapsed().as_nanos() as f64 / set_n as f64;
    println!("p1_bench: table_set_16k iters={set_n} ns_per_op={set_ns:.1}");

    let get_n = 3000usize;
    let t = Instant::now();
    for i in 0..get_n {
        let key = &keys[i % keys.len()];
        let got = table.get(key).unwrap().unwrap();
        black_box(got[0]);
        assert_eq!(got.len(), 16 * 1024);
    }
    let get_ns = t.elapsed().as_nanos() as f64 / get_n as f64;
    println!("p1_bench: table_get_16k iters={get_n} ns_per_op={get_ns:.1}");
    println!(
        "p1_bench: table_get_16k_bandwidth_gbps={:.2}",
        (16.0 * 1024.0) / (get_ns * 1e-9) / 1e9
    );
    drop(table);
    drop(app);
    db.close().unwrap();
}

fn main() {
    println!(
        "p1_bench: note=host-CPU release mode; PageSpace=Ephemeral; Table=NexusDb embedded default options (persistent temp dir, Vec<u8> get/set)"
    );
    bench_pagespace();
    bench_table();
}
