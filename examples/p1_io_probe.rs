//! Minimal I/O probe for verifying ephemeral/relaxed no-disk-write/no-fsync
//! behavior with metrics and strace.
//!
//! Usage:
//!   p1_io_probe ephemeral <data_dir_that_must_not_be_created>
//!   p1_io_probe relaxed <data_dir> [--flush]

use std::path::PathBuf;

use nexusdb::{BatchOp, Durability, PageClass, PageStore, PageStoreOptions};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mode = args.first().map(String::as_str).unwrap_or("ephemeral");
    let dir = PathBuf::from(args.get(1).expect("data dir argument"));
    let flush = args.iter().any(|a| a == "--flush");
    let quiet = args.iter().any(|a| a == "--quiet");
    let mut opts = match mode {
        "ephemeral" => {
            let mut o = PageStoreOptions::ephemeral();
            o.data_dir = Some(dir.clone()); // must be ignored and never created
            o
        }
        "relaxed" => PageStoreOptions::persistent(&dir, Durability::Relaxed),
        other => panic!("unknown mode {other}"),
    };
    opts.global_quota = nexusdb::Quota::unlimited();
    let store = PageStore::open(opts).unwrap();
    store.create_namespace("model", None).unwrap();
    let space = store
        .create_page_space("model", "kv", PageClass::Page4K, 8)
        .unwrap();
    let payload = vec![0xABu8; space.page_size()];
    let page = space.alloc().unwrap();
    space.write_from(page, &payload).unwrap();
    store.meta_put("model", b"key", b"value").unwrap();
    let token = store
        .atomic_batch(
            "model",
            &[
                BatchOp::meta_put(b"batch", b"ok"),
                BatchOp::page_alloc_init("kv", payload.clone()),
            ],
        )
        .unwrap();
    assert_eq!(token.allocated.len(), 1);
    if flush {
        store.flush().unwrap();
    }
    let m = store.metrics();
    if !quiet {
        println!(
            "probe mode={mode} data_dir_exists={} wal_exists={} checkpoint_exists={} fsync_count={} wal_bytes_total={} wal_bytes_written={} wal_bytes_buffered={} disk_write_calls={}",
            dir.exists(),
            dir.join("wal.log").exists(),
            dir.join("checkpoint.bin").exists(),
            m.fsync_count,
            m.wal_bytes_total,
            m.wal_bytes_written,
            m.wal_bytes_buffered,
            m.disk_write_calls
        );
        let second = store
            .atomic_batch("model", &[BatchOp::page_free("kv", token.allocated[0])])
            .is_err();
        println!("probe_batch_error={second}");
    }
    drop(space);
    store.close().unwrap();
    if mode == "relaxed" && !flush {
        let _ = std::fs::remove_dir_all(&dir);
    }
}
