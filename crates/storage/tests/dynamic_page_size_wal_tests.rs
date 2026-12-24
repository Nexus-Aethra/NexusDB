//! Dynamic-page-size WAL crash recovery across two databases in one engine.
//!
//! The initial engine is deliberately leaked after a WAL barrier (no flush and
//! no graceful close), so recovery must rebuild both 4 KiB and 32 KiB tables
//! from their durable DDL plus WAL tail.

use std::path::{Path, PathBuf};

use storage::wal::WalMode;
use storage::{IoBackend, IoBackendConfig, OpenOptions, StorageEngine, pid_page_size};

mod common;
use common::run_async;

const ROWS: usize = 1_200;
const OVERFLOW_ROWS: usize = 4;
const DBS: [(&str, u16, usize, usize); 2] = [
    ("db_4k", 4_096, 256, 8_192),
    ("db_32k", 32_768, 1_024, 65_536),
];

fn opts(root: &Path) -> OpenOptions {
    OpenOptions {
        block_dir: Some(root.to_path_buf()),
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: WalMode::Strict,
        ..Default::default()
    }
}

fn key(round: usize) -> Vec<u8> {
    // Long keys force even 32 KiB segment index pages to split without
    // inflating the WAL fixture to thousands of records.
    format!("key-{round:08}-{round:064x}").into_bytes()
}

fn overflow_key(round: usize) -> Vec<u8> {
    format!("overflow-{round:04}").into_bytes()
}

fn value(tag: u8, round: usize, len: usize) -> Vec<u8> {
    let mut out = vec![tag; len];
    out[..8].copy_from_slice(&(round as u64).to_le_bytes());
    out
}

fn open(root: &Path) -> StorageEngine {
    pollster::block_on(StorageEngine::open(opts(root))).expect("open engine")
}

fn root_vpid(engine: &mut StorageEngine, db: &str, table: &str) -> u64 {
    pollster::block_on(engine.open_table(db, table))
        .expect("open table")
        .expect("table exists")
}

fn assert_page_size(engine: &mut StorageEngine, db: &str, table: &str, page_size: u16) {
    let root = root_vpid(engine, db, table);
    let pid = engine.pager_mut().meta().read(root).expect("root pid");
    assert_eq!(pid_page_size(&pid), page_size as usize, "{db}.{table} pid");
    let page = pollster::block_on(engine.pager_mut().read(root)).expect("read root");
    assert_eq!(page.len(), page_size as usize, "{db}.{table} bytes");
}

fn assert_split(engine: &mut StorageEngine, db: &str, table: &str) {
    let root = root_vpid(engine, db, table);
    let (_, path) = pollster::block_on(storage::btree::travel_to_leaf(
        engine.pager_mut(),
        root,
        &key(ROWS / 2),
    ))
    .expect("travel to leaf");
    assert!(
        path.depth() > 0,
        "{db}.{table} must have split to an internal root"
    );
}

fn pid_range(pid: &storage::PidLocation) -> (u64, u64) {
    let start = storage::pid_to_offset(pid);
    (start, start + pid_page_size(pid) as u64)
}

fn ranges_overlap(a: (u64, u64), b: (u64, u64)) -> bool {
    a.0 < b.1 && b.0 < a.1
}

fn live_pid_ranges(engine: &mut StorageEngine) -> Vec<(u64, u64)> {
    engine
        .pager_mut()
        .meta_debug_iter()
        .iter()
        .filter(|(_, pid)| pid.flags() & storage::PID_ALIVE != 0)
        .map(|(_, pid)| pid_range(pid))
        .collect()
}

fn assert_disjoint_ranges(ranges: &[(u64, u64)], db: &str) {
    let mut sorted = ranges.to_vec();
    sorted.sort_unstable();
    for pair in sorted.windows(2) {
        assert!(
            pair[0].1 <= pair[1].0,
            "{db} has overlapping live page ranges: {pair:?}"
        );
    }
}

#[test]
fn wal_crash_recovers_mixed_4k_and_32k_databases_without_allocator_regression() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root: PathBuf = tmp.path().to_path_buf();

    run_async(async move {
        let mut engine = open(&root);
        for &(db, page_size, _, _) in &DBS {
            engine
                .create_db_with_page_size(db, page_size)
                .await
                .expect("create db with page size");
            engine.create_table(db, "kv").await.expect("create table");
            assert_page_size(&mut engine, db, "kv", page_size);
        }

        // DDL is not WAL-protected. Match the production manager contract and
        // make both table directories durable before the WAL-only tail.
        engine.flush().await.expect("flush DDL");
        let durable_allocator: Vec<_> = DBS
            .iter()
            .map(|&(_, page_size, _, _)| {
                (
                    page_size as usize,
                    engine
                        .pager_mut()
                        .pid_alloc()
                        .current_for_page_size(page_size as usize),
                )
            })
            .collect();

        // Interleave both page-size allocator streams in the same pager.
        for round in 0..ROWS {
            for &(db, _, value_len, _) in &DBS {
                engine
                    .table_put(
                        db,
                        "kv",
                        &key(round),
                        &value(db.as_bytes()[3], round, value_len),
                    )
                    .await
                    .expect("write row");
            }
        }
        for &(db, page_size, _, overflow_len) in &DBS {
            for round in 0..OVERFLOW_ROWS {
                assert!(overflow_len > page_size as usize);
                engine
                    .table_put(
                        db,
                        "kv",
                        &overflow_key(round),
                        &value(db.as_bytes()[3], round, overflow_len),
                    )
                    .await
                    .expect("write overflow row");
            }
        }

        for &(db, _, _, _) in &DBS {
            assert_split(&mut engine, db, "kv");
        }
        engine.wal_barrier().await.expect("WAL barrier");
        assert!(
            !storage::wal::WalWriter::existing_segments(&root, 0)
                .unwrap()
                .is_empty(),
            "crash recovery must exercise a real WAL segment"
        );

        // Simulate kill -9: no flush, no close, no Drop.
        std::mem::forget(engine);

        let mut engine = open(&root);
        for (&(db, page_size, value_len, overflow_len), &(_, durable_current)) in
            DBS.iter().zip(durable_allocator.iter())
        {
            assert_eq!(engine.db_page_size(db), Some(page_size));
            assert_page_size(&mut engine, db, "kv", page_size);
            assert_split(&mut engine, db, "kv");
            let (segments, _, _) = engine
                .segment_stats(db)
                .await
                .expect("segment stats after crash");
            assert!(segments > 0, "{db} segment store missing after crash");

            for round in 0..ROWS {
                let got = engine
                    .table_get(db, "kv", &key(round))
                    .await
                    .expect("get row after crash")
                    .expect("row missing after crash");
                assert_eq!(
                    got,
                    value(db.as_bytes()[3], round, value_len),
                    "{db} row {round}"
                );
            }
            for round in 0..OVERFLOW_ROWS {
                let got = engine
                    .table_get(db, "kv", &overflow_key(round))
                    .await
                    .expect("get overflow after crash")
                    .expect("overflow missing after crash");
                assert_eq!(
                    got,
                    value(db.as_bytes()[3], round, overflow_len),
                    "{db} overflow {round}"
                );
            }

            let recovered_current = engine
                .pager_mut()
                .pid_alloc()
                .current_for_page_size(page_size as usize);
            assert!(
                recovered_current >= durable_current,
                "{db} allocator regressed: durable={durable_current:?}, recovered={recovered_current:?}"
            );
        }

        // This fixture uses the compat `block_dir`, so both DBs share one
        // physical block file and Pager. Check all live byte ranges globally,
        // including overlaps across different page sizes.
        let mut live_ranges = live_pid_ranges(&mut engine);
        assert_disjoint_ranges(&live_ranges, "shared block");

        // Allocation after recovery must advance the correct per-size stream
        // and must not alias any page that survived the crash.
        for &(db, page_size, _, _) in &DBS {
            engine
                .create_table(db, "after_crash")
                .await
                .expect("create table after recovery");
            assert_page_size(&mut engine, db, "after_crash", page_size);
            let root = root_vpid(&mut engine, db, "after_crash");
            let pid = engine.pager_mut().meta().read(root).expect("new root pid");
            let root_range = pid_range(&pid);
            assert!(
                !live_ranges
                    .iter()
                    .any(|live| ranges_overlap(root_range, *live)),
                "{db} new root aliased a recovered live page: {pid:?}"
            );
            engine
                .table_put(db, "after_crash", b"post-crash", b"ok")
                .await
                .expect("write after recovery");
            live_ranges = live_pid_ranges(&mut engine);
            assert_disjoint_ranges(&live_ranges, "shared block");
            assert_eq!(
                engine
                    .table_get(db, "after_crash", b"post-crash")
                    .await
                    .expect("get after recovery"),
                Some(b"ok".to_vec())
            );
        }

        engine.close().await.expect("close recovered engine");
    });
}
