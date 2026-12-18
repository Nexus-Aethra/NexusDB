//! End-to-end coverage for mixed per-db page sizes in one shard engine.

use storage::{OpenOptions, StorageEngine, pid_page_size};

const PAGE_SIZES: [u16; 4] = [4096, 8192, 16384, 32768];

fn key(round: usize, db: usize) -> Vec<u8> {
    format!("key-{db}-{round:08}").into_bytes()
}

fn value(round: usize, db: usize) -> Vec<u8> {
    let mut out = vec![(db as u8).wrapping_add(0x40); 256];
    out[..8].copy_from_slice(&(round as u64).to_le_bytes());
    out
}

fn open(path: &std::path::Path) -> StorageEngine {
    let opts = OpenOptions {
        block_dir: Some(path.to_path_buf()),
        create_if_missing: true,
        ..Default::default()
    };
    pollster::block_on(StorageEngine::open(opts)).expect("open engine")
}

fn assert_root_page_size(engine: &mut StorageEngine, db: &str, table: &str, page_size: u16) {
    let root = pollster::block_on(engine.open_table(db, table))
        .expect("open table")
        .expect("table exists");
    let pid = engine.pager_mut().meta().read(root).expect("root pid");
    assert_eq!(pid_page_size(&pid), page_size as usize, "{db}.{table}");
    let page = pollster::block_on(engine.pager_mut().read(root)).expect("read root");
    assert_eq!(page.len(), page_size as usize, "{db}.{table}");
}

#[test]
fn reopen_with_zero_page_pid_state_preserves_runtime_streams() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open(tmp.path());
    pollster::block_on(engine.create_db_with_page_size("db", 4096)).unwrap();
    pollster::block_on(engine.create_table("db", "old")).unwrap();
    for i in 0..100u32 {
        pollster::block_on(engine.table_put(
            "db",
            "old",
            &key(i as usize, 0),
            &value(i as usize, 0),
        ))
        .unwrap();
    }
    pollster::block_on(engine.flush()).unwrap();
    let old_pids: Vec<_> = engine
        .pager_mut()
        .meta_debug_iter()
        .into_iter()
        .map(|(_, pid)| pid)
        .collect();
    pollster::block_on(engine.close()).unwrap();

    let zero_state = storage::PidLocation {
        file_id: 0,
        chunk_idx: 9,
        page_idx: 0,
        flags: storage::PID_ALIVE,
    };
    std::fs::write(tmp.path().join("pid.state"), zero_state.to_bytes()).unwrap();

    let mut engine = open(tmp.path());
    assert_eq!(
        engine.pager_mut().pid_alloc().current_for_page_size(16384),
        (0, 9, 0)
    );
    assert_ne!(
        engine.pager_mut().pid_alloc().current_for_page_size(4096),
        (0, 0, 0)
    );
    assert_eq!(
        pollster::block_on(engine.table_get("db", "old", &key(7, 0))).unwrap(),
        Some(value(7, 0))
    );
    pollster::block_on(engine.create_table("db", "new")).unwrap();
    let root = pollster::block_on(engine.open_table("db", "new"))
        .unwrap()
        .unwrap();
    let root_pid = engine.pager_mut().meta().read(root).unwrap();
    assert!(
        !old_pids.contains(&root_pid),
        "new page must not alias a live pid"
    );
}

#[test]
fn small_page_large_values_use_overflow_without_split_failure() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open(tmp.path());
    pollster::block_on(engine.create_db_with_page_size("tiny", 4096)).unwrap();
    pollster::block_on(engine.create_table("tiny", "kv")).unwrap();
    let value = vec![0x5Au8; 2000];
    for i in 0..100u32 {
        pollster::block_on(engine.table_put("tiny", "kv", &key(i as usize, 0), &value)).unwrap();
    }
    for i in 0..100u32 {
        assert_eq!(
            pollster::block_on(engine.table_get("tiny", "kv", &key(i as usize, 0))).unwrap(),
            Some(value.clone())
        );
    }
}

#[test]
fn freed_chunk_can_be_reused_for_another_page_size() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open(tmp.path());
    let page_count = storage::pages_per_chunk_for(4096) + 4;
    let mut vpids = Vec::with_capacity(page_count);
    for i in 0..page_count {
        let mut page = vec![(i as u8).wrapping_add(1); 4096];
        page[..8].copy_from_slice(&(i as u64).to_le_bytes());
        vpids.push(
            pollster::block_on(
                engine
                    .pager_mut()
                    .create(storage::page_pool::PageBuf::from_vec(page)),
            )
            .unwrap(),
        );
    }
    pollster::block_on(engine.flush()).unwrap();
    let old_chunks: std::collections::HashSet<_> = engine
        .pager_mut()
        .meta_debug_iter()
        .iter()
        .filter(|(_, pid)| pid_page_size(pid) == 4096)
        .map(|(_, pid)| (pid.file_id(), pid.chunk_idx()))
        .collect();

    // Free complete 4 KiB chunks directly so the allocator contract does not
    // depend on how many index pages a particular table format happens to use.
    for vpid in vpids {
        engine.pager_mut().free_overflow_vpid(vpid);
    }
    pollster::block_on(engine.flush()).unwrap();
    engine.pager_mut().rebuild_liveness_with_restart_free(true);
    assert!(engine.pager_mut().liveness().free_count() > 0);

    pollster::block_on(engine.create_db_with_page_size("large", 32768)).unwrap();
    let td_root = engine.open_db("large").unwrap().table_dir.root_vpid;
    let td_pid = engine.pager_mut().meta().read(td_root).unwrap();
    assert_eq!(pid_page_size(&td_pid), 32768);
    assert!(
        old_chunks.contains(&(td_pid.file_id(), td_pid.chunk_idx())),
        "new 32 KiB table directory should reuse a freed 4 KiB chunk"
    );

    // The 4 KiB stream must remain usable after its chunks were recycled.
    pollster::block_on(engine.create_db_with_page_size("small_after", 4096)).unwrap();
    pollster::block_on(engine.create_table("small_after", "kv")).unwrap();
    pollster::block_on(engine.table_put("small_after", "kv", b"key", b"value")).unwrap();
    assert_eq!(
        pollster::block_on(engine.table_get("small_after", "kv", b"key")).unwrap(),
        Some(b"value".to_vec())
    );
}

#[test]
fn mixed_db_page_sizes_round_trip_split_and_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open(tmp.path());

    for &page_size in &PAGE_SIZES {
        let db = format!("db_{page_size}");
        pollster::block_on(engine.create_db_with_page_size(&db, page_size)).unwrap();
        assert_eq!(engine.db_page_size(&db), Some(page_size));
        pollster::block_on(engine.create_table(&db, "segment_a")).unwrap();
        pollster::block_on(engine.create_table(&db, "segment_b")).unwrap();
        let db_handle = engine.open_db(&db).unwrap();
        assert_eq!(db_handle.page_size, page_size);
        assert_eq!(db_handle.table_dir.page_size, page_size);
    }

    // Interleave two segment_v2 tables per page-size stream in one pager.
    for round in 0..1000usize {
        for (db_idx, &page_size) in PAGE_SIZES.iter().enumerate() {
            let db = format!("db_{page_size}");
            let k = key(round, db_idx);
            let v = value(round, db_idx);
            pollster::block_on(engine.table_put(&db, "segment_a", &k, &v)).unwrap();
            pollster::block_on(engine.table_put(&db, "segment_b", &k, &v)).unwrap();
        }
    }

    for (db_idx, &page_size) in PAGE_SIZES.iter().enumerate() {
        let db = format!("db_{page_size}");
        for table in ["segment_a", "segment_b"] {
            for round in 0..1000usize {
                let got = pollster::block_on(engine.table_get(&db, table, &key(round, db_idx)))
                    .unwrap()
                    .unwrap();
                assert_eq!(got, value(round, db_idx), "{db}.{table} round {round}");
            }
            assert_root_page_size(&mut engine, &db, table, page_size);
        }
        let (segments, _, _) = pollster::block_on(engine.segment_stats(&db)).unwrap();
        assert!(segments > 0, "{db} must use a segment store");
    }

    // A table cannot silently override its db's immutable page size.
    let (pager, db) = engine.pager_and_db("db_4096").unwrap();
    assert!(
        pollster::block_on(db.create_table_segment(pager, "mismatch", 8192)).is_err(),
        "mismatched table page size must be rejected"
    );

    pollster::block_on(engine.flush()).unwrap();
    drop(engine);

    let mut engine = open(tmp.path());
    for (db_idx, &page_size) in PAGE_SIZES.iter().enumerate() {
        let db = format!("db_{page_size}");
        assert_eq!(engine.db_page_size(&db), Some(page_size));
        for table in ["segment_a", "segment_b"] {
            assert_root_page_size(&mut engine, &db, table, page_size);
            for round in 0..1000usize {
                let got = pollster::block_on(engine.table_get(&db, table, &key(round, db_idx)))
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    got,
                    value(round, db_idx),
                    "reopen {db}.{table} round {round}"
                );
            }
        }
        let (segments, _, _) = pollster::block_on(engine.segment_stats(&db)).unwrap();
        assert!(segments > 0, "{db} must reopen its segment store");
    }
}
