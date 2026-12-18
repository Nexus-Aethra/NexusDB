//! End-to-end coverage for mixed per-db page sizes in one shard engine.

use storage::{OpenOptions, StorageEngine, TableFormat, pid_page_size};

const PAGE_SIZES: [u16; 4] = [4096, 8192, 16384, 32768];

fn key(round: usize, db: usize) -> Vec<u8> {
    format!("key-{db}-{round:08}").into_bytes()
}

fn value(round: usize, db: usize) -> Vec<u8> {
    let mut out = vec![(db as u8).wrapping_add(0x40); 256];
    out[..8].copy_from_slice(&(round as u64).to_le_bytes());
    out
}

fn large_value(round: usize, db: usize) -> Vec<u8> {
    let mut out = vec![(db as u8).wrapping_add(0x60); 1500];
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
fn legacy_table_entry_refresh_keeps_db_page_size() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open(tmp.path());
    pollster::block_on(engine.create_db_with_page_size("db", 4096)).unwrap();
    pollster::block_on(engine.create_table("db", "legacy")).unwrap();
    let (pager, db) = engine.pager_and_db("db").unwrap();
    pollster::block_on(db.refresh_table_cache(pager)).unwrap();
    let entry = pollster::block_on(db.open_table_entry(pager, "legacy"))
        .unwrap()
        .unwrap();
    assert_eq!(entry.format, storage::table_directory::TABLE_FORMAT_LEGACY);
    assert_eq!(entry.page_size, 4096);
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
    pollster::block_on(engine.create_db_with_page_size("small", 4096)).unwrap();
    pollster::block_on(engine.create_table("small", "kv")).unwrap();
    for i in 0..1000u32 {
        pollster::block_on(engine.table_put(
            "small",
            "kv",
            &key(i as usize, 0),
            &large_value(i as usize, 0),
        ))
        .unwrap();
    }
    pollster::block_on(engine.flush()).unwrap();
    let old_chunks: std::collections::HashSet<_> = engine
        .pager_mut()
        .meta_debug_iter()
        .iter()
        .filter(|(_, pid)| pid_page_size(pid) == 4096)
        .map(|(_, pid)| (pid.file_id(), pid.chunk_idx()))
        .collect();

    // Move every live 4 KiB page so its old chunks become recyclable.
    for i in 0..1000u32 {
        let mut new_value = large_value(i as usize, 0);
        new_value[8] = 0x77;
        pollster::block_on(engine.table_put("small", "kv", &key(i as usize, 0), &new_value))
            .unwrap();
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
    for i in 0..1000u32 {
        let got = pollster::block_on(engine.table_get("small", "kv", &key(i as usize, 0)))
            .unwrap()
            .unwrap();
        let mut want = large_value(i as usize, 0);
        want[8] = 0x77;
        assert_eq!(got, want);
    }
}

#[test]
fn mixed_db_page_sizes_round_trip_split_and_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let mut engine = open(tmp.path());

    for &page_size in &PAGE_SIZES {
        let db = format!("db_{page_size}");
        pollster::block_on(engine.create_db_with_page_size(&db, page_size)).unwrap();
        assert_eq!(engine.db_page_size(&db), Some(page_size));
        pollster::block_on(engine.create_table(&db, "legacy")).unwrap();
        pollster::block_on(engine.create_table_with_options(
            &db,
            "segment",
            TableFormat::SegmentV2,
            page_size,
        ))
        .unwrap();
        let db_handle = engine.open_db(&db).unwrap();
        assert_eq!(db_handle.page_size, page_size);
        assert_eq!(db_handle.table_dir.page_size, page_size);
    }

    // Interleave writes so all page-size allocator streams share one pager.
    for round in 0..1000usize {
        for (db_idx, &page_size) in PAGE_SIZES.iter().enumerate() {
            let db = format!("db_{page_size}");
            let k = key(round, db_idx);
            let v = value(round, db_idx);
            pollster::block_on(engine.table_put(&db, "legacy", &k, &v)).unwrap();
            if round < 120 {
                pollster::block_on(engine.table_put(&db, "segment", &k, &v)).unwrap();
            }
        }
    }

    for (db_idx, &page_size) in PAGE_SIZES.iter().enumerate() {
        let db = format!("db_{page_size}");
        for round in 0..1000usize {
            let got = pollster::block_on(engine.table_get(&db, "legacy", &key(round, db_idx)))
                .unwrap()
                .unwrap();
            assert_eq!(got, value(round, db_idx), "{db} legacy round {round}");
        }
        for round in 0..120usize {
            let got = pollster::block_on(engine.table_get(&db, "segment", &key(round, db_idx)))
                .unwrap()
                .unwrap();
            assert_eq!(got, value(round, db_idx), "{db} segment round {round}");
        }
        assert_root_page_size(&mut engine, &db, "legacy", page_size);
        assert_root_page_size(&mut engine, &db, "segment", page_size);
    }

    // The 4 KiB db must have crossed the legacy 64-slot boundary somewhere in
    // its shared chunk address space.
    assert!(
        engine
            .pager_mut()
            .meta_debug_iter()
            .iter()
            .any(|(_, pid)| pid_page_size(pid) == 4096 && pid.page_idx() > 63),
        "4 KiB pages should exercise slots above the old 64-page limit"
    );

    // A table cannot silently override its db's immutable page size.
    assert!(
        pollster::block_on(engine.create_table_with_options(
            "db_4096",
            "mismatch",
            TableFormat::Legacy,
            8192,
        ))
        .is_err()
    );

    pollster::block_on(engine.flush()).unwrap();
    drop(engine);

    let mut engine = open(tmp.path());
    for (db_idx, &page_size) in PAGE_SIZES.iter().enumerate() {
        let db = format!("db_{page_size}");
        assert_eq!(engine.db_page_size(&db), Some(page_size));
        assert_root_page_size(&mut engine, &db, "legacy", page_size);
        assert_root_page_size(&mut engine, &db, "segment", page_size);
        for round in 0..1000usize {
            let got = pollster::block_on(engine.table_get(&db, "legacy", &key(round, db_idx)))
                .unwrap()
                .unwrap();
            assert_eq!(got, value(round, db_idx), "reopen {db} round {round}");
        }
        for round in 0..120usize {
            let got = pollster::block_on(engine.table_get(&db, "segment", &key(round, db_idx)))
                .unwrap()
                .unwrap();
            assert_eq!(
                got,
                value(round, db_idx),
                "reopen {db} segment round {round}"
            );
        }
    }
}
