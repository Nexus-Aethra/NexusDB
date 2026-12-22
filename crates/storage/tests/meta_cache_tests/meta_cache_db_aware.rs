use super::helpers::make_mate_file;
use super::*;

#[test]
fn db_aware_api_ignores_db_single_vpid_space() {
    // v3 语义: db-aware API 与 vpid-only API 完全等价 (Pager 已按 db 目录隔离).
    let tmp = tempfile::tempdir().unwrap();
    let path = make_mate_file(&tmp, 1024);
    let mut cache = MetaCache::open(&path).unwrap();

    let pid_a = PidLocation::from_bytes(&[1, 0, 0, 0, 0, 0, 0, PID_ALIVE]);
    let pid_b = PidLocation::from_bytes(&[2, 0, 0, 0, 0, 0, 0, PID_ALIVE]);
    cache.write_db(0, 100, pid_a);
    cache.write_db(1, 100, pid_b);

    // 同一 vpid 空间: 后写覆盖 (与持久化语义一致, v2 的内存独立是与磁盘不一致的假象)
    assert_eq!(cache.read_db(0, 100).unwrap(), pid_b);
    assert_eq!(cache.read_db(1, 100).unwrap(), pid_b);
    assert_eq!(cache.read(100).unwrap(), pid_b);
    assert!(cache.contains_db(7, 100), "db 参数忽略");
}

#[test]
fn db_aware_compat_api_default_is_db_zero() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024);
        let mut cache = MetaCache::open(&path).unwrap();

        let pid = PidLocation::from_bytes(&[1, 0, 0, 0, 0, 0, 0, PID_ALIVE]);
        cache.write(7, pid);

        let via_compat = cache.read(7);
        let via_db_aware = cache.read_db(0, 7);
        assert_eq!(via_compat, via_db_aware);
        assert_eq!(via_compat, Some(pid));
    });
}

/// ⭐ 审计 P2 (2026-10-17): `flush_dirty` 的"无 in-flight 快照"前置条件从
/// debug_assert 升级为运行时硬错误 — release 下也不再静默乱序覆盖.
#[test]
fn flush_dirty_rejects_inflight_snapshots() {
    let path =
        std::env::temp_dir().join(format!("nexus_meta_inflight_{}.mate", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let mut cache = MetaCache::open(&path).unwrap();
    cache.write(
        1,
        storage::PidLocation {
            file_id: 0,
            chunk_idx: 0,
            page_idx: 1,
            flags: storage::PID_ALIVE,
        },
    );
    // 取快照 → window 0 进入 in-flight (模拟异步刷盘协程还握着旧快照)
    let snaps = cache.take_dirty_subrange_snapshots();
    assert!(!snaps.is_empty(), "应有 in-flight 快照");

    let r = cache.flush_dirty();
    assert!(
        r.is_err(),
        "有 in-flight 快照时 flush_dirty 必须报错 (旧实现 release 下静默覆盖)"
    );
    let _ = std::fs::remove_file(&path);
}
