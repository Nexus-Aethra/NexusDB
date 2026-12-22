use super::helpers::{make_block, make_empty_mate, write_mate_entry, write_test_page};
use super::*;

#[test]
fn recover_meta_is_primary_scan_fills_missing() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let block_path = tmp.path().join("000001.block");
        make_block(&block_path);

        for i in 0..5u64 {
            write_test_page(&block_path, 0, i, i, PageType::Leaf);
        }

        make_empty_mate(tmp.path());
        let mate_path = tmp.path().join("page.mate");

        // mate 记录 vpid 0..2 指向 chunk 1 (与磁盘扫描位置 chunk 0 不同).
        // ⭐ G3 语义: chunk 可复用后 "pid 大=新" 不成立, mate 是主源 —
        // 这些 vpid 必须保持 mate 的映射, 不被扫描覆盖.
        for v in 0..3u64 {
            let mate_pid = storage::PidLocation {
                file_id: 0,
                chunk_idx: 1,
                page_idx: v as u16,
                flags: storage::PID_ALIVE,
            };
            write_mate_entry(&mate_path, v, mate_pid.to_bytes());
        }

        let mut state = recover(tmp.path()).expect("recover ok");

        // mate 有记录的 vpid: 以 mate 为准 (chunk 1)
        for v in 0..3u64 {
            let pid = state.meta.read(v).unwrap_or_else(|| panic!("vpid {}", v));
            assert_eq!(pid.chunk_idx(), 1, "vpid {} 以 mate 为准 (主源)", v);
        }
        // mate 缺失的 vpid: 扫描补缺 (chunk 0, crash 窗口新写场景)
        for v in 3..5u64 {
            let pid = state.meta.read(v).unwrap_or_else(|| panic!("vpid {}", v));
            assert_eq!(pid.file_id(), 0);
            assert_eq!(pid.chunk_idx(), 0, "vpid {} 由扫描补缺", v);
        }
        assert!(state.meta.read(5).is_none());
    });
}

#[test]
fn recover_handles_empty_mate() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let block_path = tmp.path().join("000001.block");
        make_block(&block_path);

        for i in 0..3u64 {
            write_test_page(&block_path, 0, i, i, PageType::Leaf);
        }
        make_empty_mate(tmp.path());

        let mut state = recover(tmp.path()).expect("recover ok");
        for v in 0..3u64 {
            assert!(state.meta.read(v).is_some());
        }
        assert_eq!(state.next_vpid, 3);
    });
}

#[test]
fn recover_stops_at_empty_page() {
    run_async(async move {
        // 当前实现 (2026-07-21 修复 T15): 遇到 sparse page (无 magic) **跳过继续**,
        // 因为 .block 文件可能 sparse (chunk 末 page 还没分配).
        // 写 page 0, 1, 跳过 2, 写 page 3 — page 2 跳过, vpid 3 仍会被恢复.
        let tmp = tempfile::tempdir().unwrap();
        let block_path = tmp.path().join("000001.block");
        make_block(&block_path);

        write_test_page(&block_path, 0, 0, 0, PageType::Leaf);
        write_test_page(&block_path, 0, 1, 1, PageType::Leaf);
        // page 2 不写 (空)
        write_test_page(&block_path, 0, 3, 3, PageType::Leaf);

        make_empty_mate(tmp.path());
        let mut state = recover(tmp.path()).expect("recover ok");

        assert!(state.meta.read(0).is_some());
        assert!(state.meta.read(1).is_some());
        // ⭐ 修复后: page 2 empty 被跳过, vpid 3 仍被恢复
        assert!(
            state.meta.read(3).is_some(),
            "page 2 empty 跳过继续, vpid 3 应被恢复"
        );

        // next_vpid = 4 (max=3, +1)
        assert_eq!(state.next_vpid, 4);
    });
}

#[test]
fn recover_stops_at_corrupted_page() {
    run_async(async move {
        // 当前实现 (2026-07-21 修复 T15): 遇到 corrupted page (bad page_type) **跳过继续**.
        // 写 page 0 (valid), page 1 (corrupted: bad page_type), page 2 (valid) — 都应被恢复.
        let tmp = tempfile::tempdir().unwrap();
        let block_path = tmp.path().join("000001.block");
        make_block(&block_path);

        write_test_page(&block_path, 0, 0, 0, PageType::Leaf);

        // 手动写 page 1: magic valid, page_type = 99 (corrupted)
        {
            let f = std::fs::OpenOptions::new()
                .write(true)
                .open(&block_path)
                .unwrap();
            let mut page = [0u8; PAGE_SIZE];
            page[0..4].copy_from_slice(&PAGE_MAGIC);
            page[4] = 99; // invalid page_type
            page[0x18..0x20].copy_from_slice(&1u64.to_le_bytes());
            f.write_all_at(&page, PAGE_SIZE as u64).unwrap();
            f.sync_all().unwrap();
        }

        // 写 page 2 (valid)
        write_test_page(&block_path, 0, 2, 2, PageType::Leaf);

        make_empty_mate(tmp.path());
        let mut state = recover(tmp.path()).expect("recover ok");

        assert!(state.meta.read(0).is_some());
        // ⭐ 修复后: page 1 corrupted 跳过, vpid 2 仍被恢复
        assert!(
            state.meta.read(2).is_some(),
            "page 1 corrupted 跳过继续, vpid 2 应被恢复"
        );
    });
}

/// mate 后端落点 (审计 P2 2026-10-17):
/// - 全新 shard 目录 → meta 落在库目录 page.mate (与异步刷盘同路径), 重启可读回;
/// - 库目录不存在 → 兜底用本实例唯一的匿名文件, 不碰固定共享 /tmp 路径.
///
/// 旧实现两种情况下都用固定共享路径 `/tmp/nexus_recover_empty.mate`:
/// 多实例互踩 (同步 flush_dirty 互相覆写) + 与异步刷盘路径分家 (重启丢元数据).
///
/// 两个场景合并在一个用例: 它们都操作同一个固定共享路径, 分开会互相干扰.
#[test]
fn recover_mate_backend_is_db_local_not_shared_tmp() {
    let shared = std::env::temp_dir().join("nexus_recover_empty.mate");
    let _ = std::fs::remove_file(&shared);
    let junk = storage::PidLocation {
        file_id: 9,
        chunk_idx: 9,
        page_idx: 9,
        flags: storage::PID_ALIVE,
    };
    std::fs::write(&shared, junk.to_bytes()).unwrap();
    let junk_bytes = std::fs::read(&shared).unwrap();
    let pid3 = storage::PidLocation {
        file_id: 0,
        chunk_idx: 0,
        page_idx: 3,
        flags: storage::PID_ALIVE,
    };

    // --- 场景 1: shard 目录存在但无 page.mate (全新库) ---
    let tmp = tempfile::tempdir().unwrap();
    let shard_dir = tmp.path().join("default").join("shard_0");
    std::fs::create_dir_all(&shard_dir).unwrap();

    let mut state = recover_for_shard(tmp.path(), "default", 0).expect("recover ok");
    assert!(
        state.meta.read(0).is_none(),
        "全新库不得继承共享 /tmp 文件里的陈旧映射"
    );
    state.meta.write(3, pid3);
    state.meta.flush_dirty().expect("flush_dirty");
    assert_eq!(
        std::fs::read(&shared).unwrap(),
        junk_bytes,
        "同步刷盘不得写入固定共享 /tmp 路径"
    );
    let mut reopened =
        storage::test_support::MetaCache::open(&shard_dir.join("page.mate")).unwrap();
    assert_eq!(
        reopened.read(3).map(|p| p.page_idx()),
        Some(3),
        "meta 必须持久化到库目录 page.mate (与异步刷盘同路径)"
    );

    // --- 场景 2: 库目录不存在 (调用方未 create_if_missing) ---
    let missing = std::env::temp_dir().join("nexus_recover_missing_dir_xyz");
    let _ = std::fs::remove_dir_all(&missing);
    let mut state2 = recover(&missing).expect("recover missing dir ok");
    assert_eq!(state2.next_vpid, 0);
    assert_eq!(state2.next_file_id, 0);
    assert!(
        state2.meta.read(0).is_none(),
        "全新库不得继承共享 /tmp 文件里的陈旧映射"
    );
    assert_eq!(
        std::fs::read(&shared).unwrap(),
        junk_bytes,
        "兜底路径不得碰固定共享 /tmp 文件 (旧实现 File::create 会截断它)"
    );
    let leftovers: Vec<_> = std::fs::read_dir(std::env::temp_dir())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.starts_with("nexus_recover_empty_"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "匿名 mate 应已 unlink, 不应残留: {leftovers:?}"
    );

    let _ = std::fs::remove_file(&shared);
}
