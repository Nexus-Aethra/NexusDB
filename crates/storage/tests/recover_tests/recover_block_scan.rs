use super::helpers::{make_block, make_empty_mate, write_test_page};
use super::*;

#[test]
fn recover_finds_vpids_written_in_block_file() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let block_path = tmp.path().join("000001.block");
        make_block(&block_path);

        for i in 0..5u64 {
            write_test_page(&block_path, 0, i, i, PageType::Leaf);
        }
        make_empty_mate(tmp.path());

        let mut state = recover(tmp.path()).expect("recover ok");

        for v in 0..5u64 {
            let pid = state
                .meta
                .read(v)
                .unwrap_or_else(|| panic!("vpid {} recovered", v));
            assert_eq!(pid.file_id(), 0, "vpid {} → file_id 0", v);
            assert_eq!(pid.chunk_idx(), 0, "vpid {} → chunk 0 (page 0..63)", v);
        }
        assert!(
            state.meta.read(5).is_none(),
            "vpid 5 should not be recovered"
        );
        assert!(state.meta.read(99).is_none());

        assert_eq!(state.next_vpid, 5, "max vpid + 1 = 5");
        assert_eq!(state.next_file_id, 1, "max file_id 0 + 1 = 1");
    });
}

#[test]
fn recover_finds_pages_scattered_across_chunks() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let block_path = tmp.path().join("000001.block");
        make_block(&block_path);

        for i in 0..130u64 {
            write_test_page(&block_path, 0, i, i, PageType::Leaf);
        }

        make_empty_mate(tmp.path());
        let mut state = recover(tmp.path()).expect("recover ok");

        for v in 0..130u64 {
            let pid = state.meta.read(v).unwrap_or_else(|| panic!("vpid {}", v));
            let expected_chunk = (v / 64) as u8;
            assert_eq!(pid.chunk_idx(), expected_chunk, "vpid {} chunk", v);
            assert_eq!(pid.file_id(), 0);
        }
        assert_eq!(state.meta.read(0).unwrap().chunk_idx(), 0);
        assert_eq!(state.meta.read(63).unwrap().chunk_idx(), 0);
        assert_eq!(state.meta.read(64).unwrap().chunk_idx(), 1);
        assert_eq!(state.meta.read(127).unwrap().chunk_idx(), 1);
        assert_eq!(state.meta.read(128).unwrap().chunk_idx(), 2);
        assert_eq!(state.meta.read(129).unwrap().chunk_idx(), 2);

        assert_eq!(state.next_vpid, 130);
        let (fid, chunk, next_page) = state.pid_alloc.current();
        assert_eq!(fid, 0);
        assert_eq!(chunk, 2, "最后一个 chunk 是 2 (写满 2 page)");
        assert_eq!(next_page, 2, "next_page_in_chunk = 2");
    });
}

#[test]
fn recover_picks_largest_block_file() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let block1 = tmp.path().join("000001.block");
        let block2 = tmp.path().join("000002.block");
        make_block(&block1);
        make_block(&block2);

        write_test_page(&block1, 0, 0, 0, PageType::Leaf);
        write_test_page(&block2, 1, 0, 99, PageType::Leaf);

        make_empty_mate(tmp.path());
        let mut state = recover(tmp.path()).expect("recover ok");

        assert!(state.meta.read(0).is_some(), "block 1 的 vpid 0 应被恢复");
        assert!(state.meta.read(99).is_some(), "block 2 的 vpid 99 应被恢复");

        assert_eq!(state.next_file_id, 2);
        assert_eq!(state.next_vpid, 100);
    });
}

#[test]
fn recover_no_block_files_empty_state() {
    let tmp = tempfile::tempdir().unwrap();
    make_empty_mate(tmp.path());

    let state = recover(tmp.path()).expect("recover ok");

    assert_eq!(state.next_vpid, 0);
    assert_eq!(state.next_file_id, 0);
    let (fid, chunk, next_page) = state.pid_alloc.current();
    assert_eq!((fid, chunk, next_page), (0, 0, 0));
}

/// `.block` 有页但 `page.mate` 缺失: 必须走扫描重建, 不得返回空状态.
#[test]
fn recover_scans_blocks_when_mate_missing() {
    let tmp = tempfile::tempdir().unwrap();
    let block_path = tmp.path().join("000001.block");
    make_block(&block_path);
    for i in 0..5u64 {
        write_test_page(&block_path, 0, i, i, PageType::Leaf);
    }
    // 注意: 故意不创建 page.mate (模拟 mate 丢失/被误删)

    let mut state = recover(tmp.path()).expect("recover ok");

    for v in 0..5u64 {
        assert!(
            state.meta.read(v).is_some(),
            "vpid {v} 应从 .block 扫描恢复 (mate 缺失不得丢弃存量页)"
        );
    }
    assert_eq!(state.next_vpid, 5, "max vpid + 1");
    assert_eq!(state.next_file_id, 1, "max file_id + 1");
    let (fid, chunk, next_page) = state.pid_alloc.current();
    assert_eq!(
        (fid, chunk, next_page),
        (0, 0, 5),
        "pid 水位必须越过已写页, 否则新写入覆写活页"
    );
}
